package com.qqmu.jync.service.connection;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Arrays;
import java.util.EnumSet;
import java.util.Set;

import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import com.qqmu.jync.model.DatabaseType;

/**
 * Packaging guard for the JDBC drivers bundled in the distribution.
 *
 * <p>Without this, removing (or forgetting) a driver dependency in {@code pom.xml} compiles
 * fine and only fails at the customer site when they click "Test connection". Instead every
 * preset type must either resolve from the application classpath or be explicitly classified
     * as external (user-supplied jar). The external set is GBase, Oscar, Huawei GaussDB,
     * SAP HANA, ClickHouse, Hive, Impala, TDengine, Apache IoTDB, Elasticsearch and MongoDB —
     * none of those drivers is shipped in the distribution — plus CUSTOM, which never has a
     * driver, and MONGODB_NATIVE, which has no JDBC driver class at all (it is served by the
     * bundled {@code mongodb-driver-sync}, not by a {@link java.sql.Driver}).
 * Doris is deliberately not external: it speaks the MySQL protocol and reuses Connector/J.
 * MongoDB is external on size: its Atlas SQL driver is ~40 MB on Maven Central.
 */
class BundledDriversTest {

    private static final Set<DatabaseType> EXTERNAL =
            EnumSet.of(DatabaseType.CUSTOM, DatabaseType.GBASE, DatabaseType.OSCAR,
                    DatabaseType.GAUSSDB, DatabaseType.HANA, DatabaseType.CLICKHOUSE,
                    DatabaseType.HIVE, DatabaseType.IMPALA, DatabaseType.ELASTICSEARCH,
                    DatabaseType.MONGODB, DatabaseType.MONGODB_NATIVE,
                    DatabaseType.TDENGINE, DatabaseType.IOTDB);

    @Test
    @DisplayName("每个预设类型要么内置驱动,要么显式走外部 jar")
    void everyTypeIsEitherBundledOrExplicitlyExternal() {
        for (DatabaseType type : DatabaseType.values()) {
            boolean present = DriverPresence.isPresent(type.getDriverClassName());
            if (EXTERNAL.contains(type)) {
                // ClickHouse and TDengine are present here only because their matrix ITs
                // need the drivers on the test classpath; both dependencies are test-scoped,
                // so Maven never puts them in the distribution. The two *DriverStaysTestScoped
                // guards below protect that scope — without them this exemption would hide a
                // real leak.
                if ((type == DatabaseType.CLICKHOUSE || type == DatabaseType.TDENGINE
                        || type == DatabaseType.IOTDB)
                        && present) {
                    continue;
                }
                assertFalse(present,
                        type + " 未获再分发授权,不应出现在 classpath 上,必须由用户提供 jar");
            } else {
                assertTrue(present,
                        type + " 的驱动类不在 classpath 上,检查 pom.xml 是否漏掉驱动依赖");
            }
        }
    }

    /**
     * The matrix IT needs the ClickHouse driver, but the distribution must not: the vendor
     * allows no redistribution. Test scope is what enforces that; if someone promotes the
     * dependency to compile/runtime, this test fails before the jar ships.
     */
    @Test
    @DisplayName("ClickHouse JDBC 只作为测试夹具,不得进入发行包")
    void clickHouseDriverStaysTestScoped() throws Exception {
        String pom = Files.readString(Path.of("pom.xml"));
        int start = pom.indexOf("<artifactId>clickhouse-jdbc</artifactId>");
        assertTrue(start > 0, "pom.xml 里找不到 clickhouse-jdbc 依赖");
        int end = pom.indexOf("</dependency>", start);
        assertTrue(end > start, "clickhouse-jdbc 依赖块不完整");
        assertTrue(pom.substring(start, end).contains("<scope>test</scope>"),
                "clickhouse-jdbc 必须保持 test scope,否则会随发行包分发");
    }

    @Test
    @DisplayName("TDengine JDBC 只作为测试夹具,不得进入发行包")
    void tdengineDriverStaysTestScoped() throws Exception {
        String pom = Files.readString(Path.of("pom.xml"));
        int start = pom.indexOf("<artifactId>taos-jdbcdriver</artifactId>");
        assertTrue(start > 0, "pom.xml 里找不到 taos-jdbcdriver 依赖");
        int end = pom.indexOf("</dependency>", start);
        assertTrue(end > start, "taos-jdbcdriver 依赖块不完整");
        assertTrue(pom.substring(start, end).contains("<scope>test</scope>"),
                "taos-jdbcdriver 必须保持 test scope,否则会随发行包分发");
    }

    @Test
    @DisplayName("Apache IoTDB JDBC 只作为测试夹具,不得进入发行包")
    void iotdbDriverStaysTestScoped() throws Exception {
        String pom = Files.readString(Path.of("pom.xml"));
        int start = pom.indexOf("<artifactId>iotdb-jdbc</artifactId>");
        assertTrue(start > 0, "pom.xml 里找不到 iotdb-jdbc 依赖");
        int end = pom.indexOf("</dependency>", start);
        assertTrue(end > start, "iotdb-jdbc 依赖块不完整");
        assertTrue(pom.substring(start, end).contains("<scope>test</scope>"),
                "iotdb-jdbc 必须保持 test scope,否则会随发行包分发");
    }

    /**
     * The TDengine driver's own POM depends on {@code netty-all}. Spring Boot's dependency
     * management pins the QUIC pieces of netty-all to {@code runtime} scope, which overrides
     * the scope inherited from our test-scoped dependency — so without an exclusion the fat
     * jar grows by the five {@code netty-codec-native-quic} natives (~13 MB) for a driver the
     * distribution never ships. Lettuce already brings the netty core jars at compile scope,
     * so the matrix IT keeps what it needs when netty-all is dropped.
     */
    @Test
    @DisplayName("TDengine 驱动不得把 netty-all 的运行时子件带进发行包")
    void tdengineDriverDoesNotDragNettyAllIntoTheJar() throws Exception {
        String pom = Files.readString(Path.of("pom.xml"));
        int start = pom.indexOf("<artifactId>taos-jdbcdriver</artifactId>");
        assertTrue(start > 0, "pom.xml 里找不到 taos-jdbcdriver 依赖");
        String block = pom.substring(start, pom.indexOf("</dependency>", start));
        assertTrue(block.contains("<exclusion>") && block.contains("<artifactId>netty-all</artifactId>"),
                "taos-jdbcdriver 必须排除 netty-all:Spring Boot BOM 会把它的 QUIC 子件"
                        + "提升为 runtime scope,约 13 MB 的 netty-codec-native-quic 会进入发行包");
    }

    @Test
    @DisplayName("内置驱动预设共 24 个:MySQL/MariaDB/Oracle/SQL Server/DB2/Postgres/openGauss/达梦/金仓/OceanBase/TiDB/GoldenDB/TDSQL/PolarDB/万里 GreatDB/银联 UPDRDB/星环 KunDB/平安 RASESQL/东方金信 SeaboxSQL/瀚高/海量/崖山/Doris/H2")
    void twentyFourDriversAreBundled() {
        long bundled = Arrays.stream(DatabaseType.values())
                .filter(t -> !EXTERNAL.contains(t))
                .filter(t -> DriverPresence.isPresent(t.getDriverClassName()))
                .count();
        assertEquals(24, bundled);
    }

    /**
     * A URL template that the type's own driver rejects fails only at the customer site,
     * when they click "Test connection" — the same blind spot the presence check above
     * closes for missing jars. TiDB borrows the MySQL driver, which is exactly the point
     * being tested: the borrowed template must be accepted too.
     */
    @Test
    @DisplayName("每个内置类型的 URL 模板都能被其驱动接受")
    void bundledDriversAcceptTheirUrlTemplate() throws Exception {
        for (DatabaseType type : DatabaseType.values()) {
            if (EXTERNAL.contains(type) || type.getUrlTemplate() == null) {
                continue;
            }
            String url = String.format(type.getUrlTemplate(), "localhost", type.getDefaultPort(), "db");
            java.sql.Driver driver = (java.sql.Driver) Class.forName(type.getDriverClassName())
                    .getDeclaredConstructor().newInstance();
            assertTrue(driver.acceptsURL(url), type + " 的驱动不接受自己的 URL 模板: " + url);
        }
    }

    /**
     * ojdbc8 does not contain Oracle's NLS character converters; they live in orai18n.jar.
     * On a database whose character set is not in the JVM (ZHS16GBK is the common one in
     * domestic deployments), the driver hands out {@code CharacterSetUnknown}, and every
     * metadata read that converts a column to a Java String fails with
     * "不支持的字符集 (在类路径中添加 orai18n.jar): ZHS16GBK" — connection test passes,
     * the object list does not (customer report, Oracle 11.2.0.3 + ZHS16GBK, 2026-10-20).
     *
     * <p>Charset id 852 is ZHS16GBK. Converting even ASCII bytes goes through the same
     * converter the metadata calls use, so this reproduces the customer failure without
     * a database, and fails if the orai18n dependency is dropped from {@code pom.xml}.
     */
    @Test
    @DisplayName("orai18n 在 classpath 上:ZHS16GBK 库的字符转换不能抛『不支持的字符集』")
    void gbkDatabaseCharacterSetIsConvertible() throws Exception {
        oracle.sql.CharacterSet gbk = oracle.sql.CharacterSet.make(852);
        assertEquals("A", gbk.toString(new byte[]{0x41}, 0, 1),
                "缺少 orai18n.jar 时,ojdbc 无法转换 ZHS16GBK 数据,元数据读取会整体失败;检查 pom.xml");
    }

    @Test
    @DisplayName("DriverPresence 对空白类名和不存在的类返回 false")
    void presenceHandlesBlankAndMissing() {
        assertFalse(DriverPresence.isPresent(null));
        assertFalse(DriverPresence.isPresent("   "));
        assertFalse(DriverPresence.isPresent("com.example.DoesNotExistDriver"));
        assertTrue(DriverPresence.isPresent("org.h2.Driver"));
    }

    @Test
    @DisplayName("externalJarRequired:GBase/神通需要外部 jar,内置类型与 CUSTOM 不需要")
    void externalJarRequirementByType() {
        assertTrue(DriverPresence.externalJarRequired(DatabaseType.GBASE, null));
        assertTrue(DriverPresence.externalJarRequired(DatabaseType.OSCAR, "  "));
        assertFalse(DriverPresence.externalJarRequired(DatabaseType.DM, null));
        assertFalse(DriverPresence.externalJarRequired(DatabaseType.MYSQL, null));
        assertFalse(DriverPresence.externalJarRequired(DatabaseType.CUSTOM, "com.example.X"));
        assertFalse(DriverPresence.externalJarRequired(null, null));
    }

    @Test
    @DisplayName("自定义驱动类若恰好在 classpath 上,则不强制要求 jar")
    void overriddenDriverOnClasspathNeedsNoJar() {
        assertFalse(DriverPresence.externalJarRequired(DatabaseType.GBASE, "org.h2.Driver"));
        // 覆盖成一个同样不在 classpath 的类,仍然需要 jar
        assertTrue(DriverPresence.externalJarRequired(DatabaseType.GBASE, "com.example.X"));
    }

    @Test
    @DisplayName("内置预设覆盖成 classpath 上不存在的驱动类时,必须要求外部 jar")
    void overrideOnBundledPresetStillNeedsAJar() {
        // resolveDriverClass 优先返回 customDriver:预设驱动在 classpath 上并不能替覆盖类加载。
        // 之前这里回退到预设类判断,保存可以过、连接时才报 error.driver.absent。
        assertTrue(DriverPresence.externalJarRequired(
                DatabaseType.MYSQL, "com.example.CustomMysqlDriver"));
        assertTrue(DriverPresence.externalJarRequired(
                DatabaseType.GAUSSDB, "com.huawei.gauss200.jdbc.Driver"));
    }
}
