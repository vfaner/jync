package com.qqmu.jync.config;

import java.io.InputStream;
import java.net.URL;
import java.net.URLClassLoader;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.ResultSet;
import java.sql.Statement;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;
import java.util.Properties;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

import org.springframework.boot.SpringApplication;
import org.springframework.boot.EnvironmentPostProcessor;
import org.springframework.core.env.ConfigurableEnvironment;

/**
 * One-time upgrade of the embedded metadata store from H2 2.1 (MVStore write format 2) to the
 * 2.2+ line (write format 3). The two formats are not interoperable — a 2.2+ engine refuses to
 * open a 2.1 file — so the store is exported with the OLD engine and replayed into a fresh
 * file with the current one, before any bean (DataSource, Hibernate) touches it.
 *
 * <p>The old engine travels inside the application jar as {@code /h2-legacy/h2-2.1.214.jar}
 * and is loaded through an isolated {@link URLClassLoader} whose parent is the platform
 * loader, so its {@code org.h2.*} classes can never collide with the current ones in this
 * JVM. The legacy jar is dropped from the build a few releases out, once installs have
 * migrated.
 *
 * <p>Safety shape: the original file is copied to {@code *.mv.db.backup-2.1} first and never
 * modified; the new store is built beside it as {@code *-h2up.mv.db}, row-counts of the key
 * tables are compared across the two engines, and only then is the new file moved over the
 * old name. Any failure deletes the side file and aborts the boot with instructions — the
 * next start retries from the untouched original. A {@code .lock.db} beside the store means
 * another instance may hold it, and two H2 writers on one inode corrupt the store, so the
 * migration refuses and asks for a clean stop first.
 *
 * <p>Runs as an {@link EnvironmentPostProcessor} right after {@link LegacyStoreMigration} (so
 * the SyncTool rename has already happened) and before {@link MetadataStoreBootstrap}, which
 * would otherwise create an empty store at the same path and mask the old file.
 */
public class H2FormatMigration implements EnvironmentPostProcessor {

    public static final String LEGACY_JAR_RESOURCE = "/h2-legacy/h2-2.1.214.jar";
    static final int TARGET_FORMAT = 3;
    static final String BACKUP_SUFFIX = ".mv.db.backup-2.1";
    static final String SIDE_SUFFIX = "-h2up";

    private static final Pattern FORMAT = Pattern.compile("format:(\\d+)");

    @Override
    public void postProcessEnvironment(ConfigurableEnvironment environment,
                                       SpringApplication application) {
        Path base = LegacyStoreMigration.configuredStoreBase(
                environment.getProperty("spring.datasource.url"));
        if (base == null) {
            return;   // external or in-memory metadata store: nothing to migrate
        }
        Path store = Path.of(base + ".mv.db");
        if (!Files.isRegularFile(store)) {
            return;   // fresh install
        }
        int format = readFormat(store);
        if (format < 0 || format >= TARGET_FORMAT) {
            return;   // unreadable header or already on the new format
        }
        migrate(base, store,
                environment.getProperty("spring.datasource.username", "sa"),
                environment.getProperty("spring.datasource.password", ""),
                environment.getProperty("spring.datasource.url"));
    }

    /** The MVStore write format from the file header, or -1 when it cannot be read. */
    static int readFormat(Path store) {
        try {
            byte[] head = new byte[8192];
            int read;
            try (InputStream in = Files.newInputStream(store)) {
                read = Math.max(0, in.readNBytes(head, 0, head.length));
            }
            Matcher matcher = FORMAT.matcher(new String(head, 0, read, StandardCharsets.ISO_8859_1));
            return matcher.find() ? Integer.parseInt(matcher.group(1)) : -1;
        } catch (Exception e) {
            return -1;
        }
    }

    void migrate(Path base, Path store, String user, String password, String jdbcUrl) {
        Path lock = Path.of(base + ".lock.db");
        if (Files.exists(lock)) {
            throw new IllegalStateException("[Jync] 元数据库升级被拒绝 / metadata upgrade refused: "
                    + lock + " exists — stop the other Jync instance (or delete a stale lock "
                    + "file) and start again.");
        }
        Path backup = Path.of(base + BACKUP_SUFFIX);
        Path side = Path.of(base + SIDE_SUFFIX + ".mv.db");
        Path script = Path.of(base + SIDE_SUFFIX + ".sql");
        String params = urlParams(jdbcUrl);
        try {
            if (!Files.exists(backup)) {
                Files.copy(store, backup, StandardCopyOption.COPY_ATTRIBUTES);
            }
            System.out.println("[Jync] 元数据库为 H2 2.1 格式，开始自动升级（备份 " + backup + "）/ "
                    + "metadata store is H2 2.1 format, migrating (backup " + backup + ")");
            Path legacyJar = extractLegacyJar();
            Map<String, Long> oldCounts;
            try (URLClassLoader legacy = legacyLoader(legacyJar)) {
                String oldUrl = "jdbc:h2:file:" + base + params;
                oldCounts = allCounts(legacy, oldUrl, user, password);
                runTool(legacy, "org.h2.tools.Script", oldUrl, user, password, script);
            }
            // A second instance writing into the same store while this migration runs is how
            // a "successful" upgrade once produced a store with half the tables empty. After
            // the export, remember the store's footprint; any change before the swap means a
            // live writer and the migration aborts with the original untouched.
            java.nio.file.attribute.FileTime storeMtime = Files.getLastModifiedTime(store);
            long storeSize = Files.size(store);
            Map<String, Long> newCounts;
            String sideUrl = "jdbc:h2:file:" + base + SIDE_SUFFIX + params;
            try (Connection conn = DriverManager.getConnection(sideUrl, user, password);
                 Statement st = conn.createStatement()) {
                st.execute("RUNSCRIPT FROM '" + script.toString().replace("'", "''") + "'");
                newCounts = allCounts(conn);
            }
            // Every table of the old store, not just the hot sixteen: a partial replay that
            // emptied an unlisted business table used to slip through the spot-check.
            for (Map.Entry<String, Long> entry : oldCounts.entrySet()) {
                Long after = newCounts.get(entry.getKey());
                if (after == null || !after.equals(entry.getValue())) {
                    throw new IllegalStateException("table " + entry.getKey() + " row count "
                            + entry.getValue() + " -> " + after + " after migration");
                }
            }
            if (Files.exists(lock)) {
                throw new IllegalStateException("lock file appeared during the migration: "
                        + "another instance opened the store mid-upgrade; aborting, the "
                        + "original file is untouched");
            }
            if (!Files.getLastModifiedTime(store).equals(storeMtime)
                    || Files.size(store) != storeSize) {
                throw new IllegalStateException("the store changed while the migration ran "
                        + "(another instance is writing); aborting, the original file is "
                        + "untouched — stop every instance and start again");
            }
            Files.move(side, store, StandardCopyOption.REPLACE_EXISTING);
            System.out.println("[Jync] 元数据库已升级到当前 H2 格式，旧文件保留在 " + backup
                    + " / metadata store upgraded; previous file kept at " + backup);
        } catch (Exception e) {
            deleteQuietly(side);
            deleteQuietly(script);
            throw new IllegalStateException("[Jync] 元数据库 H2 格式升级失败，原文件未改动 / "
                    + "metadata store upgrade failed, the original file is untouched ("
                    + e + "). 可恢复备份 " + backup + " 并用旧版本启动，或从旧版本导出配置包后导入新版本。", e);
        } finally {
            deleteQuietly(script);
        }
    }

    /** The URL's {@code ;key=value} settings minus AUTO_SERVER: the migrator needs exclusive access. */
    private static String urlParams(String jdbcUrl) {
        int semi = jdbcUrl == null ? -1 : jdbcUrl.indexOf(';');
        if (semi < 0) {
            return "";
        }
        StringBuilder out = new StringBuilder();
        for (String part : jdbcUrl.substring(semi + 1).split(";")) {
            if (!part.trim().isEmpty()
                    && !part.trim().toLowerCase(java.util.Locale.ROOT).startsWith("auto_server=")) {
                out.append(';').append(part.trim());
            }
        }
        return out.toString();
    }

    /**
     * Where the legacy engine comes from, in order: an explicit
     * {@code -Djync.h2.legacy-jar=/path/h2-2.1.214.jar} (IDE runs compile into target/classes
     * without running the maven plugin that bundles the jar, so a dev startup that hits a
     * 2.1 store would otherwise abort), then the copy bundled inside the application jar.
     */
    static Path extractLegacyJar() throws Exception {
        String external = System.getProperty("jync.h2.legacy-jar");
        if (external != null && !external.isBlank()) {
            Path path = Path.of(external);
            if (Files.isRegularFile(path)) {
                return path;
            }
            throw new IllegalStateException("-Djync.h2.legacy-jar points at a missing file: "
                    + external);
        }
        Path tmp = Files.createTempFile("jync-h2-legacy-", ".jar");
        tmp.toFile().deleteOnExit();
        try (InputStream in = H2FormatMigration.class.getResourceAsStream(LEGACY_JAR_RESOURCE)) {
            if (in == null) {
                throw new IllegalStateException("legacy H2 jar missing from the application jar: "
                        + LEGACY_JAR_RESOURCE + ". Packaged jars always carry it; an IDE run "
                        + "does not compile resources through maven — run `mvn "
                        + "process-resources` once, or point -Djync.h2.legacy-jar at a "
                        + "h2-2.1.214.jar.");
            }
            Files.copy(in, tmp, StandardCopyOption.REPLACE_EXISTING);
        }
        return tmp;
    }

    static URLClassLoader legacyLoader(Path jar) throws Exception {
        return new URLClassLoader(new URL[]{jar.toUri().toURL()},
                ClassLoader.getPlatformClassLoader());
    }

    static void runTool(URLClassLoader legacy, String toolClass, String url,
                                String user, String password, Path script) throws Exception {
        Class<?> type = legacy.loadClass(toolClass);
        Object tool = type.getDeclaredConstructor().newInstance();
        type.getMethod("runTool", String[].class).invoke(tool, (Object) new String[]{
                "-url", url, "-user", user, "-password", password,
                "-script", script.toString()});
    }

    static Map<String, Long> allCounts(URLClassLoader legacy, String url,
                                       String user, String password) throws Exception {
        Class<?> driverType = legacy.loadClass("org.h2.Driver");
        java.sql.Driver driver = (java.sql.Driver) driverType.getDeclaredConstructor()
                .newInstance();
        Properties props = new Properties();
        props.put("user", user);
        props.put("password", password);
        try (Connection conn = driver.connect(url, props)) {
            return allCounts(conn);
        }
    }

    /** Row count of every public table, enumerated from the catalog (not a fixed list). */
    static Map<String, Long> allCounts(Connection conn) throws Exception {
        List<String> names = new ArrayList<>();
        try (Statement st = conn.createStatement();
             ResultSet rs = st.executeQuery("SELECT TABLE_NAME FROM INFORMATION_SCHEMA.TABLES "
                     + "WHERE TABLE_SCHEMA = 'PUBLIC' AND TABLE_TYPE = 'TABLE'")) {
            while (rs.next()) {
                names.add(rs.getString(1));
            }
        }
        Map<String, Long> out = new TreeMap<>();
        for (String table : names) {
            String quoted = '"' + table.replace("\"", "\"\"") + '"';
            try (Statement st = conn.createStatement();
                 ResultSet rs = st.executeQuery("SELECT COUNT(*) FROM " + quoted)) {
                rs.next();
                out.put(table, rs.getLong(1));
            }
        }
        return out;
    }

    private static void deleteQuietly(Path path) {
        try {
            Files.deleteIfExists(path);
        } catch (Exception ignored) {
            // Best effort: the side file is named distinctly and is retried on the next boot.
        }
    }
}
