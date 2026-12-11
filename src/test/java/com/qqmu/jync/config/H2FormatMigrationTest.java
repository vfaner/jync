package com.qqmu.jync.config;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.nio.file.Files;
import java.nio.file.Path;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.Statement;
import java.util.Properties;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

/**
 * The embedded store of pre-v2.7.2 installs is H2 2.1 (MVStore write format 2), which the
 * current engine refuses to open. The migrator must export it with the bundled legacy
 * engine, replay it, verify row counts and only then replace the file — keeping a backup.
 */
class H2FormatMigrationTest {

    private static final String URL_PARAMS = ";MODE=MySQL";

    @TempDir
    Path dir;

    /** Creates a real format-2 store with the bundled legacy engine. */
    private Path legacyStore(String baseName, int users) throws Exception {
        Path base = dir.resolve(baseName);
        try (var legacy = H2FormatMigration.legacyLoader(H2FormatMigration.extractLegacyJar())) {
            var driver = (java.sql.Driver) legacy.loadClass("org.h2.Driver")
                    .getDeclaredConstructor().newInstance();
            Properties props = new Properties();
            props.put("user", "sa");
            props.put("password", "");
            try (Connection conn = driver.connect(
                    "jdbc:h2:file:" + base + URL_PARAMS, props);
                 Statement st = conn.createStatement()) {
                st.execute("CREATE TABLE app_user(id BIGINT PRIMARY KEY, username VARCHAR(64), "
                        + "password_hash VARCHAR(100), role VARCHAR(16))");
                for (int i = 0; i < users; i++) {
                    st.execute("INSERT INTO app_user VALUES (" + i + ", 'u" + i + "', 'h', 'ADMIN')");
                }
                st.execute("CREATE TABLE project(id BIGINT PRIMARY KEY, name VARCHAR(64))");
                st.execute("INSERT INTO project VALUES (1, 'p1')");
            }
        }
        return base;
    }

    @Test
    void aFormatTwoStoreIsMigratedWithCountsVerifiedAndABackupKept() throws Exception {
        Path base = legacyStore("store", 3);
        Path store = Path.of(base + ".mv.db");
        assertThat(H2FormatMigration.readFormat(store)).isEqualTo(2);

        new H2FormatMigration().migrate(base, store, "sa", "",
                "jdbc:h2:file:" + base + URL_PARAMS);

        assertThat(H2FormatMigration.readFormat(store)).isGreaterThanOrEqualTo(3);
        assertThat(Files.exists(Path.of(base + ".mv.db.backup-2.1"))).isTrue();
        try (Connection conn = DriverManager.getConnection(
                "jdbc:h2:file:" + base + URL_PARAMS, "sa", "");
             Statement st = conn.createStatement()) {
            var rs = st.executeQuery("SELECT COUNT(*) FROM app_user");
            rs.next();
            assertThat(rs.getLong(1)).isEqualTo(3);
            rs = st.executeQuery("SELECT name FROM project WHERE id = 1");
            rs.next();
            assertThat(rs.getString(1)).isEqualTo("p1");
        }
    }

    @Test
    void aFailedVerificationLeavesTheOriginalUntouched() throws Exception {
        Path base = legacyStore("broken", 2);
        Path store = Path.of(base + ".mv.db");
        byte[] before = Files.readAllBytes(store);

        // A lock file stands for a running instance; the migration must refuse outright.
        Files.write(Path.of(base + ".lock.db"), new byte[0]);
        assertThatThrownBy(() -> new H2FormatMigration().migrate(base, store, "sa", "",
                "jdbc:h2:file:" + base + URL_PARAMS))
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("lock");

        assertThat(Files.readAllBytes(store)).isEqualTo(before);
        assertThat(Files.exists(Path.of(base + "-h2up.mv.db"))).isFalse();
    }

    @Test
    void aCurrentFormatStoreIsLeftAlone() throws Exception {
        Path base = dir.resolve("fresh");
        try (Connection conn = DriverManager.getConnection(
                "jdbc:h2:file:" + base + URL_PARAMS, "sa", "");
             Statement st = conn.createStatement()) {
            st.execute("CREATE TABLE app_user(id BIGINT PRIMARY KEY)");
        }
        Path store = Path.of(base + ".mv.db");
        assertThat(H2FormatMigration.readFormat(store)).isGreaterThanOrEqualTo(3);
        long mtime = Files.getLastModifiedTime(store).toMillis();

        org.springframework.mock.env.MockEnvironment env =
                new org.springframework.mock.env.MockEnvironment();
        env.setProperty("spring.datasource.url", "jdbc:h2:file:" + base + URL_PARAMS);
        new H2FormatMigration().postProcessEnvironment(env, null);

        assertThat(Files.getLastModifiedTime(store).toMillis()).isEqualTo(mtime);
        assertThat(Files.exists(Path.of(base + ".mv.db.backup-2.1"))).isFalse();
    }
}
