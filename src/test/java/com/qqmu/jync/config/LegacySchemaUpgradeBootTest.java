package com.qqmu.jync.config;

import static org.assertj.core.api.Assertions.assertThat;

import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.Statement;

import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.test.context.TestPropertySource;

import com.qqmu.jync.repository.AppUserRepository;

/**
 * Regression for the v2.7.1 hardening upgrade: an installation whose metadata store already
 * holds rows must still boot. {@code totp_enabled} used to be NOT NULL, and H2/MySQL refuse
 * {@code ADD COLUMN ... NOT NULL} without a default on a non-empty table — the schema update
 * died halfway and every sign-in then failed on the missing column.
 *
 * <p>The store is created here with the pre-upgrade schema and one row, before the context
 * starts, so Hibernate's schema management meets exactly the production situation.
 */
@SpringBootTest
@TestPropertySource(properties = {
        "app.tls.enabled=false",
        "app.github-url=https://example.com/repo",
        "spring.datasource.url=jdbc:h2:mem:legacy-upgrade;MODE=MySQL;DB_CLOSE_DELAY=-1",
        "spring.quartz.job-store-type=memory"
})
class LegacySchemaUpgradeBootTest {

    static {
        try (Connection conn = DriverManager.getConnection(
                "jdbc:h2:mem:legacy-upgrade;MODE=MySQL;DB_CLOSE_DELAY=-1", "sa", "");
             Statement st = conn.createStatement()) {
            st.execute("CREATE TABLE app_user (id BIGINT AUTO_INCREMENT PRIMARY KEY, "
                    + "username VARCHAR(64) NOT NULL, password_hash VARCHAR(100) NOT NULL, "
                    + "role VARCHAR(16) NOT NULL, created_at TIMESTAMP, updated_at TIMESTAMP)");
            st.execute("INSERT INTO app_user (username, password_hash, role) "
                    + "VALUES ('admin', 'x', 'ADMIN')");
            st.execute("CREATE TABLE audit_event (id BIGINT AUTO_INCREMENT PRIMARY KEY, "
                    + "occurred_at TIMESTAMP NOT NULL, actor VARCHAR(64) NOT NULL, "
                    + "action VARCHAR(32) NOT NULL, detail VARCHAR(1024))");
            st.execute("INSERT INTO audit_event (occurred_at, actor, action) "
                    + "VALUES (CURRENT_TIMESTAMP, 'admin', 'LOGIN')");
        } catch (Exception e) {
            throw new IllegalStateException("legacy schema setup failed", e);
        }
    }

    @Autowired
    private AppUserRepository users;

    @Test
    void anExistingStoreWithRowsBootsAndReadsTheUpgradedColumns() {
        assertThat(users.findByUsername("admin")).isPresent()
                .get().extracting(user -> user.isTotpEnabled()).isEqualTo(false);
    }
}
