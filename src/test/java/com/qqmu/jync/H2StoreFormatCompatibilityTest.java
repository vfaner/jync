package com.qqmu.jync;

import static org.assertj.core.api.Assertions.assertThat;

import java.sql.Driver;

import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

/**
 * The embedded metadata store must stay readable across H2 major formats.
 *
 * <p>H2 2.2 changed the MVStore write format and refuses to open the files 2.1 wrote, so a
 * plain jar swap would fail at startup for every existing install. The contract since v2.7.2:
 * the engine runs on the 2.3 line AND {@link com.qqmu.jync.config.H2FormatMigration} ships the
 * 2.1 engine inside the jar to migrate old stores at first boot. This test fails the moment
 * either half is removed — bumping the pin without the migrator, or dropping the migrator
 * while 2.1 stores still exist in the field.
 */
class H2StoreFormatCompatibilityTest {

    @Test
    @DisplayName("embedded H2 runs the 2.3 line")
    void embeddedH2RunsTheMigratedLine() {
        Driver driver = new org.h2.Driver();

        assertThat(driver.getMajorVersion()).isEqualTo(2);
        assertThat(driver.getMinorVersion()).isEqualTo(3);
    }

    @Test
    @DisplayName("the legacy 2.1 engine ships inside the jar for the first-boot migration")
    void theLegacyEngineShipsForTheFirstBootMigration() throws Exception {
        assertThat(getClass().getResourceAsStream(
                com.qqmu.jync.config.H2FormatMigration.LEGACY_JAR_RESOURCE))
                .isNotNull();
        String factories = new String(getClass().getResourceAsStream(
                "/META-INF/spring.factories").readAllBytes(),
                java.nio.charset.StandardCharsets.UTF_8);
        assertThat(factories).contains("com.qqmu.jync.config.H2FormatMigration");
    }
}
