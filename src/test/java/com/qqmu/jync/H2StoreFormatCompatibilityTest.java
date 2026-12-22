package com.qqmu.jync;

import static org.assertj.core.api.Assertions.assertThat;

import java.nio.charset.StandardCharsets;

import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

/**
 * The embedded metadata store runs on the H2 2.3 line. v2.8.0 removed the bundled H2 2.1.214
 * legacy engine and first-boot H2FormatMigration: old 2.1-format stores must be migrated with
 * v2.7.x (or through the config-package export/import path) before upgrading.
 */
class H2StoreFormatCompatibilityTest {

    @Test
    @DisplayName("embedded H2 runs the 2.3 line")
    void embeddedH2RunsTheMigratedLine() {
        org.h2.Driver driver = new org.h2.Driver();

        assertThat(driver.getMajorVersion()).isEqualTo(2);
        assertThat(driver.getMinorVersion()).isEqualTo(3);
    }

    @Test
    @DisplayName("the legacy 2.1 engine and migration post-processor are gone")
    void theLegacyEngineAndMigrationAreRemoved() throws Exception {
        assertThat(getClass().getResource("/h2-legacy/h2-2.1.214.jar")).isNull();
        String factories = new String(getClass().getResourceAsStream(
                "/META-INF/spring.factories").readAllBytes(), StandardCharsets.UTF_8);
        assertThat(factories).doesNotContain("H2FormatMigration");
    }
}
