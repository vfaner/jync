package com.qqmu.jync.it;

import java.time.Duration;

import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;
import org.testcontainers.containers.GenericContainer;
import org.testcontainers.containers.wait.strategy.Wait;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.utility.DockerImageName;

/**
 * The metadata-store contract on a real Dameng instance: schema creation, identity keys,
 * CLOB/JSON columns, enum varchar columns, and the full config export/import round-trip.
 *
 * <p>Explicit run: {@code mvn test -Dtest=ConfigMigrationDmIT}. Skipped without Docker.
 */
@Testcontainers(disabledWithoutDocker = true)
class ConfigMigrationDmIT extends AbstractConfigMigrationIT {

    @Container
    private static final GenericContainer<?> DM =
            new GenericContainer<>(DockerImageName.parse("xuxuclassmate/dameng:latest"))
                    .withEnv("SYSDBA_PWD", "SYSDBA001")
                    .withEnv("INSTANCE_NAME", "instance")
                    .withExposedPorts(5236)
                    .waitingFor(Wait.forListeningPort())
                    .withStartupTimeout(Duration.ofMinutes(3));

    @DynamicPropertySource
    static void datasource(DynamicPropertyRegistry registry) {
        registry.add("spring.datasource.url",
                () -> "jdbc:dm://" + DM.getHost() + ":" + DM.getMappedPort(5236));
        registry.add("spring.datasource.username", () -> "SYSDBA");
        registry.add("spring.datasource.password", () -> "SYSDBA001");
        registry.add("spring.datasource.driver-class-name", () -> "dm.jdbc.driver.DmDriver");
        registry.add("spring.jpa.database-platform",
                () -> "com.qqmu.jync.config.JyncDmDialect");
    }
}
