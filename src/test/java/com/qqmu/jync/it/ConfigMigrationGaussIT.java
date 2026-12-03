package com.qqmu.jync.it;

import java.sql.Connection;
import java.sql.DriverManager;
import java.time.Duration;

import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;
import org.testcontainers.containers.GenericContainer;
import org.testcontainers.containers.wait.strategy.WaitStrategy;
import org.testcontainers.containers.wait.strategy.WaitStrategyTarget;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.utility.DockerImageName;

/**
 * The metadata-store contract on a real openGauss/GaussDB kernel: schema creation with the
 * community GaussDB dialect, bigserial identity, text LOBs, enum varchar columns, and the full
 * config export/import round-trip. Commercial GaussDB uses the same dialect with its own
 * external driver jar via {@code sync.metadata.driver-jar}.
 *
 * <p>Explicit run: {@code mvn test -Dtest=ConfigMigrationGaussIT}. Skipped without Docker.
 */
@Testcontainers(disabledWithoutDocker = true)
class ConfigMigrationGaussIT extends AbstractConfigMigrationIT {

    @Container
    private static final GenericContainer<?> GAUSS =
            new GenericContainer<>(DockerImageName.parse("opengauss/opengauss:5.0.0"))
                    .withEnv("GS_PASSWORD", "Jync#test123")
                    .withExposedPorts(5432)
                    .waitingFor(new JdbcReady())
                    .withStartupTimeout(Duration.ofMinutes(4));

    @DynamicPropertySource
    static void datasource(DynamicPropertyRegistry registry) {
        registry.add("spring.datasource.url",
                () -> "jdbc:opengauss://" + GAUSS.getHost() + ":" + GAUSS.getMappedPort(5432)
                        + "/postgres");
        registry.add("spring.datasource.username", () -> "gaussdb");
        registry.add("spring.datasource.password", () -> "Jync#test123");
        registry.add("spring.datasource.driver-class-name", () -> "org.opengauss.Driver");
        registry.add("spring.jpa.database-platform",
                () -> "com.qqmu.jync.config.JyncGaussDialect");
    }

    /**
     * The openGauss entrypoint starts listening before the database accepts authenticated
     * connections; a plain port wait connects too early. Poll a real JDBC connection instead.
     */
    private static final class JdbcReady implements WaitStrategy {
        private Duration timeout = Duration.ofMinutes(4);

        @Override
        public WaitStrategy withStartupTimeout(Duration timeout) {
            this.timeout = timeout;
            return this;
        }

        @Override
        public void waitUntilReady(WaitStrategyTarget target) {
            long deadline = System.nanoTime() + timeout.toNanos();
            Exception last = null;
            while (System.nanoTime() < deadline) {
                String url = "jdbc:opengauss://" + target.getHost() + ":"
                        + target.getMappedPort(5432) + "/postgres";
                try (Connection ignored = DriverManager.getConnection(url, "gaussdb",
                        "Jync#test123")) {
                    return;
                } catch (Exception e) {
                    last = e;
                    try {
                        Thread.sleep(2_000);
                    } catch (InterruptedException interrupted) {
                        Thread.currentThread().interrupt();
                        throw new IllegalStateException("interrupted while waiting for openGauss",
                                interrupted);
                    }
                }
            }
            throw new IllegalStateException("openGauss did not accept JDBC connections", last);
        }
    }
}
