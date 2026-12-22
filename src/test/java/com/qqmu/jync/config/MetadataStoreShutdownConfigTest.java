package com.qqmu.jync.config;

import static org.assertj.core.api.Assertions.assertThat;

import java.lang.reflect.Field;
import java.nio.file.Path;
import java.sql.Connection;
import java.sql.DriverManager;
import java.util.Map;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.springframework.mock.env.MockEnvironment;

/** Verifies the embedded H2 file store is detached from H2's own JVM shutdown hook. */
class MetadataStoreShutdownConfigTest {

    private static final String CLOSER_CLASS = "org.h2.engine.OnExitDatabaseCloser";

    @Test
    void detachesH2ExitCloserForFileStoreWithoutTouchingExternalStores(@TempDir Path dir)
            throws Exception {
        Class<?> closer = Class.forName(CLOSER_CLASS);
        Field instanceField = closer.getDeclaredField("INSTANCE");
        instanceField.setAccessible(true);
        Field registeredField = closer.getDeclaredField("registered");
        registeredField.setAccessible(true);
        Field terminatedField = closer.getDeclaredField("terminated");
        terminatedField.setAccessible(true);
        Field databasesField = closer.getDeclaredField("DATABASES");
        databasesField.setAccessible(true);
        Thread hook = (Thread) instanceField.get(null);

        boolean originalRegistered = registeredField.getBoolean(null);
        boolean originalTerminated = terminatedField.getBoolean(null);
        @SuppressWarnings("unchecked")
        Map<Object, Object> databases = (Map<Object, Object>) databasesField.get(null);

        String url = "jdbc:h2:file:" + dir.resolve("store")
                + ";MODE=MySQL;AUTO_SERVER=TRUE";
        // An external metadata database must not touch H2's hook at all.
        new MetadataStoreShutdownConfig(new MockEnvironment()
                .withProperty("spring.datasource.url", "jdbc:postgresql://db:5432/jync"))
                .detachH2ShutdownHook();
        assertThat(terminatedField.getBoolean(null)).isEqualTo(originalTerminated);

        try (Connection ignored = DriverManager.getConnection(url, "sa", "")) {
            assertThat(registeredField.getBoolean(null)).isTrue();

            new MetadataStoreShutdownConfig(new MockEnvironment()
                    .withProperty("spring.datasource.url", url))
                    .detachH2ShutdownHook();

            assertThat(terminatedField.getBoolean(null)).isTrue();
            // removeShutdownHook returns false when the hook is already detached.
            assertThat(Runtime.getRuntime().removeShutdownHook(hook)).isFalse();
        } finally {
            // Restore the JVM-wide H2 statics for the rest of the test suite.
            databases.clear();
            terminatedField.setBoolean(null, originalTerminated);
            try {
                Runtime.getRuntime().removeShutdownHook(hook);
            } catch (IllegalStateException ignored) {
                // Not expected in a unit test JVM.
            }
            if (originalRegistered && !originalTerminated) {
                try {
                    Runtime.getRuntime().addShutdownHook(hook);
                } catch (IllegalArgumentException alreadyRegistered) {
                    // Already present, e.g. the detachment assertion failed earlier.
                }
            }
            registeredField.setBoolean(null, originalRegistered);
        }
    }
}
