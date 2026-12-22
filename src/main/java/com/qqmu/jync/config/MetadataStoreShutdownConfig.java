package com.qqmu.jync.config;

import java.lang.reflect.Field;
import java.util.Locale;

import org.springframework.boot.context.event.ApplicationReadyEvent;
import org.springframework.context.event.EventListener;
import org.springframework.core.env.ConfigurableEnvironment;
import org.springframework.stereotype.Component;

import lombok.extern.slf4j.Slf4j;

/**
 * Detaches the embedded H2 metadata store from H2's own JVM shutdown hook.
 *
 * <p>By default H2 registers {@code org.h2.engine.OnExitDatabaseCloser} when a persistent
 * database opens. During JVM shutdown that hook closes the database concurrently with Spring's
 * shutdown hook, so Spring's later EntityManagerFactory/Hikari destruction can hit a already
 * closed database and log {@code Failed to release JPA EntityManager ... Database is already
 * closed ... [90121-232]}. The {@code DB_CLOSE_ON_EXIT=FALSE} URL flag would avoid the close,
 * but H2 2.x rejects it together with {@code AUTO_SERVER=TRUE} (the default local URL, needed
 * for external maintenance access), and its value is captured in a final field when the store
 * opens — a runtime {@code SET DB_CLOSE_ON_EXIT FALSE} does not change the hook's behaviour.
 *
 * <p>Instead remove H2's registered hook after startup and mark its closer as terminated so a
 * later connection (for example after the Hikari pool reconnects) cannot register it again.
 * Spring's ordered bean destruction then closes the EntityManagerFactory, Hikari pool and H2
 * file store normally. H2's internal class layout is pinned by {@code h2.version}; failure to
 * access it is logged at debug level and must never keep the application from serving.
 *
 * <p>Only an embedded H2 file store is touched. External metadata databases (MySQL, PostgreSQL,
 * Oracle, DM, Yashan, Kingbase, GaussDB) and H2 TCP servers have no JVM hook in this process.
 */
@Slf4j
@Component
public class MetadataStoreShutdownConfig {

    private static final String H2_EXIT_CLOSER = "org.h2.engine.OnExitDatabaseCloser";

    private final ConfigurableEnvironment environment;

    public MetadataStoreShutdownConfig(ConfigurableEnvironment environment) {
        this.environment = environment;
    }

    @EventListener(ApplicationReadyEvent.class)
    public void detachH2ShutdownHook() {
        String url = PostgresLobMigration.datasourceUrl(environment);
        if (url == null || !url.trim().toLowerCase(Locale.ROOT).startsWith("jdbc:h2:file:")) {
            return;
        }
        try {
            Class<?> closerClass = Class.forName(H2_EXIT_CLOSER);
            Field instanceField = closerClass.getDeclaredField("INSTANCE");
            instanceField.setAccessible(true);
            Object instance = instanceField.get(null);
            if (instance instanceof Thread hook) {
                try {
                    Runtime.getRuntime().removeShutdownHook(hook);
                } catch (IllegalStateException alreadyShuttingDown) {
                    // Nothing to detach if the JVM is already on its way out.
                }
            }
            // Keep H2 from re-adding the hook if all pooled connections are later closed and
            // the file database is opened again. `terminated` is exactly the flag register()
            // checks before touching Runtime, so setting it makes any future registration a
            // no-op as well.
            Field terminatedField = closerClass.getDeclaredField("terminated");
            terminatedField.setAccessible(true);
            terminatedField.setBoolean(null, true);
            log.debug("Detached H2 shutdown hook for metadata store {}", url);
        } catch (ReflectiveOperationException | RuntimeException | LinkageError e) {
            // Shutdown hygiene only: keep serving even if H2's internals change in an upgrade.
            log.debug("Could not detach H2 shutdown hook for the metadata store: {}",
                    e.toString());
        }
    }
}
