package com.qqmu.jync.config;

import java.sql.Driver;
import java.util.List;
import java.util.Map;

import org.springframework.boot.EnvironmentPostProcessor;
import org.springframework.boot.SpringApplication;
import org.springframework.core.env.ConfigurableEnvironment;
import org.springframework.core.env.MapPropertySource;
import org.springframework.util.StringUtils;

import com.qqmu.jync.service.connection.DriverLoader;

/**
 * Prepares an external metadata store before the DataSource and Hibernate are created.
 *
 * <p>Two things cannot wait for the Spring context:
 *
 * <ul>
 *   <li><b>An external JDBC driver.</b> Commercial GaussDB ships no driver in Jync, and the
 *       metadata DataSource is built during context refresh — the runtime driver loader used by
 *       sync connections runs too late. This class loads the jar appended to
 *       {@code sync.metadata.driver-jar} through the same {@link DriverLoader} shim, registers
 *       it with {@link java.sql.DriverManager}, and points {@code driver-class-name} at an
 *       application-loader shim: Hikari must not try to load the child-loader class itself.</li>
 *   <li><b>The Hibernate dialect.</b> Hibernate has no DM dialect and community dialects do not
 *       cover DM either; GaussDB needs the community dialect plus a fix. The explicit platform
 *       is set here, before {@code JpaProperties} binds, unless the deployment already chose
 *       one.</li>
 * </ul>
 */
public class MetadataStoreBootstrap implements EnvironmentPostProcessor {

    static final String DRIVER_JAR = "sync.metadata.driver-jar";
    static final String DRIVER_CLASS = "sync.metadata.driver-class";

    static final String DM_DIALECT = "com.qqmu.jync.config.JyncDmDialect";
    static final String GAUSS_DIALECT = "com.qqmu.jync.config.JyncGaussDialect";
    static final String YAS_DIALECT = "com.qqmu.jync.config.JyncYasDialect";
    /** KingbaseES in PG-compatibility mode speaks PG 12; Hibernate cannot infer that from
     *  the "KingbaseES" product name, so the platform is pinned here. */
    static final String KINGBASE_DIALECT = "org.hibernate.dialect.PostgreSQLDialect";

    @Override
    public void postProcessEnvironment(ConfigurableEnvironment environment,
                                       SpringApplication application) {
        String jarPath = environment.getProperty(DRIVER_JAR);
        if (StringUtils.hasText(jarPath)) {
            jarPath = environment.resolvePlaceholders(jarPath);
            registerExternalDriver(environment, jarPath);
        } else {
            selectBundledDriver(environment);
        }
        selectDialect(environment);
    }

    private void registerExternalDriver(ConfigurableEnvironment environment, String jarPath) {
        String driverClass = environment.getProperty(DRIVER_CLASS);
        if (StringUtils.hasText(driverClass)) {
            driverClass = environment.resolvePlaceholders(driverClass);
        }
        DriverLoader loader = new DriverLoader();
        if (!StringUtils.hasText(driverClass)) {
            List<String> discovered = loader.discoverDriverClasses(jarPath);
            if (discovered.size() == 1) {
                driverClass = discovered.get(0);
            } else if (discovered.isEmpty()) {
                throw new IllegalStateException("No JDBC driver is advertised in " + DRIVER_JAR
                        + "=" + jarPath + ". Set " + DRIVER_CLASS + " to the driver class name.");
            } else {
                throw new IllegalStateException("Several JDBC drivers are present in " + DRIVER_JAR
                        + "=" + jarPath + " (" + String.join(", ", discovered) + "). Set "
                        + DRIVER_CLASS + " to the one this metadata store uses.");
            }
        }
        ClassLoader driverLoader;
        try {
            driverLoader = loader.ensureDriverLoaded(driverClass, jarPath);
            Driver driver = (Driver) Class.forName(driverClass, true, driverLoader)
                    .getDeclaredConstructor().newInstance();
            MetadataDriverShim.install(driver);
        } catch (ReflectiveOperationException | RuntimeException e) {
            throw new IllegalStateException("Could not load the metadata JDBC driver "
                    + driverClass + " from " + DRIVER_JAR + "=" + jarPath + ": "
                    + e, e);
        }
        // Hikari loads classes through the application loader; point it at our shim, which
        // delegates to the driver instance living in the jar's child loader.
        String shim = MetadataDriverShim.class.getName();
        environment.getPropertySources().addFirst(new MapPropertySource("jyncMetadataDriver",
                Map.of("spring.datasource.driver-class-name", shim,
                        "spring.datasource.hikari.driver-class-name", shim)));
        System.out.println("[Jync] Metadata JDBC driver " + driverClass + " loaded from "
                + jarPath);
    }

    /**
     * application.yml names the H2 driver so the default file store works without a URL.
     * Pointing only SPRING_DATASOURCE_URL at DM/openGauss would leave that class in place and
     * H2 would reject the URL. Replace it with the bundled driver unless the operator chose a
     * driver explicitly. A commercial GaussDB driver is not bundled: without a jar the only
     * workable answer is the clear error below, not a silent H2 fallback.
     */
    private void selectBundledDriver(ConfigurableEnvironment environment) {
        String url = PostgresLobMigration.datasourceUrl(environment);
        if (url != null) {
            url = environment.resolvePlaceholders(url);
        }
        if (url == null) {
            return;
        }
        String datasourceDriver = environment.getProperty("spring.datasource.driver-class-name");
        String hikariDriver =
                environment.getProperty("spring.datasource.hikari.driver-class-name");
        boolean explicit = (StringUtils.hasText(datasourceDriver)
                        && !"org.h2.Driver".equals(datasourceDriver))
                || (StringUtils.hasText(hikariDriver) && !"org.h2.Driver".equals(hikariDriver));
        if (explicit) {
            return;
        }
        String driver = null;
        if (url.startsWith("jdbc:dm:")) {
            driver = "dm.jdbc.driver.DmDriver";
        } else if (url.startsWith("jdbc:opengauss:")) {
            driver = "org.opengauss.Driver";
        } else if (url.startsWith("jdbc:mysql:")) {
            driver = "com.mysql.cj.jdbc.Driver";
        } else if (url.startsWith("jdbc:mariadb:")) {
            driver = "org.mariadb.jdbc.Driver";
        } else if (url.startsWith("jdbc:postgresql:")) {
            driver = "org.postgresql.Driver";
        } else if (url.startsWith("jdbc:oracle:")) {
            driver = "oracle.jdbc.OracleDriver";
        } else if (url.startsWith("jdbc:yasdb:")) {
            driver = "com.yashandb.jdbc.Driver";
        } else if (url.startsWith("jdbc:kingbase8:")) {
            driver = "com.kingbase8.Driver";
        } else if (url.startsWith("jdbc:gaussdb:")) {
            for (String candidate : new String[] {
                    "com.huawei.gaussdb.jdbc.Driver",
                    "com.huawei.gauss200.jdbc.Driver"}) {
                try {
                    Class.forName(candidate);
                    driver = candidate;
                    break;
                } catch (ClassNotFoundException ignored) {
                    // Try the next known commercial class name.
                }
            }
            if (driver == null) {
                throw new IllegalStateException("A GaussDB metadata store needs its JDBC driver. "
                        + "Put gaussdbjdbc.jar on the server and set " + DRIVER_JAR
                        + " (optionally " + DRIVER_CLASS + ").");
            }
        }
        if (driver != null) {
            environment.getPropertySources().addFirst(new MapPropertySource(
                    "jyncMetadataBundledDriver", Map.of(
                            "spring.datasource.driver-class-name", driver,
                            "spring.datasource.hikari.driver-class-name", driver)));
            System.out.println("[Jync] Metadata JDBC driver " + driver + " selected for " + url);
        }
    }

    private void selectDialect(ConfigurableEnvironment environment) {
        if (StringUtils.hasText(environment.getProperty("spring.jpa.database-platform"))
                || StringUtils.hasText(
                        environment.getProperty("spring.jpa.properties.hibernate.dialect"))) {
            return;
        }
        String url = PostgresLobMigration.datasourceUrl(environment);
        if (url != null) {
            url = environment.resolvePlaceholders(url);
        }
        if (url == null) {
            return;
        }
        String dialect = null;
        if (url.startsWith("jdbc:dm:")) {
            dialect = DM_DIALECT;
        } else if (url.startsWith("jdbc:gaussdb:") || url.startsWith("jdbc:opengauss:")) {
            dialect = GAUSS_DIALECT;
        } else if (url.startsWith("jdbc:yasdb:")) {
            dialect = YAS_DIALECT;
        } else if (url.startsWith("jdbc:kingbase8:")) {
            dialect = KINGBASE_DIALECT;
        }
        if (dialect != null) {
            environment.getPropertySources().addFirst(new MapPropertySource("jyncMetadataDialect",
                    Map.of("spring.jpa.database-platform", dialect)));
            System.out.println("[Jync] Metadata store dialect " + dialect + " selected for " + url);
        }
    }
}
