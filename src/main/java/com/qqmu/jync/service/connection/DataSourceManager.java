package com.qqmu.jync.service.connection;

import java.sql.Connection;
import java.sql.SQLException;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;

import jakarta.annotation.PreDestroy;
import javax.sql.DataSource;

import org.springframework.stereotype.Service;
import org.springframework.util.StringUtils;

import com.qqmu.jync.config.SyncProperties;
import com.qqmu.jync.model.DatabaseConfig;
import com.qqmu.jync.model.DatabaseType;
import com.qqmu.jync.util.CryptoUtil;
import com.qqmu.jync.service.iotdb.IotdbJdbcSupport;
import com.zaxxer.hikari.HikariConfig;
import com.zaxxer.hikari.HikariDataSource;

import lombok.extern.slf4j.Slf4j;

/**
 * Owns the pooled {@link DataSource} for every configured database.
 *
 * <p>Pools are cached by config id and keyed additionally by a fingerprint of the
 * connection settings, so editing a connection transparently replaces its pool instead of
 * leaving stale credentials in use.
 */
@Service
@Slf4j
public class DataSourceManager {

    /** Connect timeout for ordinary pools; also the transient one the test button uses. */
    private static final long DEFAULT_CONNECT_TIMEOUT_MS = 15_000;

    /**
     * Health dots must answer quickly (the page watches a dozen databases at once) but 3s
     * proved too tight for real remote servers: DNS + TCP + TLS + auth on a VPN link
     * intermittently takes longer, so probes failed with Hikari's "Connection is not
     * available, request timed out after 3000ms (total=0, ...)" while the 15s test button
     * succeeded — false "异常" badges and DB_UNHEALTHY alerts. Probes run two at a time, so
     * the page/alert budgets are scaled with the connection count
     * ({@code DatabaseHealthService.budgetFor}); 6s stays far below the test button's 15s.
     */
    static final long PROBE_CONNECT_TIMEOUT_MS = 6_000;

    /** How often a deferred borrow re-checks a full pool; a seat frees at a chunk boundary. */
    private static final long SEAT_POLL_INTERVAL_MS = 200L;

    private final DriverLoader driverLoader;
    private final CryptoUtil cryptoUtil;
    private final SyncProperties properties;

    /** This instance's own metadata-store URL; a sync connection may not point back at it. */
    @org.springframework.beans.factory.annotation.Value("${spring.datasource.url:}")
    private String metadataUrl;

    private final Map<Long, CachedDataSource> cache = new ConcurrentHashMap<>();

    public DataSourceManager(DriverLoader driverLoader, CryptoUtil cryptoUtil,
                             SyncProperties properties) {
        this.driverLoader = driverLoader;
        this.cryptoUtil = cryptoUtil;
        this.properties = properties;
    }

    /** Returns the pooled data source for a saved configuration, creating it on first use. */
    public DataSource getDataSource(DatabaseConfig config) {
        Objects.requireNonNull(config, "config");
        rejectNativeMongo(config);
        if (config.getId() == null) {
            // An unsaved config has no identity to cache under; handing out an uncached pool
            // here leaks one per call (threads, sockets) because no caller can know to close
            // it. Transient tests must go through createTransientDataSource instead.
            throw new IllegalArgumentException(
                    "getDataSource requires a saved config; use createTransientDataSource for unsaved ones");
        }
        String fingerprint = fingerprint(config);
        CachedDataSource cached = cache.get(config.getId());
        if (cached != null && cached.fingerprint.equals(fingerprint)) {
            return cached.dataSource;
        }
        synchronized (this) {
            cached = cache.get(config.getId());
            if (cached != null && cached.fingerprint.equals(fingerprint)) {
                return cached.dataSource;
            }
            // Create BEFORE touching the cache entry: if the rebuild throws (bad jar path,
            // unreachable custom driver class, ...), the old pool stays cached and keeps
            // serving. Closing first and creating second would leave a closed pool in the
            // cache under an unchanged fingerprint — every later call then fails with
            // "pool has been closed" until restart.
            HikariDataSource ds = createDataSource(config,
                    com.qqmu.jync.service.task.FullLoadCapacity.poolSize(properties, config));
            CachedDataSource previous = cache.put(config.getId(), new CachedDataSource(fingerprint, ds));
            if (previous != null) {
                log.info("Connection settings for '{}' changed; rebuilding its pool", config.getName());
                closeQuietly(previous.dataSource);
            }
            return ds;
        }
    }

    /**
     * Opens a connection. The caller is responsible for closing it; use
     * try-with-resources so it returns to the pool.
     */
    public Connection getConnection(DatabaseConfig config) throws SQLException {
        return getDataSource(config).getConnection();
    }

    /**
     * Opens a connection for a sync cycle, waiting for a seat on a pool that another task
     * has fully checked out and deferring to the next fire if none frees in time.
     *
     * <p>Workers borrow per chunk, so a parallelism-4 full load takes every seat of a
     * five-connection pool at each boundary; a second task on the same configuration then
     * blocks for Hikari's fifteen-second timeout and fails its whole cycle. Waiting here
     * turns that error into a queue. The database actually being unreachable surfaces as a
     * {@link SQLException} either way — only a pool whose own counters show every seat in
     * use is contention, so a real failure is never downgraded.
     *
     * @throws PoolContentionException when no seat frees within {@code sync.pool-wait-ms}
     */
    public Connection getConnectionOrDefer(DatabaseConfig config) throws SQLException {
        long deadline = System.currentTimeMillis() + Math.max(0L, properties.getPoolWaitMs());
        while (true) {
            if (isPoolSaturated(config)) {
                long remaining = deadline - System.currentTimeMillis();
                if (remaining <= 0L) {
                    throw new PoolContentionException(poolBusyMessage(config));
                }
                if (!sleepForSeat(Math.min(SEAT_POLL_INTERVAL_MS, remaining))) {
                    // Being interrupted here is a stop or a shutdown, not a fault: restore
                    // the flag and let the run be deferred rather than turning it into an
                    // ERROR row. The caller's stop checks run on the next boundary anyway.
                    Thread.currentThread().interrupt();
                    throw new PoolContentionException(poolBusyMessage(config));
                }
                continue;
            }
            try {
                return getConnection(config);
            } catch (SQLException e) {
                // The seat held at check time went away before the borrow: the pool is
                // full again, so this is still contention, not a broken database.
                if (isPoolSaturated(config)) {
                    throw new PoolContentionException(poolBusyMessage(config));
                }
                throw e;
            }
        }
    }

    /**
     * Whether every connection of the cached pool for {@code config} is checked out. An
     * unsaved or never-opened configuration has no pool yet and therefore no contention;
     * the borrow itself will create one.
     */
    public boolean isPoolSaturated(DatabaseConfig config) {
        if (config == null || config.getId() == null) {
            return false;
        }
        CachedDataSource cached = cache.get(config.getId());
        return cached != null && isSaturated(cached.dataSource);
    }

    /** Reads saturation from the pool's own counters — never guessed from error messages. */
    static boolean isSaturated(HikariDataSource pool) {
        if (pool == null) {
            return false;
        }
        com.zaxxer.hikari.HikariPoolMXBean bean = pool.getHikariPoolMXBean();
        int max = pool.getMaximumPoolSize();
        if (bean == null || max <= 0) {
            return false;
        }
        return bean.getActiveConnections() >= max;
    }

    private static boolean sleepForSeat(long millis) {
        try {
            Thread.sleep(millis);
            return true;
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            return false;
        }
    }

    private String poolBusyMessage(DatabaseConfig config) {
        return "Connection pool for '" + (config.getName() == null ? config.getId() : config.getName())
                + "' is fully in use by another task";
    }

    /**
     * Creates a short-lived pool for an unsaved config (a test from an unsubmitted form).
     * Never cached — the caller MUST close the returned pool, ideally with
     * try-with-resources.
     */
    public HikariDataSource createTransientDataSource(DatabaseConfig config) {
        return createTransientDataSource(config, 2);
    }

    /**
     * Short-lived pool with an explicit ceiling for callers that run several operations
     * concurrently on one connection (workflow nodes, ETL batch members).
     */
    public HikariDataSource createTransientDataSource(DatabaseConfig config, int poolSize) {
        Objects.requireNonNull(config, "config");
        rejectNativeMongo(config);
        return createDataSource(config, Math.max(2, poolSize));
    }

    /**
     * A one-connection pool for the connections page's health dot.
     *
     * <p>Deliberately smaller and shorter than any other pool: the health check must never be
     * the reason a source database has one more idle session, and an unreachable host has to
     * give up in seconds instead of the test button's fifteen. Never cached; the caller closes
     * it with try-with-resources.
     */
    public HikariDataSource createProbeDataSource(DatabaseConfig config) {
        Objects.requireNonNull(config, "config");
        rejectNativeMongo(config);
        return createDataSource(config, 1, PROBE_CONNECT_TIMEOUT_MS);
    }

    private HikariDataSource createDataSource(DatabaseConfig config, int poolSize) {
        return createDataSource(config, poolSize, DEFAULT_CONNECT_TIMEOUT_MS);
    }

    private HikariDataSource createDataSource(DatabaseConfig config, int poolSize,
                                              long connectTimeoutMs) {
        String driverClass = resolveDriverClass(config);
        String jdbcUrl = buildJdbcUrl(config);

        // Register the driver before Hikari tries to resolve the class itself.
        ClassLoader driverClassLoader =
                driverLoader.ensureDriverLoaded(driverClass, config.getCustomJarPath());

        // HikariCP resolves driverClassName through the thread context class loader, falling
        // back to its own. A driver loaded from a user-supplied jar lives in a child
        // URLClassLoader that neither of those can see, so "Test connection" failed with
        // "Failed to load driver class ... in either of HikariConfig class loader or Thread
        // context classloader" for every custom driver (GaussDB, domestic databases, ...).
        // Point the context loader at the driver's loader while the pool is built; pool
        // creation instantiates the driver and resolves its class in this window.
        Thread thread = Thread.currentThread();
        ClassLoader previousLoader = thread.getContextClassLoader();
        thread.setContextClassLoader(driverClassLoader);
        try {
            HikariConfig hikari = new HikariConfig();
            hikari.setJdbcUrl(jdbcUrl);
            hikari.setDriverClassName(driverClass);
            hikari.setUsername(config.getUsername());
            hikari.setPassword(cryptoUtil.decrypt(config.getPassword()));
            for (Map.Entry<String, String> property : connectionProperties(config).entrySet()) {
                hikari.addDataSourceProperty(property.getKey(), property.getValue());
            }
            hikari.setPoolName("jync-" + (config.getName() == null ? "adhoc" : config.getName()));
            hikari.setMaximumPoolSize(poolSize);
            hikari.setMinimumIdle(1);
            hikari.setConnectionTimeout(connectTimeoutMs);
            hikari.setValidationTimeout(Math.min(5_000, connectTimeoutMs));
            if (config.effectiveType() == DatabaseType.IOTDB) {
                // IoTDB's Connection.isValid only checks the client-side closed flag; without
                // an explicit test query Hikari treats dead server connections as alive.
                hikari.setConnectionTestQuery(IotdbJdbcSupport.VALIDATION_QUERY);
            }
            // A one-connection pool (the health probe) is fixed-size: HikariCP warns on every
            // probe that idleTimeout has no effect. Disable it there; larger pools keep it.
            hikari.setIdleTimeout(poolSize > 1 ? 300_000L : 0L);
            hikari.setMaxLifetime(1_800_000);
            // Fail fast on a bad connection instead of blocking the sync job for minutes.
            hikari.setInitializationFailTimeout(-1);
            hikari.setAutoCommit(true);

            log.debug("Creating pool for '{}' -> {}", config.getName(), redactJdbcUrl(jdbcUrl));
            return new HikariDataSource(hikari);
        } finally {
            thread.setContextClassLoader(previousLoader);
        }
    }

    /** Debug-log form of a JDBC URL: query credentials are masked, never written to disk. */
    private static String redactJdbcUrl(String url) {
        if (url == null) {
            return null;
        }
        return url.replaceAll(
                "(?i)((?:user|password|passwd|pwd|secret|token|apikey|api_key|access_token)\\s*=\\s*)[^&;\\s]+",
                "$1***");
    }

    public String resolveDriverClass(DatabaseConfig config) {
        rejectNativeMongo(config);
        if (config.getType() == DatabaseType.CUSTOM || StringUtils.hasText(config.getCustomDriver())) {
            if (!StringUtils.hasText(config.getCustomDriver())) {
                throw new IllegalArgumentException("error.custom.driver.required");
            }
            return config.getCustomDriver().trim();
        }
        if (config.getType() == null) {
            throw new IllegalArgumentException("error.connection.type.required");
        }
        String driver = config.getType().getDriverClassName();
        if (!StringUtils.hasText(driver)) {
            throw new IllegalArgumentException("driver.class.required");
        }
        return driver;
    }

    /**
     * P0-2: root-service URL for CDB mining, rebuilt from the configured host/port plus
     * the CDB name (the root service name by Oracle convention), extra params appended
     * through the same sanitizer as any other URL. Returns null when no safe derivation
     * exists — custom-URL sources (string surgery on a hand-pasted descriptor could
     * silently point mining at the wrong service) and non-Oracle types.
     */
    public String buildOracleRootUrl(DatabaseConfig config, String cdbName) {
        if (config.getType() != DatabaseType.ORACLE || StringUtils.hasText(config.getCustomUrl())) {
            return null;
        }
        int port = config.getPort() != null ? config.getPort() : DatabaseType.ORACLE.getDefaultPort();
        String host = StringUtils.hasText(config.getHost()) ? config.getHost() : "localhost";
        String url = String.format(DatabaseType.ORACLE.getUrlTemplate(), host, port, cdbName);
        return appendExtraParams(url, config);
    }

    /**
     * P0-2: opens the CDB$ROOT mining connection for {@code config} — root URL derived
     * from the CDB name, miner credentials decrypted here so the caller never handles
     * the plaintext. Throws when no safe root URL exists (custom-URL sources).
     */
    public Connection openOracleRootConnection(DatabaseConfig config, String cdbName)
            throws SQLException {
        String url = buildOracleRootUrl(config, cdbName);
        if (url == null) {
            throw new SQLException("Cannot derive a CDB$ROOT URL for connection '"
                    + config.getName() + "' — custom-URL sources must be reconfigured with"
                    + " host/port/service so the root service URL can be derived");
        }
        return openUnpooled(resolveDriverClass(config), config.getCustomJarPath(), url,
                config.getMinerUsername(), cryptoUtil.decrypt(config.getMinerPassword()));
    }

    /**
     * P0-2: one unpooled connection for the CDB$ROOT mining session. A consumer holds a
     * single long-lived LogMiner connection, so pooling buys nothing and would add pool
     * eviction edge cases; the caller owns the close. Driver readiness goes through the
     * same {@link DriverLoader} path as pooled connections.
     */
    public Connection openUnpooled(String driverClass, String jarPath, String jdbcUrl,
                                   String username, String password) throws SQLException {
        driverLoader.ensureDriverLoaded(driverClass, jarPath);
        return java.sql.DriverManager.getConnection(jdbcUrl, username, password);
    }

    /**
     * Opens a fresh, non-pooled connection for a consumer that must not reuse a backend
     * across operations. KingbaseES's syslogical_output leaks a relcache callback on every
     * pg_logical_slot_peek_binary_changes invocation; a reused backend fails with
     * "out of relcacheCallbackList slots" after about eight peeks. The caller owns close().
     */
    public Connection openFreshConnection(DatabaseConfig config) throws SQLException {
        if (config == null) {
            throw new SQLException("A source connection is required");
        }
        return openUnpooled(resolveDriverClass(config), config.getCustomJarPath(),
                buildJdbcUrl(config), config.getUsername(), cryptoUtil.decrypt(config.getPassword()));
    }

    /**
     * One unpooled connection in replication mode, for logical replication streaming.
     * pgjdbc and the KingbaseES driver only accept {@code START_REPLICATION} on a connection
     * opened with the {@code replication=database} startup property, which no pooled URL
     * carries (the pool is also the wrong lifetime: the stream outlives every normal cycle).
     * Other PG-family forks (openGauss, HighGo, Vastbase) stay on the polling transport.
     */
    public Connection openReplicationConnection(DatabaseConfig config) throws SQLException {
        if (config == null) {
            throw new SQLException("A source connection is required for replication streaming");
        }
        String driverClass = resolveDriverClass(config);
        boolean pgDriver = driverClass.startsWith("org.postgresql.");
        boolean kingbaseDriver = driverClass.startsWith("com.kingbase8.");
        if (!pgDriver && !kingbaseDriver) {
            throw new SQLException("Logical replication streaming needs the PostgreSQL or"
                    + " KingbaseES JDBC driver; connection '" + config.getName()
                    + "' uses " + driverClass);
        }
        return openUnpooled(driverClass, config.getCustomJarPath(),
                replicationUrl(buildJdbcUrl(config)),
                config.getUsername(), cryptoUtil.decrypt(config.getPassword()));
    }

    /**
     * Adds pgjdbc's replication startup properties unless the operator's URL already sets
     * them. {@code assumeMinServerVersion} is not optional: pgjdbc omits the
     * {@code replication} startup parameter when its assumed server version is below 9.4,
     * and the server then answers {@code START_REPLICATION} with a syntax error.
     */
    public static String replicationUrl(String url) {
        if (url == null) {
            return null;
        }
        String result = url.trim();
        if (!hasUrlParam(result, "replication")) {
            result = appendUrlParam(result, "replication=database");
        }
        if (!hasUrlParam(result, "assumeMinServerVersion")) {
            result = appendUrlParam(result, "assumeMinServerVersion=9.4");
        }
        return result;
    }

    private static boolean hasUrlParam(String url, String name) {
        return java.util.regex.Pattern.compile(
                        "(?i)[?&;]\\s*" + java.util.regex.Pattern.quote(name) + "\\s*=")
                .matcher(url).find();
    }

    private static String appendUrlParam(String url, String pair) {
        if (url.endsWith("?") || url.endsWith("&")) {
            return url + pair;
        }
        return url + (url.contains("?") ? "&" : "?") + pair;
    }

    /** Builds the JDBC URL from the template for the type, or uses the custom URL verbatim. */
    public String buildJdbcUrl(DatabaseConfig config) {
        rejectNativeMongo(config);
        String url;
        if (StringUtils.hasText(config.getCustomUrl())) {
            url = config.getCustomUrl().trim();
        } else {
            DatabaseType type = config.getType();
            if (type == DatabaseType.CUSTOM) {
                throw new IllegalArgumentException("error.custom.url.required");
            }
            if (type == null) {
                throw new IllegalArgumentException("error.connection.type.required");
            }
            String host = StringUtils.hasText(config.getHost()) ? config.getHost() : "localhost";
            String dbName = config.getDatabaseName() == null ? "" : config.getDatabaseName();
            // host/dbName are interpolated into the template; a separator in either would
            // smuggle driver properties past the per-key extraParams validation.
            rejectIdentifierSmuggling(host, config.getName());
            rejectIdentifierSmuggling(dbName, config.getName());
            // A named SQL Server instance has no fixed port; the driver resolves it via the
            // SQL Browser. Emitting the default-instance port 1433 there guarantees a timeout,
            // so a blank port is honored for products that declare a portless template.
            if (config.getPort() == null && type.allowsBlankPort()) {
                url = String.format(type.getPortlessUrlTemplate(), host, dbName);
            } else {
                int port = config.getPort() != null ? config.getPort() : type.getDefaultPort();
                url = String.format(type.getUrlTemplate(), host, port, dbName);
            }
        }
        url = disableTinyIntBooleanCollapse(appendExtraParams(url, config));
        url = enableBatchRewrites(url);
        url = configureOpenGaussBatchMode(url);
        url = enableSqlServerStatementPooling(url);
        url = disableGaussDbBlobMode(url);
        url = forceUnspecifiedStrings(url);
        url = disableStreamingResultTimeout(url);
        url = appendSocketTimeout(url);
        // The extraParams blacklist alone is not enough: a custom URL or an interpolated
        // host/dbName can carry dangerous properties directly. Validate the assembled URL.
        rejectDangerousUrlProperties(url, config.getName());
        rejectSelfMetadataStore(url, config.getName());
        return url;
    }

    /**
     * Adds the driver's batch-rewrite flag to a custom URL that does not carry one. The
     * presets already include it; a pasted {@code jdbc:mysql://…} or
     * {@code jdbc:postgresql://…} silently lost it, so every {@code executeBatch()} went back
     * to one network round trip per row. An explicit value (including {@code false}) wins.
     */
    /**
     * Enables mssql-jdbc's client-side prepared-statement cache on SQL Server URLs that do
     * not choose for themselves. CDC opens one PreparedStatement per table per source
     * transaction; without the cache the driver re-prepares the server handle every time
     * (repo benchmark: 1690 ms → 1310 ms for 1000 single-row transactions, ~1.29×). An
     * explicit value in the URL (including the driver's own disable switch) wins.
     */
    static String enableSqlServerStatementPooling(String url) {
        if (url == null
                || !url.toLowerCase(java.util.Locale.ROOT).startsWith("jdbc:sqlserver:")) {
            return url;
        }
        String result = url.endsWith(";") ? url.substring(0, url.length() - 1) : url;
        if (!hasSemicolonSetting(result, "disableStatementPooling")) {
            result += ";disableStatementPooling=false";
        }
        if (!hasSemicolonSetting(result, "statementPoolingCacheSize")) {
            result += ";statementPoolingCacheSize=50";
        }
        return result;
    }

    private static boolean hasSemicolonSetting(String url, String key) {
        for (String part : url.split(";")) {
            int eq = part.indexOf('=');
            if (eq > 0 && part.substring(0, eq).trim().equalsIgnoreCase(key)) {
                return true;
            }
        }
        return false;
    }

    static String enableBatchRewrites(String url) {
        if (url == null) {
            return null;
        }
        String lower = url.toLowerCase(java.util.Locale.ROOT);
        String key;
        if (lower.startsWith("jdbc:mysql:") || lower.startsWith("jdbc:mariadb:")
                || lower.startsWith("jdbc:oceanbase:")) {
            key = "rewriteBatchedStatements";
        } else if (lower.startsWith("jdbc:postgresql:")
                || lower.startsWith("jdbc:kingbase8:")
                || lower.startsWith("jdbc:opengauss:")
                || lower.startsWith("jdbc:highgo:")
                || lower.startsWith("jdbc:vastbase:")
                || lower.startsWith("jdbc:gaussdb:")) {
            key = "reWriteBatchedInserts";
        } else {
            return url;
        }
        // openGauss/GaussDB/Vastbase drivers enable their native batchMode by default and
        // break when it is combined with the client-side reWriteBatchedInserts rewrite
        // (openGauss throws at the first executeBatch; GaussDB 506 sends only the first
        // row's bind parameters after the driver switches to a server-side statement).
        // Respect an explicit batchMode setting; otherwise force batchMode=off and keep the
        // rewrite flag.
        boolean compatBatch = lower.startsWith("jdbc:opengauss:")
                || lower.startsWith("jdbc:vastbase:")
                || lower.startsWith("jdbc:gaussdb:");
        if (compatBatch) {
            String batchMode = urlParameterValue(url, "batchMode");
            if (batchMode != null && !"off".equalsIgnoreCase(batchMode)
                    && !"false".equalsIgnoreCase(batchMode)) {
                return setUrlParameter(url, key, "false");
            }
        }
        if (hasUrlParameter(url, key)) {
            return url;
        }
        String separator = url.indexOf('?') >= 0 ? "&" : (url.indexOf(';') >= 0 ? ";" : "?");
        return url + separator + key + "=true";
    }

    private static String setUrlParameter(String url, String key, String value) {
        java.util.regex.Matcher matcher = java.util.regex.Pattern.compile(
                        "(?i)([?&;]\\s*" + java.util.regex.Pattern.quote(key)
                                + "\\s*=\\s*)([^&;]*)")
                .matcher(url);
        if (!matcher.find()) {
            return url;
        }
        return url.substring(0, matcher.start(2)) + value + url.substring(matcher.end(2));
    }

    /**
     * openGauss 5.0's driver defaults its proprietary {@code batchMode} to on; combining it
     * with the {@code reWriteBatchedInserts=true} Jync adds throws at the first executeBatch.
     * Jync's batch rewrite path is the verified one, so force {@code batchMode=off} unless
     * the operator set batchMode explicitly (or explicitly disabled the rewrite, where the
     * driver-native batch can remain active).
     */
    private String configureOpenGaussBatchMode(String url) {
        String lower = url == null ? "" : url.toLowerCase(java.util.Locale.ROOT);
        if (url == null || !(lower.startsWith("jdbc:opengauss:")
                || lower.startsWith("jdbc:vastbase:")
                || lower.startsWith("jdbc:gaussdb:"))) {
            return url;
        }
        if (hasUrlParameter(url, "batchMode")) {
            return url;
        }
        String rewrite = urlParameterValue(url, "reWriteBatchedInserts");
        if (rewrite != null && rewrite.equalsIgnoreCase("false")) {
            return url;
        }
        return appendGaussDbParam(url, "batchMode=off");
    }

    private static String urlParameterValue(String url, String key) {
        for (String token : url.split("[?&;]")) {
            int eq = token.indexOf('=');
            if (eq > 0 && token.substring(0, eq).trim().equalsIgnoreCase(key)) {
                return token.substring(eq + 1).trim();
            }
        }
        return null;
    }

    private static boolean hasUrlParameter(String url, String key) {
        // Both separator styles exist in the bundled products; tokens from the scheme/host
        // portion simply never match the property name.
        for (String token : url.split("[?&;]")) {
            int eq = token.indexOf('=');
            String name = (eq >= 0 ? token.substring(0, eq) : token).trim();
            if (name.equalsIgnoreCase(key)) {
                return true;
            }
        }
        return false;
    }

    /**
     * Forces {@code blobMode=off} on GaussDB URLs unless the operator set it explicitly
     * (in extra parameters or a custom URL).
     *
     * <p>The Huawei driver defaults {@code blobMode} to {@code on}, where
     * {@code setBytes}/{@code setBinaryStream} bind values as the Oracle-style {@code blob}
     * type. Jync's GaussDB dialect creates targets from the PostgreSQL mapping
     * ({@code bytea}), so a blob-typed parameter is rejected — "column ... is of type bytea
     * but expression is of type blob". Huawei's migration guide recommends {@code off} for
     * systems coming from PostgreSQL, which is exactly this mapping. The preset can also be
     * a source, so the rule applies to both roles; a deployment whose existing binary
     * columns are the A-compatibility {@code blob} type can set {@code blobMode=on}
     * explicitly. A custom {@code jdbc:gaussdb:} URL gets the same treatment as the preset.
     *
     * <p>{@code batchMode} is forced off when Jync adds {@code reWriteBatchedInserts=true}
     * (see {@link #configureOpenGaussBatchMode}); the two cannot both be on with this
     * driver. The type-inference mismatch that used to surface as "incorrect binary data
     * format in bind parameter N" is still handled where the value is bound
     * ({@code GaussDbDialect#bindsNumbersWithTargetType}).
     */
    private String disableGaussDbBlobMode(String url) {
        if (url == null) {
            return null;
        }
        if (!url.toLowerCase(java.util.Locale.ROOT).startsWith("jdbc:gaussdb:")) {
            return url;
        }
        // ';' separates parameters only on a semicolon-style URL (no '?'); inside a '?'
        // query it can be part of a value, so treat it as data there.
        java.util.regex.Pattern explicit = url.indexOf('?') >= 0
                ? BLOB_MODE_QUERY_PARAM : BLOB_MODE_PARAM;
        if (explicit.matcher(url).find()) {
            return url;
        }
        return appendGaussDbParam(url, "blobMode=off");
    }

    /**
     * Forces {@code stringtype=unspecified} on PostgreSQL and openGauss URLs unless the
     * operator set it.
     *
     * <p>pgjdbc and its openGauss fork bind a {@code String} as {@code varchar} by default,
     * and neither server converts varchar to uuid (or jsonb) implicitly: a uuid cursor
     * column answers {@code operator does not exist: uuid <= character varying}, and an
     * insert into a uuid column answers "column ... is of type uuid but expression is of
     * type character varying". Jync reads those server-only types as text, so sending the
     * value as unknown lets the server infer the column's own type at Parse. Verified on
     * openGauss 5.0.0 with the bundled 6.0.0-og driver for uuid insert/compare/upsert and
     * for ordinary text, varchar2, clob, numeric and date binds.
     *
     * <p>KingbaseES, GaussDB and HighGo are included because all three were verified
     * locally: KingbaseES V009R001 with the kingbase8 9.0.1 driver (JSON binds plus ordinary
     * varchar/text comparisons), GaussDB with the Huawei {@code gaussdbjdbc 506.0.0.b058-jdk7}
     * driver, and HighGo 6.0.1 with the {@code HgdbJdbc 6.2.4} driver (json/jsonb DDL and
     * text binds). Not applied to Vastbase yet: its driver was not verified, so its URL stays
     * untouched and its JSON columns keep the portable TEXT landing. An explicit
     * {@code stringtype} (extra parameter or custom URL) is respected everywhere.
     */
    private String forceUnspecifiedStrings(String url) {
        if (url == null) {
            return null;
        }
        String lower = url.toLowerCase(java.util.Locale.ROOT);
        if (!lower.startsWith("jdbc:postgresql:") && !lower.startsWith("jdbc:opengauss:")
                && !lower.startsWith("jdbc:kingbase8:") && !lower.startsWith("jdbc:gaussdb:")
                && !lower.startsWith("jdbc:highgo:")) {
            return url;
        }
        boolean queryUrl = url.indexOf('?') >= 0;
        // GaussDB also accepts a ';'-separated property list with no '?'. A '?' appended to
        // that form becomes part of the last value, not a new property.
        boolean semicolonUrl = !queryUrl && lower.startsWith("jdbc:gaussdb:")
                && url.indexOf(';') >= 0;
        java.util.regex.Pattern explicit =
                queryUrl ? STRINGTYPE_QUERY_PARAM : STRINGTYPE_PARAM;
        if (explicit.matcher(url).find()) {
            return url;
        }
        if (url.endsWith("?") || url.endsWith("&") || (semicolonUrl && url.endsWith(";"))) {
            return url + "stringtype=unspecified";
        }
        String separator;
        if (queryUrl) {
            separator = "&";
        } else if (semicolonUrl) {
            separator = ";";
        } else {
            separator = "?";
        }
        return url + separator + "stringtype=unspecified";
    }

    /** Matches a real {@code stringtype} parameter pair, not the same text inside a value. */
    private static final java.util.regex.Pattern STRINGTYPE_PARAM =
            java.util.regex.Pattern.compile("(?i)[?&;]\\s*stringtype=");

    /** Inside a {@code ?} query a ';' is data, so only '?'/'&' can introduce the pair. */
    private static final java.util.regex.Pattern STRINGTYPE_QUERY_PARAM =
            java.util.regex.Pattern.compile("(?i)[?&]\\s*stringtype=");

    /** Appends one GaussDB property, picking the separator from the URL's own style. */
    private static String appendGaussDbParam(String url, String pair) {
        // A trailing ';' only closes the parameter list on a semicolon-style URL; on a
        // '?'-style URL it is part of the last value, so the next pair must still start
        // with '&'.
        String sep;
        if (url.endsWith("?") || url.endsWith("&")) {
            sep = "";
        } else if (url.indexOf('?') >= 0) {
            sep = "&";
        } else if (url.endsWith(";")) {
            sep = "";
        } else if (url.indexOf(';') >= 0) {
            sep = ";";
        } else {
            sep = "?";
        }
        return url + sep + pair;
    }

    /** Matches a real {@code blobMode} parameter pair, not the same text inside a value. */
    private static final java.util.regex.Pattern BLOB_MODE_PARAM =
            java.util.regex.Pattern.compile("(?i)[?&;]\\s*blobMode=");
    /** Same, for a '?'-style URL where ';' inside the query is data, not a separator. */
    private static final java.util.regex.Pattern BLOB_MODE_QUERY_PARAM =
            java.util.regex.Pattern.compile("(?i)[?&]\\s*blobMode=");

    /** Matches an existing {@code tinyInt1isBit} pair and nothing else in the query. */
    private static final java.util.regex.Pattern TINY_INT_BIT_PARAM =
            java.util.regex.Pattern.compile("(?i)([?&;])tinyInt1isBit=[^&;]*");

    /**
     * Forces {@code tinyInt1isBit=false} on MySQL-protocol URLs.
     *
     * <p>Connector/J's default makes the driver report a {@code TINYINT(1)} column as JDBC
     * BOOLEAN: {@code getObject} answers {@code Boolean}, so a status holding 5 is copied as
     * 1 into the target and never matches the source again. Turning the option off at the
     * connection level keeps the value numeric before any Jync code sees it, which covers
     * baseline, CDC, ETL, preview and structure metadata at once.
     *
     * <p>Only {@code jdbc:mysql:} (its DNS-SRV form {@code jdbc:mysql+srv:} included) and
     * {@code jdbc:mariadb:} are touched — the drivers that define the option. Vendor
     * drivers that merely speak the protocol (OceanBase, GBase)
     * keep their URLs untouched; their values are already guarded on the read path. An
     * existing {@code tinyInt1isBit} (from a custom URL or extra params) is rewritten in
     * place so an old {@code true} cannot win — matching the source column is not optional —
     * while every other parameter keeps its exact text. The query string is never
     * re-tokenized: a semicolon inside a value (a {@code sql_mode} list, for instance) is
     * data, not a separator.
     */
    private String disableTinyIntBooleanCollapse(String url) {
        if (url == null) {
            return null;
        }
        String lower = url.toLowerCase(java.util.Locale.ROOT);
        if (!lower.startsWith("jdbc:mysql:") && !lower.startsWith("jdbc:mysql+srv:")
                && !lower.startsWith("jdbc:mariadb:")) {
            return url;
        }
        java.util.regex.Matcher existing = TINY_INT_BIT_PARAM.matcher(url);
        if (existing.find()) {
            return existing.replaceAll("$1tinyInt1isBit=false");
        }
        // Same separator rule as appendExtraParams: SQL Server-style URLs that use ';'
        // without a '?' keep using ';', everything else uses '?'/'&'.
        String sep;
        if (url.indexOf('?') >= 0) {
            sep = endsWithParamSeparator(url) ? "" : "&";
        } else if (url.indexOf(';') >= 0) {
            sep = url.endsWith(";") ? "" : ";";
        } else {
            sep = "?";
        }
        return url + sep + "tinyInt1isBit=false";
    }

    private static boolean endsWithParamSeparator(String url) {
        return url.endsWith("?") || url.endsWith("&") || url.endsWith(";");
    }

    /**
     * Connector/J sets the server-side {@code net_write_timeout} to 600 seconds for streaming
     * result sets by default. A wide-table full load can pause the source read while the
     * target commits a batch; once that pause crosses ten minutes MySQL closes the
     * connection mid-read, and on Connector/J the follow-up statement cancel can surface as
     * {@code NativeSession.getCancelTimer() ... this.session is null}. The copy already has
     * its own bound ({@code sync.copy-timeout-seconds}), so disable this second, much shorter
     * server-side timeout. Only {@code jdbc:mysql:} (Connector/J) understands the property;
     * MariaDB's driver and the PostgreSQL family must not receive it. An explicit operator
     * value in the URL or extraParams wins.
     */
    private String disableStreamingResultTimeout(String url) {
        if (url == null) {
            return null;
        }
        String lower = url.toLowerCase(java.util.Locale.ROOT);
        if (!(lower.startsWith("jdbc:mysql:") || lower.startsWith("jdbc:mysql+srv:"))
                || lower.contains("nettimeoutforstreamingresults=")) {
            return url;
        }
        return url + (endsWithParamSeparator(url) ? "" : (url.indexOf('?') >= 0 ? "&" : "?"))
                + "netTimeoutForStreamingResults=0";
    }

    /**
     * Adds a driver-specific socket read timeout when {@code sync.jdbc-socket-timeout-ms} is set,
     * so a half-dead connection fails in bounded time instead of hanging on the OS TCP timeout.
     * 0 (the default) leaves every URL untouched. An explicit setting already in the URL wins.
     */
    private String appendSocketTimeout(String url) {
        if (url == null || properties == null || properties.getJdbcSocketTimeoutMs() <= 0) {
            return url;
        }
        long ms = properties.getJdbcSocketTimeoutMs();
        String lower = url.toLowerCase(java.util.Locale.ROOT);
        if (lower.contains("sockettimeout=") || lower.contains("oracle.jdbc.readtimeout=")) {
            return url;   // respect an explicit operator setting
        }
        String param;
        if (lower.startsWith("jdbc:mysql:") || lower.startsWith("jdbc:mysql+srv:")
                || lower.startsWith("jdbc:mariadb:")) {
            param = "socketTimeout=" + ms;                  // Connector/J: milliseconds
        } else if (lower.startsWith("jdbc:postgresql:") || lower.startsWith("jdbc:kingbase8:")
                || lower.startsWith("jdbc:opengauss:") || lower.startsWith("jdbc:gaussdb:")
                || lower.startsWith("jdbc:highgo:") || lower.startsWith("jdbc:vastbase:")) {
            param = "socketTimeout=" + ((ms + 999) / 1000); // pgjdbc forks: seconds, rounded up
        } else if (lower.startsWith("jdbc:sqlserver:")) {
            param = "socketTimeout=" + ms;                  // mssql-jdbc: milliseconds
        } else if (lower.startsWith("jdbc:oracle:")) {
            param = "oracle.jdbc.ReadTimeout=" + ms;        // Oracle thin: milliseconds
        } else {
            return url;   // no universal socket-timeout property for other drivers
        }
        String sep = endsWithParamSeparator(url) ? ""
                : (url.indexOf('?') >= 0 ? "&" : (url.indexOf(';') >= 0 ? ";" : "?"));
        return url + sep + param;
    }

    /**
     * Properties actually applied to a pool: the per-product defaults above plus the
     * LOAD DATA local-infile switch for MySQL-family connections. The switch is a driver
     * property rather than a URL parameter because the URL guard deliberately rejects
     * local-infile keys everywhere (extraParams and hand-typed custom URLs); enabling it
     * here is a scoped product decision — only the drivers that spell it, and only while
     * the {@code sync.mysql-load-data-baseline} fast path is enabled.
     */
    Map<String, String> connectionProperties(DatabaseConfig config) {
        Map<String, String> merged = new java.util.LinkedHashMap<>(
                driverProperties(config, properties.getOracleStatementCacheSize()));
        if (properties.isMysqlLoadDataBaseline()) {
            String key = localInfilePropertyName(config);
            if (key != null) {
                merged.put(key, "true");
                if ("allowLoadLocalInfile".equals(key)) {
                    // Connector/J can be told which directory LOAD DATA may read from.
                    // Point it at the spill directory that holds Jync's own TSV files:
                    // even a compromised source server then cannot exfiltrate arbitrary
                    // local files through a LOCAL INFILE request.
                    merged.put("allowLoadLocalInfileInPath",
                            java.nio.file.Paths.get(properties.getLob().getSpillDir())
                                    .toAbsolutePath().normalize().toString());
                }
            }
        }
        return merged;
    }

    /**
     * The local-infile property name of a MySQL-family driver: Connector/J and its forks
     * (including OceanBase's Connector/J fork) spell it {@code allowLoadLocalInfile};
     * only the MariaDB driver uses {@code allowLocalInfile}. Null for every other driver.
     */
    static String localInfilePropertyName(DatabaseConfig config) {
        if (config == null) {
            return null;
        }
        String driver = StringUtils.hasText(config.getCustomDriver())
                ? config.getCustomDriver().trim()
                : config.getType() == null ? null : config.getType().getDriverClassName();
        if (driver == null) {
            return null;
        }
        if (driver.startsWith("org.mariadb.")) {
            return "allowLocalInfile";
        }
        if (driver.startsWith("com.mysql.") || driver.startsWith("com.oceanbase.")) {
            // OceanBase's driver is a Connector/J fork and reads allowLoadLocalInfile;
            // allowLocalInfile is only an error-message string there (verified in the
            // 2.4.14 driver sources). Unknown keys never advertise LOCAL_FILES.
            return "allowLoadLocalInfile";
        }
        return null;
    }

    /**
     * JDBC properties the URL cannot carry for a given product. MongoDB's Atlas SQL driver
     * takes the database as a property ({@code database=...}) and rejects a database path in
     * the URL, so the form's database field is translated here instead of being templated into
     * the connection string; every other preset needs nothing beyond URL, user and password.
     */
    static Map<String, String> driverProperties(DatabaseConfig config) {
        return driverProperties(config, 200);
    }

    /**
     * @param oracleStatementCacheSize entries in Oracle's implicit PreparedStatement cache
     *        (per physical connection); 0 disables it. Clamped to a sane upper bound so a
     *        mistyped configuration cannot ask the driver for an unbounded cache.
     */
    static Map<String, String> driverProperties(DatabaseConfig config,
                                                int oracleStatementCacheSize) {
        rejectNativeMongo(config);
        if (config != null && config.getType() == DatabaseType.ORACLE) {
            // CDC apply 与轮询每轮重备同构语句；Oracle 驱动默认不缓存 PreparedStatement，
            // 隐式缓存省下每次的软解析。纯客户端行为，但内存随条数增长，故可配置。
            // defaultRowPrefetch=500：目录/字典、删除比对与审计这类短查询此前每次只取
            // 10 行，宽表/多列键要多跑几十个往返；显式 setFetchSize 的流式读不受影响。
            int cacheSize = Math.max(0, Math.min(10_000, oracleStatementCacheSize));
            return Map.of(
                    "oracle.jdbc.implicitStatementCacheSize", String.valueOf(cacheSize),
                    // OracleConnection.CONNECTION_PROPERTY_DEFAULT_ROW_PREFETCH — the
                    // unprefixed name is what the driver looks up in the connection props.
                    "defaultRowPrefetch", "500");
        }
        if (config != null && config.getType() == DatabaseType.DB2) {
            // JCC keeps no statement cache by default; CDC apply and polling re-prepare
            // the same statements every cycle. A small client-side cache removes the
            // server-side prepare round trip without holding server resources.
            return Map.of("maxStatements", "100");
        }
        if (config == null || config.getType() != DatabaseType.MONGODB
                || !StringUtils.hasText(config.getDatabaseName())) {
            return Map.of();
        }
        return Map.of("database", config.getDatabaseName().trim());
    }

    /**
     * JDBC property keys that can turn a connection string into code execution or file
     * exfiltration. MySQL-family: {@code autoDeserialize} + {@code queryInterceptors}
     * instantiate attacker-named classes (gadget chains / property injection);
     * {@code allowLoadLocalInfile*} reads server-side files; {@code allowMultiQueries}
     * enables stacked statements; {@code socketFactory}/{@code sslSocketFactory}/
     * {@code loadBalanceStrategy} likewise name instantiable classes.
     */
    private static final Set<String> BLOCKED_PARAM_KEYS = Set.of(
            "AUTODESERIALIZE", "ALLOWLOADLOCALINFILE", "ALLOWURLINLOCALINFILE",
            "ALLOWLOADLOCALINFILEINPATH", "QUERYINTERCEPTORS", "STATEMENTINTERCEPTORS",
            "EXCEPTIONINTERCEPTORS", "ALLOWMULTIQUERIES", "CONNECTIONATTRIBUTES",
            "AUTHENTICATIONPLUGINS", "SOCKETFACTORY", "SSLSOCKETFACTORY",
            "LOADBALANCESTRATEGY", "HA.LOADBALANCESTRATEGY", "PROPERTIESTRANSFORM",
            "JAVA_OBJECT_SERIALIZER", "DEFAULT_TABLE_ENGINE",
            // pgjdbc class-instantiation keys (the CVE-2022-21724 family) and Connector/J's
            // lifecycle interceptors: same "name a class from the URL" shape as the above.
            "SSLFACTORY", "SSLHOSTNAMEVERIFIER", "SSLPASSWORDCALLBACK",
            "CONNECTIONLIFECYCLEINTERCEPTORS",
            // openGauss's LogFactory instantiates a class named by the "logger" property
            // (CVE-2026-111440 class of issue), and Kingbase/HighGo forks take a class name
            // through socketFactoryArg — same "name a class from the URL" shape.
            "LOGGER", "SOCKETFACTORYARG",
            // SQL Server's own class-instantiation pair (Util.newInstance for the socket
            // and trust managers), and Kingbase/pg-forks' file-backed logger.
            "SOCKETFACTORYCLASS", "SOCKETFACTORYCONSTRUCTORARG",
            "TRUSTMANAGERCLASS", "TRUSTMANAGERCONSTRUCTORARG",
            "LOGGERFILE", "LOGGERLEVEL",
            // MariaDB/OceanBase run this string as SQL on every new connection, and their
            // local-infile switch is the server-driven file read (the MySQL key is above).
            "INITSQL", "ALLOWLOCALINFILE",
            // Credentials belong in the encrypted username/password columns; a plaintext
            // user/password in extraParams or a custom URL would defeat the at-rest crypto.
            "USER", "PASSWORD", "PASSWD", "PWD", "SECRET", "TOKEN", "APIKEY", "API_KEY",
            "ACCESSTOKEN", "ACCESS_TOKEN");

    private String appendExtraParams(String url, DatabaseConfig config) {
        String extra = config.getExtraParams();
        if (!StringUtils.hasText(extra)) {
            return url;
        }
        // Tokenize on BOTH separator styles, so a user who pasted '&' params into a ';'
        // URL still gets per-key validation instead of one opaque rejected blob.
        String[] tokens = extra.trim().split("[&;]");

        // SQL Server and DB2-style URLs use ';' separators; the rest use '?'/'&'.
        boolean semicolonUrl = url.contains(";") && !url.contains("?");
        String firstSep = url.contains("?") ? "&" : (semicolonUrl ? ";" : "?");
        String restSep = "?".equals(firstSep) ? "&" : firstSep;

        List<String> accepted = new ArrayList<>();
        for (String token : tokens) {
            int eq = token.indexOf('=');
            String key = (eq >= 0 ? token.substring(0, eq) : token).trim();
            String value = eq >= 0 ? token.substring(eq + 1).trim() : "";
            String safe = sanitizeExtraParam(config.getName(), key, value);
            if (safe != null) {
                accepted.add(safe);
            }
        }
        if (accepted.isEmpty()) {
            return url;
        }
        StringBuilder sb = new StringBuilder(url);
        for (int i = 0; i < accepted.size(); i++) {
            sb.append(i == 0 ? firstSep : restSep).append(accepted.get(i));
        }
        return sb.toString();
    }

    /**
     * Strict form of {@link #sanitizeExtraParam}: returns the rendered pair or throws. Used
     * by the assistant's connection-parameter card so a refused key is explained instead of
     * silently disappearing at the next connection open. Blocked keys are refused even if the
     * driver would ignore them, and values carrying separator or control characters are
     * refused because they would smuggle additional properties past the per-key validation.
     */
    public static String validatedExtraParam(String key, String value) {
        String k = key == null ? "" : key.trim();
        String v = value == null ? "" : value.trim();
        if (!StringUtils.hasText(k)
                || BLOCKED_PARAM_KEYS.contains(k.toUpperCase(java.util.Locale.ROOT))
                // H2's INIT/RUNSCRIPT are blocked in the assembled-URL check; keep them out
                // of the stored parameter string as well.
                || "INIT".equalsIgnoreCase(k) || "RUNSCRIPT".equalsIgnoreCase(k)) {
            throw new IllegalArgumentException("error.connection.url.unsafe");
        }
        for (int i = 0; i < k.length(); i++) {
            char c = k.charAt(i);
            // '=', '&' and ';' would let one "key" split into an extra pair when the stored
            // string is parsed again: the card would show one parameter and the URL would
            // receive two. A key is a driver property name, never a separator.
            if (Character.isWhitespace(c) || c <= 0x1f || c == 0x7f
                    || c == '=' || c == '&' || c == ';') {
                throw new IllegalArgumentException("error.connection.url.unsafe");
            }
        }
        for (int i = 0; i < v.length(); i++) {
            char c = v.charAt(i);
            if (c == '&' || c == ';' || c <= 0x1f || c == 0x7f) {
                throw new IllegalArgumentException("error.connection.url.unsafe");
            }
        }
        return v.isEmpty() ? k : k + "=" + v;
    }

    /**
     * Runtime path for one {@code key=value} pair: an unsafe pair is logged and dropped
     * rather than failing every connection open for a stored value that predates validation.
     */
    private String sanitizeExtraParam(String connectionName, String key, String value) {
        try {
            return validatedExtraParam(key, value);
        } catch (IllegalArgumentException e) {
            log.warn("Refused unsafe JDBC property '{}' on connection '{}'", key, connectionName);
            return null;
        }
    }

    /** Dangerous keys checked against the whole assembled URL, including H2 INIT/RUNSCRIPT. */
    private static final Set<String> BLOCKED_URL_KEYS;
    private static final java.util.regex.Pattern DANGEROUS_URL_PARAM;
    static {
        Set<String> keys = new java.util.HashSet<>(BLOCKED_PARAM_KEYS);
        keys.add("INIT");
        keys.add("RUNSCRIPT");
        BLOCKED_URL_KEYS = Set.copyOf(keys);
        String alternation = BLOCKED_URL_KEYS.stream()
                .map(java.util.regex.Pattern::quote)
                .reduce((a, b) -> a + "|" + b).orElse("");
        DANGEROUS_URL_PARAM = java.util.regex.Pattern.compile("(?i)[?&;]\\s*(" + alternation + ")\\s*=");
    }

    /** Refuses a host/database carrying URL-property separators or control characters. */
    private void rejectIdentifierSmuggling(String value, String connectionName) {
        if (value == null) {
            return;
        }
        for (int i = 0; i < value.length(); i++) {
            char c = value.charAt(i);
            if (c == ';' || c == '?' || c == '&' || c == '#' || c <= 0x1f || c == 0x7f) {
                log.warn("Refused JDBC host/database with separator or control characters on '{}'",
                        connectionName);
                throw new IllegalArgumentException("error.connection.url.unsafe");
            }
        }
    }

    /** Refuses dangerous driver properties anywhere in the assembled URL (custom or preset). */
    /**
     * Save-time gate for a typed custom URL: the same rule {@link #buildJdbcUrl} enforces at
     * open time, applied while the operator is still on the form (instead of the connection
     * failing later with a less obvious context).
     */
    public static void validateCustomUrl(String url, String connectionName) {
        rejectDangerousUrlProperties(url, connectionName);
    }

    private static void rejectDangerousUrlProperties(String url, String connectionName) {
        if (url == null) {
            return;
        }
        // MySQL-family drivers URL-decode query keys, so an encoded key (%61utoDeserialize)
        // would slip past a raw scan; check the percent-decoded form too.
        java.util.regex.Matcher m = DANGEROUS_URL_PARAM.matcher(url);
        if (!m.find()) {
            m = DANGEROUS_URL_PARAM.matcher(percentDecode(url));
            if (!m.find()) {
                return;
            }
        }
        log.warn("Refused unsafe JDBC URL property '{}' on connection '{}'",
                m.group(1), connectionName);
        throw new IllegalArgumentException("error.connection.url.unsafe");
    }

    /** Decodes %XX escapes once (matching the driver) so encoded property keys cannot hide. */
    private static String percentDecode(String s) {
        StringBuilder out = new StringBuilder(s.length());
        for (int i = 0; i < s.length(); i++) {
            char c = s.charAt(i);
            if (c == '%' && i + 2 < s.length()) {
                int hi = Character.digit(s.charAt(i + 1), 16);
                int lo = Character.digit(s.charAt(i + 2), 16);
                if (hi >= 0 && lo >= 0) {
                    out.append((char) ((hi << 4) + lo));
                    i += 2;
                    continue;
                }
            }
            out.append(c);
        }
        return out.toString();
    }

    /** Refuses a sync connection that points back at this instance's own metadata store. */
    private void rejectSelfMetadataStore(String url, String connectionName) {
        String target = h2FilePath(url);
        String self = h2FilePath(metadataUrl);
        if (target != null && self != null && target.equals(self)) {
            log.warn("Refused a sync connection pointing at this instance's own metadata store "
                    + "on '{}'", connectionName);
            throw new IllegalArgumentException("error.connection.url.selfMetadata");
        }
    }

    /** Normalized local file path of an H2 store URL, or null when it cannot be this instance's. */
    private static String h2FilePath(String url) {
        if (url == null) {
            return null;
        }
        String lower = url.toLowerCase(java.util.Locale.ROOT);
        if (!lower.startsWith("jdbc:h2:") || lower.startsWith("jdbc:h2:mem:")) {
            return null;   // not H2, or an in-memory store distinct from the metadata file
        }
        String sub = url.substring("jdbc:h2:".length());
        if (sub.startsWith("tcp:") || sub.startsWith("ssl:")) {
            // The product's H2 preset is tcp://host:port/path; with the metadata store's
            // AUTO_SERVER=TRUE a loopback TCP URL reaches the very same file. Resolve the path
            // only when the server is this host, so a remote H2 box is not mistaken for it.
            sub = sub.substring(4);
            if (!sub.startsWith("//")) {
                return null;
            }
            sub = sub.substring(2);
            int slash = sub.indexOf('/');
            if (slash < 0) {
                return null;
            }
            String hostPort = sub.substring(0, slash);
            int colon = hostPort.indexOf(':');
            String host = colon >= 0 ? hostPort.substring(0, colon) : hostPort;
            if (!isLoopbackHost(host)) {
                return null;
            }
            sub = sub.substring(slash + 1);
        } else if (sub.startsWith("file:")) {
            sub = sub.substring("file:".length());
        }
        int semi = sub.indexOf(';');
        if (semi >= 0) {
            sub = sub.substring(0, semi);
        }
        if (sub.isBlank()) {
            return null;
        }
        if (sub.startsWith("~")) {
            sub = System.getProperty("user.home") + sub.substring(1);
        }
        try {
            return java.nio.file.Path.of(sub).toAbsolutePath().normalize().toString();
        } catch (RuntimeException e) {
            return null;
        }
    }

    private static boolean isLoopbackHost(String host) {
        return "localhost".equalsIgnoreCase(host)
                || "127.0.0.1".equals(host)
                || "::1".equals(host)
                || "0:0:0:0:0:0:0:1".equals(host);
    }

    /**
     * A fingerprint of everything that affects how a connection is opened. Any change
     * invalidates the cached pool.
     */
    private String fingerprint(DatabaseConfig c) {
        return String.join("\u0001",
                String.valueOf(c.getType()),
                String.valueOf(c.getHost()),
                String.valueOf(c.getPort()),
                String.valueOf(c.getDatabaseName()),
                String.valueOf(c.getSchemaName()),
                String.valueOf(c.getUsername()),
                String.valueOf(c.getPassword()),
                String.valueOf(c.getCustomUrl()),
                String.valueOf(c.getCustomDriver()),
                String.valueOf(c.getCustomJarPath()),
                String.valueOf(c.getExtraParams()),
                String.valueOf(c.getPoolSize()));
    }

    /** Drops the cached pool for a configuration, e.g. after it is deleted. */
    public void evict(Long configId) {
        CachedDataSource removed = cache.remove(configId);
        if (removed != null) {
            closeQuietly(removed.dataSource);
            log.info("Evicted connection pool for config id {}", configId);
        }
    }

    public void evictAll() {
        cache.keySet().forEach(this::evict);
    }

    private void closeQuietly(DataSource ds) {
        if (ds instanceof HikariDataSource) {
            try {
                ((HikariDataSource) ds).close();
            } catch (Exception e) {
                log.debug("Error closing pool: {}", e.getMessage());
            }
        }
    }

    @PreDestroy
    public void shutdown() {
        log.info("Closing {} target database connection pools", cache.size());
        evictAll();
    }

    /**
     * The native MongoDB preset is served by the Mongo client, not by a JDBC driver. Every
     * JDBC-shaped entry point refuses it here, so a stray caller gets a translated message
     * instead of an NPE on the null driver class or a URL template that is not JDBC.
     */
    private static void rejectNativeMongo(DatabaseConfig config) {
        if (config != null && config.effectiveType() == DatabaseType.MONGODB_NATIVE) {
            throw new IllegalArgumentException("error.mongodb.native.jdbcUnsupported");
        }
    }

    private static final class CachedDataSource {
        final String fingerprint;
        final HikariDataSource dataSource;

        CachedDataSource(String fingerprint, HikariDataSource dataSource) {
            this.fingerprint = fingerprint;
            this.dataSource = dataSource;
        }
    }
}
