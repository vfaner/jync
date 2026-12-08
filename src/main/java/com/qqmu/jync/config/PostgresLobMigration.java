package com.qqmu.jync.config;

import java.net.InetAddress;
import java.net.UnknownHostException;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.util.ArrayList;
import java.util.List;
import java.util.Properties;
import java.util.Set;

import org.springframework.boot.EnvironmentPostProcessor;
import org.springframework.boot.SpringApplication;
import org.springframework.core.env.ConfigurableEnvironment;

/**
 * Converts the PostgreSQL metadata store's legacy {@code oid} text columns to {@code text}.
 *
 * <p>Every release before 2.6 stored {@code @Lob String} fields as PostgreSQL large objects:
 * Hibernate's PostgreSQL dialect maps CLOB to {@code oid}, and pgjdbc refuses to read such a
 * value unless the connection is inside a transaction ("large objects cannot be used in
 * auto-commit mode"). Jync's pooled connections are auto-commit by default, so any page that
 * loaded a connection, project, ETL task, change log row or other LOB-bearing entity outside a
 * transaction failed with HTTP 500 on a PostgreSQL metadata store. 2.6 maps those fields as
 * {@link com.qqmu.jync.model.type.LongTextJdbcType}, which PostgreSQL renders as {@code text};
 * this runner converts existing stores before Hibernate's {@code ddl-auto=update} sees them.
 *
 * <p>The ordering is load-bearing. Hibernate's own schema update would issue
 * {@code alter table ... alter column ... type text} without a {@code USING} clause, and
 * PostgreSQL's assignment cast from {@code oid} to {@code text} keeps the numeric object id,
 * silently replacing every value with its OID. This runner therefore has to run before the
 * EntityManagerFactory is created, which is why it is an {@link EnvironmentPostProcessor} rather
 * than an ApplicationRunner. The {@code USING convert_from(lo_get(...), ...)} expression reads
 * the large-object bytes and decodes them with the connection's client encoding (the encoding
 * pgjdbc used to write them), so the text survives. It
 * also unlinks the old large objects afterwards to avoid leaking storage.
 *
 * <p>This is not a rolling-upgrade operation: an older node still maps the columns as CLOB and
 * cannot read {@code text}. The runner takes a PostgreSQL advisory lock and refuses to convert
 * while another recent ACTIVE/DRAINING cluster row belongs to a different node. That registry
 * only exists from 2.6 on, so a still-running 2.5 node is invisible to the guard: the operator
 * must stop every instance before upgrading a PostgreSQL metadata store. A migration failure
 * aborts startup with the exact {@code ALTER TABLE} statement, because continuing would let
 * Hibernate corrupt the values.
 */
public class PostgresLobMigration implements EnvironmentPostProcessor {

    /**
     * Entities that carried a {@code @Lob String} in 2.5 and earlier. The list is pinned rather
     * than derived from the metamodel because this runs before Hibernate exists; a test scans
     * the entities and fails if a LOB-bearing table is missing.
     */
    static final Set<String> LOB_TABLES = Set.of(
            "ai_provider",
            "alert_config",
            "cdc_position",
            "change_log",
            "chunk_checkpoint",
            "constraint_state",
            "database_config",
            "etl_batch",
            "etl_task",
            "etl_workflow_node",
            "fanout_progress",
            "metadata_snapshot",
            "migration_connection",
            "migration_run",
            "migration_run_index",
            "migration_task",
            "oa_auth_config",
            "project",
            "redis_target",
            "kafka_target",
            "sync_progress",
            "sync_task");

    /** Arbitrary stable key; every node must use the same one so migrations serialize. */
    static final long ADVISORY_LOCK = 0x4A594E434C4F42L; // "JYNCLOB"

    private static final String COLUMNS_SQL =
            "select table_name, column_name from information_schema.columns "
            + "where table_schema = any (current_schemas(false)) "
            + "and data_type = 'oid' and table_name in (%s) "
            + "order by table_name, ordinal_position";

    @Override
    public void postProcessEnvironment(ConfigurableEnvironment environment,
                                       SpringApplication application) {
        String url = datasourceUrl(environment);
        if (url != null) {
            url = environment.resolvePlaceholders(url);
        }
        if (url == null || !url.startsWith("jdbc:postgresql:")) {
            return;
        }
        try {
            Class.forName("org.postgresql.Driver");
        } catch (ClassNotFoundException e) {
            throw new IllegalStateException(
                    "PostgreSQL metadata database configured but the PostgreSQL JDBC driver is "
                    + "not on the classpath", e);
        }
        Properties properties = new Properties();
        String username = firstNonBlank(environment.getProperty("spring.datasource.hikari.username"),
                environment.getProperty("spring.datasource.username"));
        String password = firstNonBlank(environment.getProperty("spring.datasource.hikari.password"),
                environment.getProperty("spring.datasource.password"));
        if (username != null) {
            username = environment.resolvePlaceholders(username);
        }
        if (password != null) {
            password = environment.resolvePlaceholders(password);
        }
        if (username != null) {
            properties.setProperty("user", username);
        }
        if (password != null) {
            properties.setProperty("password", password);
        }
        try (Connection connection = DriverManager.getConnection(url, properties)) {
            migrate(connection, environment);
        } catch (SQLException e) {
            String detail = e.getMessage() == null ? e.toString() : e.getMessage();
            throw new IllegalStateException(
                    "Could not inspect or convert the PostgreSQL metadata LOB columns. Stop all "
                    + "Jync instances, back up the metadata database, and retry; do not let "
                    + "Hibernate start against the old oid columns. " + detail, e);
        }
    }

    /** Hikari's explicit jdbc-url wins over the shared spring.datasource.url. */
    static String datasourceUrl(ConfigurableEnvironment environment) {
        return firstNonBlank(environment.getProperty("spring.datasource.hikari.jdbc-url"),
                environment.getProperty("spring.datasource.url"));
    }

    static void migrate(Connection connection, ConfigurableEnvironment environment)
            throws SQLException {
        execute(connection, "select pg_advisory_lock(" + ADVISORY_LOCK + ")");
        try {
            List<Column> columns = oidColumns(connection);
            if (columns.isEmpty()) {
                return;
            }
            refuseIfAnotherNodeIsLive(connection, environment);
            System.out.println("[Jync] PostgreSQL metadata: converting " + columns.size()
                    + " large-object text column(s) to text; this may take a while. Stop every "
                    + "other Jync instance first: this is not a rolling upgrade.");
            // Collect every old OID across ALL columns before unlinking. Unlinking per
            // column is unsafe when two LOB columns reference the same large object (for
            // example a value copied with INSERT ... SELECT): the first column's unlink
            // would make the later column's lo_get fail or turn its value into NULL.
            execute(connection, "drop table if exists pg_temp.jync_oid_cleanup");
            execute(connection, "create temp table jync_oid_cleanup (oid oid)");
            try {
                for (Column column : columns) {
                    convert(connection, column);
                }
                try {
                    execute(connection, "select lo_unlink(oid) from"
                            + " (select distinct oid from pg_temp.jync_oid_cleanup) s");
                } catch (SQLException e) {
                    // The values are already text; a failed unlink only leaves the old
                    // large objects on disk and must not fail the upgrade.
                    System.err.println("[Jync] Converted the metadata LOB columns but could not"
                            + " unlink the old large objects: " + e.getMessage());
                }
            } finally {
                try {
                    execute(connection, "drop table if exists pg_temp.jync_oid_cleanup");
                } catch (SQLException e) {
                    System.err.println("[Jync] Could not drop the LOB cleanup table: "
                            + e.getMessage());
                }
            }
            System.out.println("[Jync] PostgreSQL metadata: large-object conversion finished");
        } finally {
            try {
                execute(connection, "select pg_advisory_unlock(" + ADVISORY_LOCK + ")");
            } catch (SQLException e) {
                System.err.println("[Jync] Could not release the metadata LOB migration lock: "
                        + e.getMessage());
            }
        }
    }

    private static List<Column> oidColumns(Connection connection) throws SQLException {
        String placeholders = String.join(", ", java.util.Collections.nCopies(
                LOB_TABLES.size(), "?"));
        List<Column> columns = new ArrayList<>();
        try (PreparedStatement statement =
                     connection.prepareStatement(COLUMNS_SQL.formatted(placeholders))) {
            int index = 1;
            for (String table : LOB_TABLES) {
                statement.setString(index++, table);
            }
            try (ResultSet result = statement.executeQuery()) {
                while (result.next()) {
                    columns.add(new Column(result.getString(1), result.getString(2)));
                }
            }
        }
        return columns;
    }

    private static void convert(Connection connection, Column column) throws SQLException {
        String table = quote(column.table());
        String name = quote(column.column());
        // pgjdbc writes large-object bytes with the CONNECTION's encoding
        // (client_encoding, UTF8 by default), not the server encoding. Decoding with
        // server_encoding corrupts every non-ASCII value on a non-UTF8 server.
        String alter = "alter table " + table + " alter column " + name + " type text using "
                + "convert_from(lo_get(" + name + "), current_setting('client_encoding'))";
        try {
            execute(connection, "insert into pg_temp.jync_oid_cleanup (oid)"
                    + " select distinct " + name + " from " + table
                    + " where " + name + " is not null");
            execute(connection, alter);
            System.out.println("[Jync] Converted " + column.table() + "." + column.column()
                    + " from oid to text");
        } catch (SQLException e) {
            throw new SQLException("PostgreSQL metadata LOB migration failed on "
                    + column.table() + "." + column.column()
                    + ". Stop all Jync instances, back up the metadata database, and run by "
                    + "hand: " + alter, e);
        }
    }

    /**
     * A rolling upgrade cannot mix 2.5 nodes (CLOB/oid) with a converted store. The registry is
     * best effort: when it is disabled there are no rows to inspect, and the upgrade guide still
     * requires a full stop. A row written by an older release carries a per-process suffix
     * ({@code host:port:instance}); the prefix check keeps this node's own row from blocking.
     */
    private static void refuseIfAnotherNodeIsLive(Connection connection,
                                                  ConfigurableEnvironment environment)
            throws SQLException {
        if (!clusterTableExists(connection)) {
            return;
        }
        String host;
        try {
            host = InetAddress.getLocalHost().getHostName();
        } catch (UnknownHostException e) {
            return;
        }
        // Use the same host cap as NodeIdentity, or a long FQDN would not recognize this
        // process's own registry row and would falsely block startup.
        if (host.length() > com.qqmu.jync.service.cluster.NodeIdentity.MAX_HOST_LENGTH) {
            host = host.substring(0, com.qqmu.jync.service.cluster.NodeIdentity.MAX_HOST_LENGTH);
        }
        String port = environment.resolvePlaceholders(
                environment.getProperty("server.port", "8080"));
        if ("0".equals(port) || port.isBlank()) {
            return;
        }
        String self = host + ":" + port;
        long heartbeat = parseLong(environment.getProperty("sync.cluster.heartbeat-ms"), 10_000L);
        long window = Math.max(60_000L, heartbeat * 3);
        try (PreparedStatement statement = connection.prepareStatement(
                "select node_id, state from jync_cluster_node where heartbeat_at is not null "
                        + "and heartbeat_at > now() - (? * interval '1 millisecond')")) {
            statement.setLong(1, window);
            try (ResultSet result = statement.executeQuery()) {
                while (result.next()) {
                    String node = result.getString(1);
                    if (node == null || node.equals(self) || node.startsWith(self + ":")) {
                        continue;
                    }
                    // A cleanly stopped node keeps a recent heartbeat row; it is not live.
                    if ("STOPPED".equalsIgnoreCase(result.getString(2))) {
                        continue;
                    }
                    throw new IllegalStateException("Another Jync node (" + node + ") is still "
                            + "alive. Stop every instance before upgrading a PostgreSQL metadata "
                            + "store; the oid-to-text conversion is not a rolling upgrade.");
                }
            }
        }
    }

    private static boolean clusterTableExists(Connection connection) {
        try (Statement statement = connection.createStatement();
             ResultSet result = statement.executeQuery(
                     "select to_regclass('jync_cluster_node')")) {
            return result.next() && result.getString(1) != null;
        } catch (SQLException e) {
            return false;
        }
    }

    private static void execute(Connection connection, String sql) throws SQLException {
        try (Statement statement = connection.createStatement()) {
            statement.execute(sql);
        }
    }

    static String quote(String identifier) {
        return '"' + identifier.replace("\"", "\"\"") + '"';
    }

    private static long parseLong(String value, long fallback) {
        try {
            return value == null ? fallback : Long.parseLong(value.trim());
        } catch (NumberFormatException e) {
            return fallback;
        }
    }

    private static String firstNonBlank(String first, String second) {
        if (first != null && !first.isBlank()) {
            return first;
        }
        return second != null && !second.isBlank() ? second : null;
    }

    record Column(String table, String column) {
    }
}
