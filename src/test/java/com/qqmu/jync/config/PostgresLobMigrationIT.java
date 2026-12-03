package com.qqmu.jync.config;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.ResultSet;
import java.sql.Statement;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.mock.env.MockEnvironment;
import org.testcontainers.containers.PostgreSQLContainer;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.utility.DockerImageName;

/**
 * Real PostgreSQL conversion: an oid column is not just a different type name, its value lives
 * in a large object. A plain {@code ALTER ... TYPE text} would turn the text into the numeric
 * OID, so this test asserts both the type and the content (including non-ASCII text), and that
 * unrelated oid columns in the same database are not touched.
 *
 * <p>Run explicitly: {@code mvn test -Dtest=PostgresLobMigrationIT}. Without Docker the class
 * is skipped.
 */
@Testcontainers(disabledWithoutDocker = true)
class PostgresLobMigrationIT {

    @Container
    private static final PostgreSQLContainer<?> POSTGRES =
            new PostgreSQLContainer<>(DockerImageName.parse("postgres:16"))
                    .withDatabaseName("jync_meta")
                    .withUsername("jync")
                    .withPassword("jync");

    private Connection connection;
    private MockEnvironment environment;

    @BeforeEach
    void setUp() throws Exception {
        connection = DriverManager.getConnection(POSTGRES.getJdbcUrl(),
                POSTGRES.getUsername(), POSTGRES.getPassword());
        try (Statement statement = connection.createStatement()) {
            statement.execute("drop table if exists database_config");
            statement.execute("drop table if exists project");
            statement.execute("drop table if exists unrelated");
            statement.execute("drop table if exists jync_cluster_node");
            // Dropping a table does not remove its large objects; a failed/refused test leaves
            // one behind and the next test's count would see it.
            java.util.List<Long> oids = new java.util.ArrayList<>();
            try (ResultSet result = statement.executeQuery(
                    "select oid from pg_largeobject_metadata")) {
                while (result.next()) {
                    oids.add(result.getLong(1));
                }
            }
            for (Long oid : oids) {
                statement.execute("select lo_unlink(" + oid + ")");
            }
        }
        environment = new MockEnvironment();
        environment.setProperty("server.port", "8080");
        environment.setProperty("sync.cluster.heartbeat-ms", "10000");
    }

    private void oidTable(String table, String column, String value) throws Exception {
        try (Statement statement = connection.createStatement()) {
            statement.execute("create table " + table + " (id bigint primary key, "
                    + column + " oid)");
            statement.execute("insert into " + table + " values (1, lo_from_bytea(0, "
                    + "convert_to('" + value + "', 'UTF8')))");
        }
    }

    @Test
    void convertsThePinnedColumnsAndKeepsTheirText() throws Exception {
        oidTable("database_config", "password_enc", "p@ss 世界");
        oidTable("project", "sync_config", "{\"table\":\"订单\"}");
        // Not a Jync table: the migration must leave it alone even though it is oid.
        oidTable("unrelated", "c", "keep me");

        PostgresLobMigration.migrate(connection, environment);

        assertThat(dataType("database_config", "password_enc")).isEqualTo("text");
        assertThat(value("database_config", "password_enc")).isEqualTo("p@ss 世界");
        assertThat(dataType("project", "sync_config")).isEqualTo("text");
        assertThat(value("project", "sync_config")).isEqualTo("{\"table\":\"订单\"}");
        assertThat(dataType("unrelated", "c")).isEqualTo("oid");
        // The two converted large objects were unlinked; the unrelated one remains.
        assertThat(largeObjectCount()).isEqualTo(1);
    }

    @Test
    void aLargeObjectSharedByTwoColumnsIsConvertedBeforeAnyUnlink() throws Exception {
        try (Statement statement = connection.createStatement()) {
            statement.execute("create table database_config (id bigint primary key,"
                    + " password_enc oid)");
            statement.execute("create table project (id bigint primary key, sync_config oid)");
            statement.execute("insert into database_config values (1, lo_from_bytea(0,"
                    + " convert_to('shared-value', 'UTF8')))");
            // A copied oid: both columns point at the same large object. Per-column unlink
            // would make the second conversion read a vanished large object.
            statement.execute("insert into project select id, password_enc from database_config");
        }

        PostgresLobMigration.migrate(connection, environment);

        assertThat(dataType("database_config", "password_enc")).isEqualTo("text");
        assertThat(value("database_config", "password_enc")).isEqualTo("shared-value");
        assertThat(dataType("project", "sync_config")).isEqualTo("text");
        assertThat(value("project", "sync_config")).isEqualTo("shared-value");
        assertThat(largeObjectCount()).isZero();
    }

    @Test
    void refusesToConvertWhileAnotherNodeIsStillAlive() throws Exception {
        oidTable("database_config", "password_enc", "secret");
        try (Statement statement = connection.createStatement()) {
            statement.execute("create table jync_cluster_node (node_id varchar(160) primary key, "
                    + "state varchar(16), heartbeat_at timestamp with time zone)");
            statement.execute("insert into jync_cluster_node values ("
                    + "'another-host:8080', 'ACTIVE', now())");
        }

        assertThatThrownBy(() -> PostgresLobMigration.migrate(connection, environment))
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("Another Jync node")
                .hasMessageContaining("Stop every instance");
        assertThat(dataType("database_config", "password_enc")).isEqualTo("oid");
    }

    @Test
    void thisNodesOwnOldRegistryRowDoesNotBlockTheConversion() throws Exception {
        oidTable("database_config", "password_enc", "secret");
        String host = java.net.InetAddress.getLocalHost().getHostName();
        try (Statement statement = connection.createStatement()) {
            statement.execute("create table jync_cluster_node (node_id varchar(160) primary key, "
                    + "state varchar(16), heartbeat_at timestamp with time zone)");
            statement.execute("insert into jync_cluster_node values ('"
                    + host + ":8080:abcdef123456', 'ACTIVE', now())");
        }

        PostgresLobMigration.migrate(connection, environment);

        assertThat(dataType("database_config", "password_enc")).isEqualTo("text");
        assertThat(value("database_config", "password_enc")).isEqualTo("secret");
    }

    private String dataType(String table, String column) throws Exception {
        try (Statement statement = connection.createStatement();
             ResultSet result = statement.executeQuery(
                     "select data_type from information_schema.columns where table_name = '"
                             + table + "' and column_name = '" + column + "'")) {
            return result.next() ? result.getString(1) : null;
        }
    }

    private String value(String table, String column) throws Exception {
        try (Statement statement = connection.createStatement();
             ResultSet result = statement.executeQuery(
                     "select " + column + " from " + table + " where id = 1")) {
            return result.next() ? result.getString(1) : null;
        }
    }

    private int largeObjectCount() throws Exception {
        try (Statement statement = connection.createStatement();
             ResultSet result = statement.executeQuery(
                     "select count(*) from pg_largeobject_metadata")) {
            return result.next() ? result.getInt(1) : -1;
        }
    }
}
