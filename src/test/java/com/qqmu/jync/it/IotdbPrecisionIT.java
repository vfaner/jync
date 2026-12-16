package com.qqmu.jync.it;

import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.SQLException;
import java.sql.Statement;
import java.time.Duration;
import java.util.List;

import org.junit.jupiter.api.Test;
import org.testcontainers.containers.GenericContainer;
import org.testcontainers.containers.wait.strategy.Wait;
import org.testcontainers.containers.wait.strategy.WaitAllStrategy;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.utility.DockerImageName;

import com.qqmu.jync.model.DatabaseType;
import com.qqmu.jync.service.metadata.IotdbMetadataReader;

/**
 * A server with microsecond timestamp precision would let the milliseconds-only JDBC binding
 * collapse distinct TIMESTAMP key values; the metadata read must reject it before any table is
 * read. The container is started with {@code timestamp_precision=us} for this test only.
 */
@Testcontainers(disabledWithoutDocker = true)
class IotdbPrecisionIT {

    private static final int RPC_PORT = 6667;
    private static final String CONTAINER_MEMORY = "768M";

    private static String containerStartupCommand() {
        return "set -e; "
                + "set_property() { key=\"$1\"; value=\"$2\"; file=\"$3\"; "
                + "sed -i \"/^${key}=/d\" \"$file\"; printf '%s=%s\\n' \"$key\" \"$value\" >> \"$file\"; "
                + "grep -q \"^${key}=${value}$\" \"$file\" || { echo \"failed to set ${key}\" >&2; exit 1; }; }; "
                + "set_property MEMORY_SIZE " + CONTAINER_MEMORY + " /iotdb/conf/datanode-env.sh; "
                + "set_property dn_rpc_address 0.0.0.0 /iotdb/conf/iotdb-system.properties; "
                + "set_property timestamp_precision us /iotdb/conf/iotdb-system.properties; "
                + "exec /iotdb/sbin/entrypoint.sh all";
    }

    @Container
    private static final GenericContainer<?> IOTDB =
            new GenericContainer<>(DockerImageName.parse("apache/iotdb:2.0.10-standalone"))
                    .withExposedPorts(RPC_PORT)
                    .withCommand("bash", "-c", containerStartupCommand())
                    .waitingFor(new WaitAllStrategy()
                            .withStrategy(Wait.forLogMessage(
                                    ".*Congratulations, IoTDB DataNode is set up successfully.*", 1))
                            .withStrategy(Wait.forListeningPort())
                            .withStartupTimeout(Duration.ofMinutes(3)));

    @Test
    void microsecondPrecisionIsRejectedBeforeTablesAreRead() throws Exception {
        Class.forName(DatabaseType.IOTDB.getDriverClassName());
        try (Connection conn = DriverManager.getConnection(
                "jdbc:iotdb://" + IOTDB.getHost() + ":" + IOTDB.getMappedPort(RPC_PORT)
                        + "/?sql_dialect=table", "root", "root")) {
            IotdbMetadataReader reader = new IotdbMetadataReader();
            assertThatThrownBy(() -> reader.readAll(conn, "iot", List.of(), List.of(), List.of(),
                    false, false))
                    .isInstanceOf(SQLException.class)
                    .hasMessageContaining("timestamp_precision=us");
        }
    }

    @Test
    void aReadOnlyUserWithoutSystemPrivilegeStillRejectsMicrosecondPrecision() throws Exception {
        Class.forName(DatabaseType.IOTDB.getDriverClassName());
        String url = "jdbc:iotdb://" + IOTDB.getHost() + ":" + IOTDB.getMappedPort(RPC_PORT)
                + "/?sql_dialect=table";
        try (Connection root = DriverManager.getConnection(url, "root", "root");
             Statement statement = root.createStatement()) {
            try {
                statement.execute("CREATE USER limited 'limited'");
            } catch (SQLException e) {
                if (!e.getMessage().toLowerCase(java.util.Locale.ROOT).contains("already")) {
                    throw e;
                }
            }
        }
        try (Connection limited = DriverManager.getConnection(url, "limited", "limited")) {
            IotdbMetadataReader reader = new IotdbMetadataReader();
            assertThatThrownBy(() -> reader.readAll(limited, "iot", List.of(), List.of(), List.of(),
                    false, false))
                    .isInstanceOf(SQLException.class)
                    .hasMessageContaining("timestamp_precision=us");
        }
    }
}
