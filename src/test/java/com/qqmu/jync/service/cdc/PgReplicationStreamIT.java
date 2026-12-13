package com.qqmu.jync.service.cdc;

import static org.assertj.core.api.Assertions.assertThat;

import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.Statement;
import java.util.ArrayList;
import java.util.List;

import org.junit.jupiter.api.Test;
import org.testcontainers.containers.PostgreSQLContainer;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.utility.DockerImageName;

/**
 * PG 逻辑复制流式传输（START_REPLICATION）的真库验收：pgoutput 槽通过 pgjdbc 的
 * replication 连接持续推送已解码事务，{@link PgOutputParser} 解出的消息与轮询
 * {@code pg_logical_slot_peek_changes} 完全相同；应用后发送的 standby 反馈会把槽的
 * confirmed_flush 推进到已确认的 LSN。
 * 显式运行：{@code mvn test -Dtest=PgReplicationStreamIT}。
 */
@Testcontainers(disabledWithoutDocker = true)
class PgReplicationStreamIT {

    private static final String SLOT = "jync_stream_it";
    private static final String PUBLICATION = "jync_stream_pub";

    @Container
    private static final PostgreSQLContainer<?> POSTGRES =
            new PostgreSQLContainer<>(DockerImageName.parse("postgres:16"))
                    .withDatabaseName("pgstream")
                    .withUsername("jync")
                    .withPassword("jync")
                    .withCommand("postgres", "-c", "wal_level=logical");

    @Test
    @org.junit.jupiter.api.Timeout(60)
    void pgoutputStreamsTransactionsAndFeedbackAdvancesTheSlot() throws Exception {
        try (Connection admin = admin(); Statement st = admin.createStatement()) {
            st.execute("CREATE TABLE t (id int PRIMARY KEY, name text)");
            st.execute("CREATE PUBLICATION " + PUBLICATION + " FOR TABLE t");
            st.execute("SELECT pg_create_logical_replication_slot('" + SLOT
                    + "', 'pgoutput')");
            // Two separate source transactions.
            st.execute("INSERT INTO t VALUES (1, 'a')");
            st.execute("INSERT INTO t VALUES (2, 'b')");
        }

        String replicationUrl = com.qqmu.jync.service.connection.DataSourceManager
                .replicationUrl(adminUrl() + "?socketTimeout=15000");
        List<PgTestDecodingParser.ParsedChange> changes = new ArrayList<>();
        int commits = 0;
        String acknowledgedLsn;
        try (Connection replication = DriverManager.getConnection(replicationUrl,
                POSTGRES.getUsername(), POSTGRES.getPassword());
             PgReplicationBridge.Stream stream = PgReplicationBridge.open(
                     replication, SLOT, PUBLICATION, 1)) {
            assertThat(PgReplicationBridge.available(replication,
                    com.qqmu.jync.model.DatabaseType.POSTGRESQL)).isTrue();
            PgOutputParser parser = new PgOutputParser();
            while (commits < 2) {
                byte[] message = stream.read();
                assertThat(message)
                        .as("the stream must deliver both committed transactions")
                        .isNotNull();
                PgTestDecodingParser.SlotLine line = parser.parse(message);
                if (line == null) {
                    continue;
                }
                if (line.txEnd) {
                    commits++;
                } else if (line.change != null && !line.change.isSkipped()) {
                    changes.add(line.change);
                }
            }
            acknowledgedLsn = stream.lastReceiveLsn();
            assertThat(acknowledgedLsn).isNotBlank();
            stream.applied(acknowledgedLsn);
            stream.forceStatus();
        }

        // The standby feedback is asynchronous: poll briefly for the slot to catch up.
        String confirmed = null;
        for (int i = 0; i < 40 && (confirmed == null || !covers(confirmed, acknowledgedLsn)); i++) {
            Thread.sleep(50);
            confirmed = confirmedFlush(SLOT);
        }
        assertThat(confirmed)
                .as("slot confirmed_flush must cover the acknowledged LSN")
                .isNotNull();
        assertThat(covers(confirmed, acknowledgedLsn)).isTrue();

        assertThat(changes).hasSize(2);
        assertThat(changes).allSatisfy(change ->
                assertThat(change.op).isEqualTo(PgTestDecodingParser.Op.INSERT));
        assertThat(changes).extracting(change -> change.row.get("id"))
                .containsExactlyInAnyOrder(1, 2);

        try (Connection admin = admin(); Statement st = admin.createStatement()) {
            st.execute("SELECT pg_drop_replication_slot('" + SLOT + "')");
            st.execute("DROP PUBLICATION " + PUBLICATION);
            st.execute("DROP TABLE t");
        }
    }

    private static boolean covers(String confirmed, String acknowledged) throws Exception {
        try (Connection admin = admin();
             PreparedStatement ps = admin.prepareStatement(
                     "SELECT pg_wal_lsn_diff(?::pg_lsn, ?::pg_lsn) >= 0")) {
            ps.setString(1, confirmed);
            ps.setString(2, acknowledged);
            try (ResultSet rs = ps.executeQuery()) {
                rs.next();
                return rs.getBoolean(1);
            }
        }
    }

    private static String confirmedFlush(String slot) throws Exception {
        try (Connection admin = admin();
             PreparedStatement ps = admin.prepareStatement(
                     "SELECT confirmed_flush_lsn::text FROM pg_replication_slots"
                             + " WHERE slot_name = ?")) {
            ps.setString(1, slot);
            try (ResultSet rs = ps.executeQuery()) {
                return rs.next() ? rs.getString(1) : null;
            }
        }
    }

    private static Connection admin() throws Exception {
        return DriverManager.getConnection(adminUrl(),
                POSTGRES.getUsername(), POSTGRES.getPassword());
    }

    private static String adminUrl() {
        return POSTGRES.getJdbcUrl();
    }
}
