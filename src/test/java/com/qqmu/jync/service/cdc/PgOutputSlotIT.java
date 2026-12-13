package com.qqmu.jync.service.cdc;

import static org.assertj.core.api.Assertions.assertThat;

import java.sql.Connection;
import java.sql.DriverManager;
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
 * pgoutput 真库验收：publication + pgoutput 槽，真实 DML 经
 * {@code pg_logical_slot_get_changes(..., 'proto_version','1','publication_names',...)}
 * 返回二进制消息，由 {@link PgOutputParser} 解成与 test_decoding 相同的变更模型。
 * 显式运行：{@code mvn test -Dtest=PgOutputSlotIT}。
 */
@Testcontainers(disabledWithoutDocker = true)
class PgOutputSlotIT {

    @Container
    private static final PostgreSQLContainer<?> POSTGRES =
            new PostgreSQLContainer<>(DockerImageName.parse("postgres:16"))
                    .withDatabaseName("pgout")
                    .withUsername("jync")
                    .withPassword("jync")
                    .withCommand("postgres", "-c", "wal_level=logical");

    @Test
    void insertUpdateAndDeleteDecodeFromTheRealStream() throws Exception {
        try (Connection conn = DriverManager.getConnection(POSTGRES.getJdbcUrl(),
                POSTGRES.getUsername(), POSTGRES.getPassword());
             Statement st = conn.createStatement()) {
            try (ResultSet level = st.executeQuery("SHOW wal_level")) {
                level.next();
                assertThat(level.getString(1)).isEqualTo("logical");
            }
            st.execute("CREATE TABLE t (id int PRIMARY KEY, name text,"
                    + " amount numeric(10,2), active boolean, data bytea,"
                    + " tags text[], flags bit(4))");
            st.execute("CREATE PUBLICATION jync_it_pub FOR TABLE t");
            st.execute("SELECT pg_create_logical_replication_slot('jync_it_slot', 'pgoutput')");

            st.execute("INSERT INTO t VALUES (1, 'a', 1.50, true, '\\x0102',"
                    + " '{x,y}', B'1010')");
            st.execute("UPDATE t SET name = 'b' WHERE id = 1");
            st.execute("DELETE FROM t WHERE id = 1");

            PgOutputParser parser = new PgOutputParser();
            List<PgTestDecodingParser.ParsedChange> changes = new ArrayList<>();
            while (true) {
                boolean any = false;
                String lastLsn = null;
                try (ResultSet rs = st.executeQuery(
                        "SELECT lsn::text, data FROM pg_logical_slot_peek_binary_changes("
                                + "'jync_it_slot', NULL, 100, 'proto_version', '1',"
                                + " 'publication_names', 'jync_it_pub')")) {
                    while (rs.next()) {
                        any = true;
                        lastLsn = rs.getString(1);
                        PgTestDecodingParser.SlotLine line = parser.parse(rs.getBytes(2));
                        if (line != null && line.change != null && !line.change.isSkipped()) {
                            changes.add(line.change);
                        }
                    }
                }
                if (!any) {
                    break; // the function returned no further messages
                }
                // Mirror the consumer: peek, then advance the slot explicitly.
                st.execute("SELECT pg_replication_slot_advance('jync_it_slot', '"
                        + lastLsn + "')");
            }

            assertThat(changes).anySatisfy(change -> {
                assertThat(change.op).isEqualTo(PgTestDecodingParser.Op.INSERT);
                assertThat(change.qualifiedTable).isEqualTo("public.t");
                assertThat(change.row.get("id")).isEqualTo(1);
                assertThat(change.row.get("name")).isEqualTo("a");
                assertThat(change.row.get("amount")).isEqualTo(new java.math.BigDecimal("1.50"));
                assertThat(change.row.get("active")).isEqualTo(Boolean.TRUE);
                assertThat((byte[]) change.row.get("data")).containsExactly(1, 2);
                // Arrays arrive as their text literal and are applied (previously the
                // whole row was skipped); bit(4) is decoded to its integer value.
                assertThat(change.row.get("tags")).isEqualTo("{x,y}");
                assertThat(change.row.get("flags"))
                        .isEqualTo(new java.math.BigInteger("10"));
            });
            assertThat(changes).anySatisfy(change -> {
                assertThat(change.op).isEqualTo(PgTestDecodingParser.Op.UPDATE);
                assertThat(change.row.get("name")).isEqualTo("b");
                // REPLICA IDENTITY DEFAULT and an unchanged key: pgoutput sends no old
                // tuple. The parser's old-image path is covered by the unit test.
                assertThat(change.oldImage).isNull();
            });
            assertThat(changes).anySatisfy(change -> {
                assertThat(change.op).isEqualTo(PgTestDecodingParser.Op.DELETE);
                assertThat(change.row.get("id")).isEqualTo(1);
            });

            st.execute("SELECT pg_drop_replication_slot('jync_it_slot')");
            st.execute("DROP PUBLICATION jync_it_pub");
        }
    }
}
