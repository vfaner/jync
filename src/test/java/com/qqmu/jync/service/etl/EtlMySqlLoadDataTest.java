package com.qqmu.jync.service.etl;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.sql.Connection;
import java.sql.ResultSet;
import java.sql.Statement;
import java.sql.Types;
import java.util.List;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import com.qqmu.jync.service.converter.MySqlDialect;

class EtlMySqlLoadDataTest {

    @TempDir
    Path dir;

    @AfterEach
    void clear() {
        EtlMySqlLoadData.clearProbeCache();
    }

    @Test
    void tsvRendersNullEscapeBinaryHexAndTemporalValues() throws Exception {
        Path file = dir.resolve("rows.tsv");
        List<Object[]> rows = List.<Object[]>of(
                new Object[]{1L, "a\tb\nc\\d", null, new byte[]{0x0a, (byte) 0xff}},
                new Object[]{2L, "plain", true, new byte[]{1}});

        List<Integer> types = List.of(Types.BIGINT, Types.VARCHAR, Types.TINYINT, Types.VARBINARY);

        EtlMySqlLoadData.writeTsv(file, rows, types);

        String text = Files.readString(file, StandardCharsets.UTF_8);
        assertThat(text).isEqualTo(
                "1\ta\\tb\\nc\\\\d\t\\N\t0aff\n2\tplain\t1\t01\n");
    }

    @Test
    void multiBitBitValuesKeepTheirNumericValue() throws Exception {
        Path file = dir.resolve("bits.tsv");
        List<Object[]> rows = List.<Object[]>of(new Object[]{new byte[]{0x05}});

        EtlMySqlLoadData.writeTsv(file, rows, List.of(Types.BIT));

        assertThat(Files.readString(file, StandardCharsets.UTF_8)).isEqualTo("5\n");
    }

    @Test
    void binaryColumnsGetUnhexSetClauseInLoadDataSql() throws Exception {
        Path file = dir.resolve("it's.tsv");
        String sql = EtlMySqlLoadData.loadDataSql(new MySqlDialect(), "dw.orders",
                List.of("id", "payload", "name"), file,
                new boolean[]{false, true, false});

        assertThat(sql).contains("INTO TABLE dw.orders")
                .contains("(@jync_1")
                .contains("payload = UNHEX(@jync_1)")
                .contains("it''s.tsv");
    }

    @Test
    void stagingAndMergeSqlFormTheUpsertPipeline() {
        assertThat(EtlMySqlLoadData.stagingCreateSql("stg", List.of("id", "name"), "dw.orders"))
                .isEqualTo("CREATE TEMPORARY TABLE stg AS SELECT id, name FROM dw.orders"
                        + " WHERE 1 = 0");

        assertThat(EtlMySqlLoadData.mergeSql("dw.orders", "stg",
                List.of("id", "name"), List.of("ID")))
                .isEqualTo("INSERT INTO dw.orders (id, name) SELECT id, name FROM stg"
                        + " ON DUPLICATE KEY UPDATE name = VALUES(name)");

        assertThat(EtlMySqlLoadData.mergeSql("dw.keys", "stg",
                List.of("id"), List.of("id")))
                .isEqualTo("INSERT INTO dw.keys (id) SELECT id FROM stg"
                        + " ON DUPLICATE KEY UPDATE id = id");
    }

    @Test
    void temporalWithZoneDisqualifiesTheTextPath() {
        EtlSourceColumn plain = new EtlSourceColumn("id", Types.INTEGER, "INTEGER",
                null, null, false);
        EtlSourceColumn zoned = new EtlSourceColumn("ts", Types.TIMESTAMP,
                "TIMESTAMP WITH TIME ZONE", null, null, true);
        assertThat(EtlMySqlLoadData.hasTemporalWithZone(List.of(plain), List.of(Types.INTEGER)))
                .isFalse();
        assertThat(EtlMySqlLoadData.hasTemporalWithZone(List.of(zoned), List.of(Types.TIMESTAMP)))
                .isTrue();
        assertThat(EtlMySqlLoadData.hasTemporalWithZone(List.of(plain),
                List.of(Types.TIMESTAMP_WITH_TIMEZONE))).isTrue();
    }

    @Test
    void timezoneAwareValueFallsBackInsteadOfRenderingWrongText() {
        Path file = dir.resolve("bad.tsv");
        assertThatThrownBy(() -> EtlMySqlLoadData.writeTsv(file,
                List.<Object[]>of(new Object[]{java.time.OffsetDateTime.now()}),
                List.of(Types.TIMESTAMP)))
                .isInstanceOf(java.io.IOException.class);
    }

    @Test
    void localInfileProbeReadsTheServerVariableAndCachesOff() throws Exception {
        Connection conn = mock(Connection.class);
        Statement st = mock(Statement.class);
        ResultSet rs = mock(ResultSet.class);
        when(conn.createStatement()).thenReturn(st);
        when(st.executeQuery("SELECT @@global.local_infile")).thenReturn(rs);
        when(rs.next()).thenReturn(true);
        when(rs.getInt(1)).thenReturn(0);
        var config = new com.qqmu.jync.model.DatabaseConfig();
        config.setId(1L);
        config.setName("mysql-target");

        assertThat(EtlMySqlLoadData.localInfileEnabled(conn, config)).isFalse();
        // Cached: the second call does not need a live cursor.
        assertThat(EtlMySqlLoadData.localInfileEnabled(conn, config)).isFalse();
    }
}
