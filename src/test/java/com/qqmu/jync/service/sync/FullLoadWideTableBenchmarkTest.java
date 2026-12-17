package com.qqmu.jync.service.sync;

import static org.assertj.core.api.Assertions.assertThat;

import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.Statement;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;

import org.junit.jupiter.api.Test;

import com.qqmu.jync.model.DatabaseType;
import com.qqmu.jync.service.lob.LobReadPolicy;

/**
 * Deterministic wide-table / multi-table full-load mapping benchmark. It guards the
 * reusable row map, prebuilt RowReadPlan and metadata-resolved column path without binding
 * the assertion to machine speed.
 */
class FullLoadWideTableBenchmarkTest {

    private static final int COLUMNS = 50;
    private static final int TABLES = 4;
    private static final int ROWS = 1_000;

    @Test
    void wideMultiTableMappingStaysOnThePrebuiltPlanPath() throws Exception {
        try (Connection conn = DriverManager.getConnection(
                "jdbc:h2:mem:jync_wide_bench;DB_CLOSE_DELAY=-1")) {
            try (Statement st = conn.createStatement()) {
                for (int t = 0; t < TABLES; t++) {
                    StringBuilder ddl = new StringBuilder("CREATE TABLE wide_").append(t)
                            .append(" (id BIGINT PRIMARY KEY");
                    for (int c = 1; c < COLUMNS; c++) {
                        ddl.append(", c").append(c).append(" VARCHAR(32)");
                    }
                    st.execute(ddl.append(')').toString());
                }
            }
            for (int t = 0; t < TABLES; t++) {
                StringBuilder sql = new StringBuilder("INSERT INTO wide_").append(t)
                        .append(" VALUES (?");
                for (int c = 1; c < COLUMNS; c++) {
                    sql.append(", ?");
                }
                try (PreparedStatement ps = conn.prepareStatement(sql.append(')').toString())) {
                    for (int r = 0; r < ROWS; r++) {
                        ps.setLong(1, r);
                        for (int c = 1; c < COLUMNS; c++) {
                            ps.setString(c + 1, t + "-" + r + "-" + c);
                        }
                        ps.addBatch();
                        if ((r + 1) % 200 == 0) {
                            ps.executeBatch();
                        }
                    }
                    ps.executeBatch();
                }
            }
            long started = System.nanoTime();
            int mapped = 0;
            Map<String, Object> row = new LinkedHashMap<>();
            for (int t = 0; t < TABLES; t++) {
                try (Statement st = conn.createStatement();
                     ResultSet rs = st.executeQuery("SELECT * FROM wide_" + t + " ORDER BY id")) {
                    List<String> columns = JdbcRowMapper.columnNames(rs.getMetaData());
                    List<Integer> types = JdbcRowMapper.columnTypes(rs.getMetaData());
                    List<String> typeNames = JdbcRowMapper.columnTypeNames(rs.getMetaData());
                    RowReadPlan plan = RowReadPlan.of(columns, types, typeNames,
                            LobReadPolicy.disabled(), Set.of(), null);
                    while (rs.next()) {
                        JdbcRowMapper.readRowInto(rs, plan, DatabaseType.H2, row, null);
                        assertThat(row).hasSize(COLUMNS);
                        mapped++;
                    }
                }
            }
            long elapsedMs = (System.nanoTime() - started) / 1_000_000L;
            System.out.println("[full-load wide benchmark] tables=" + TABLES + " rows="
                    + mapped + " columns=" + COLUMNS + " elapsedMs=" + elapsedMs);
            assertThat(mapped).isEqualTo(TABLES * ROWS);
            assertThat(elapsedMs).isLessThan(10_000L);
        }
    }
}
