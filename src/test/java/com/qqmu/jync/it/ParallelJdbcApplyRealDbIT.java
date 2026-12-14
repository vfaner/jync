package com.qqmu.jync.it;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.sql.Types;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.UUID;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.EnabledIfEnvironmentVariable;

import com.qqmu.jync.dto.SyncConfig;
import com.qqmu.jync.dto.meta.ColumnMeta;
import com.qqmu.jync.dto.meta.TableMeta;
import com.qqmu.jync.model.DatabaseConfig;
import com.qqmu.jync.model.DatabaseType;
import com.qqmu.jync.model.Project;
import com.qqmu.jync.model.SyncTargetKind;
import com.qqmu.jync.service.cdc.CdcRuntimeStats;
import com.qqmu.jync.service.cdc.CdcTableBinding;
import com.qqmu.jync.service.cdc.CdcTargetTransaction;
import com.qqmu.jync.service.cdc.CdcTargetTransactionFactory;
import com.qqmu.jync.service.converter.KingbaseDialect;
import com.qqmu.jync.service.converter.MySqlDialect;
import com.qqmu.jync.service.converter.OracleDialect;
import com.qqmu.jync.service.converter.PostgresDialect;
import com.qqmu.jync.service.converter.SqlDialect;
import com.qqmu.jync.service.sync.SyncContext;

/**
 * Opt-in live verification of per-table parallel CDC apply against a real PostgreSQL-family
 * target (PostgreSQL or KingbaseES).
 *
 * <pre>
 * JYNC_PARALLEL_IT_URL=jdbc:postgresql://localhost:5432/jyncdb \
 * JYNC_PARALLEL_IT_USER=jync_app JYNC_PARALLEL_IT_PASSWORD=... \
 * JYNC_PARALLEL_IT_DIALECT=postgres|kingbase \
 * mvn -q test -Dtest=ParallelJdbcApplyRealDbIT
 * </pre>
 */
@EnabledIfEnvironmentVariable(named = "JYNC_PARALLEL_IT_URL", matches = ".+")
class ParallelJdbcApplyRealDbIT {

    private static String url() {
        return System.getenv("JYNC_PARALLEL_IT_URL");
    }

    private static String user() {
        return System.getenv("JYNC_PARALLEL_IT_USER");
    }

    private static String password() {
        return System.getenv("JYNC_PARALLEL_IT_PASSWORD");
    }

    private static String dialectName() {
        String value = System.getenv("JYNC_PARALLEL_IT_DIALECT");
        return value == null || value.isBlank() ? "postgres" : value.toLowerCase(Locale.ROOT);
    }

    private static SqlDialect dialect() {
        return switch (dialectName()) {
            case "kingbase" -> new KingbaseDialect();
            case "mysql" -> new MySqlDialect();
            case "oracle" -> new OracleDialect();
            default -> new PostgresDialect();
        };
    }

    private static DatabaseType type() {
        return switch (dialectName()) {
            case "kingbase" -> DatabaseType.KINGBASE;
            case "mysql" -> DatabaseType.MYSQL;
            case "oracle" -> DatabaseType.ORACLE;
            default -> DatabaseType.POSTGRESQL;
        };
    }

    private static String idType() {
        return "oracle".equals(dialectName()) ? "NUMBER(19)" : "BIGINT";
    }

    private static String nameType() {
        return "oracle".equals(dialectName()) ? "VARCHAR2(64)" : "VARCHAR(64)";
    }

    private static Connection open() throws SQLException {
        return DriverManager.getConnection(url(), user(), password());
    }

    private static Project project() {
        Project project = new Project();
        project.setId(1L);
        project.setTargetKind(SyncTargetKind.JDBC);
        return project;
    }

    private static TableMeta meta(String name) {
        ColumnMeta id = new ColumnMeta();
        id.setName("id");
        id.setJdbcType(Types.BIGINT);
        id.setTypeName("BIGINT");
        id.setPrimaryKey(true);
        ColumnMeta label = new ColumnMeta();
        label.setName("name");
        label.setJdbcType(Types.VARCHAR);
        label.setTypeName("VARCHAR");
        label.setSize(64);
        TableMeta meta = new TableMeta();
        meta.setName(name);
        meta.setColumns(List.of(id, label));
        meta.setPrimaryKeys(List.of("id"));
        return meta;
    }

    private static CdcTableBinding binding(String table) {
        return CdcTableBinding.of("src", table, meta(table), table, null);
    }

    private static Map<String, Object> row(long id, String name) {
        Map<String, Object> row = new LinkedHashMap<>();
        row.put("id", id);
        row.put("name", name);
        return row;
    }

    private static List<Map<String, Object>> rows(int count, int start, String prefix) {
        List<Map<String, Object>> out = new ArrayList<>();
        for (int i = 0; i < count; i++) {
            out.add(row(start + i, prefix + (start + i)));
        }
        return out;
    }

    private static int worker(String table, int workers) {
        int h = table.toLowerCase(Locale.ROOT).hashCode();
        h ^= (h >>> 16);
        return Math.floorMod(h, workers);
    }

    private static String[] namesOnDifferentWorkers(String tag) {
        String first = null;
        for (int i = 0; i < 1000; i++) {
            String name = "jypar_" + tag + "_" + i;
            int w = worker(name, 2);
            if (w == 0) {
                first = name;
            } else if (first != null) {
                return new String[]{first, name};
            }
        }
        throw new IllegalStateException("no distinct-worker table names");
    }

    private static void execute(String... statements) throws SQLException {
        try (Connection conn = open(); Statement st = conn.createStatement()) {
            for (String sql : statements) {
                st.execute(sql);
            }
        }
    }

    private static void dropQuietly(String... tables) {
        for (String table : tables) {
            try {
                if ("oracle".equals(dialectName())) {
                    execute("DROP TABLE " + table + " CASCADE CONSTRAINTS");
                } else if ("mysql".equals(dialectName())) {
                    execute("DROP TABLE IF EXISTS " + table);
                } else {
                    execute("DROP TABLE IF EXISTS " + table + " CASCADE");
                }
            } catch (SQLException ignored) {
                // Best-effort cleanup of an opt-in live database.
            }
        }
    }

    private static int count(String table) throws SQLException {
        try (Connection conn = open();
             Statement st = conn.createStatement();
             ResultSet rs = st.executeQuery("SELECT COUNT(*) FROM " + table)) {
            rs.next();
            return rs.getInt(1);
        }
    }

    private static final class CountingProvider
            implements com.qqmu.jync.service.sync.ConnectionProvider {
        private int opens;

        @Override
        public Connection open(DatabaseConfig config) throws SQLException {
            opens++;
            return DriverManager.getConnection(url(), user(), password());
        }
    }

    private static SyncContext context(CountingProvider provider) {
        DatabaseConfig target = new DatabaseConfig();
        target.setId(1L);
        target.setType(type());
        return SyncContext.builder()
                .config(new SyncConfig())
                .targetDialect(dialect())
                .targetConfig(target)
                .targetType(type())
                .batchSize(500)
                .connectionProvider(provider)
                .build();
    }

    @Test
    void multiTableParallelWritesForeignKeyBatchIsSequentialAndFailureRollsBack()
            throws Exception {
        String tag = UUID.randomUUID().toString().replace("-", "").substring(0, 6);
        String[] basic = namesOnDifferentWorkers("b" + tag);
        String[] fk = namesOnDifferentWorkers("k" + tag);
        String[] failing = namesOnDifferentWorkers("f" + tag);
        String missing = failing[1];
        CountingProvider provider = new CountingProvider();
        SyncContext ctx = context(provider);
        try {
            String id = idType();
            String name = nameType();
            execute("CREATE TABLE " + basic[0] + " (id " + id + " PRIMARY KEY, name " + name + ")",
                    "CREATE TABLE " + basic[1] + " (id " + id + " PRIMARY KEY, name " + name + ")",
                    "CREATE TABLE " + fk[0] + " (id " + id + " PRIMARY KEY, name " + name
                            + " UNIQUE)",
                    "CREATE TABLE " + fk[1] + " (id " + id + " PRIMARY KEY, name " + name + ","
                            + " CONSTRAINT fk_" + tag + " FOREIGN KEY(name) REFERENCES "
                            + fk[0] + "(name))",
                    "CREATE TABLE " + failing[0] + " (id " + id + " PRIMARY KEY, name "
                            + name + ")");

            // 1. Multi-table batch uses worker connections and commits once.
            CdcRuntimeStats stats = new CdcRuntimeStats();
            CdcTargetTransactionFactory factory =
                    new CdcTargetTransactionFactory(stats, 10);
            factory.setScopedConnection(true);
            factory.setParallelApply(true, 2);
            try {
                try (CdcTargetTransaction tx = factory.open(project(), ctx)) {
                    tx.applyUpserts(binding(basic[0]), rows(40, 0, "a"));
                    tx.applyUpserts(binding(basic[1]), rows(40, 100, "b"));
                    tx.commit();
                }
                assertThat(stats.getParallelApplyWorkers()).isEqualTo(2);
                assertThat(stats.getParallelApplyBatches()).isEqualTo(1L);
                assertThat(stats.getParallelApplyFallbacks()).isZero();
                assertThat(provider.opens).isEqualTo(2);
                assertThat(count(basic[0])).isEqualTo(40);
                assertThat(count(basic[1])).isEqualTo(40);

                // 2. A batch touching tables linked by a foreign key stays sequential: no
                // parallel batch/fallback is recorded, and both tables still land intact.
                long batchesBefore = stats.getParallelApplyBatches();
                try (CdcTargetTransaction tx = factory.open(project(), ctx)) {
                    tx.applyUpserts(binding(fk[0]), rows(40, 0, "p"));
                    tx.applyUpserts(binding(fk[1]), rows(40, 0, "p"));
                    tx.commit();
                }
                assertThat(stats.getParallelApplyBatches()).isEqualTo(batchesBefore);
                assertThat(stats.getParallelApplyFallbacks()).isZero();
                assertThat(count(fk[0])).isEqualTo(40);
                assertThat(count(fk[1])).isEqualTo(40);
            } finally {
                factory.closeScoped();
            }

            // 3. A failed parallel transaction (one table missing) rolls every worker back.
            CdcRuntimeStats failStats = new CdcRuntimeStats();
            CdcTargetTransactionFactory failFactory =
                    new CdcTargetTransactionFactory(failStats, 10);
            failFactory.setParallelApply(true, 2);
            try {
                try (CdcTargetTransaction tx = failFactory.open(project(), ctx)) {
                    tx.applyUpserts(binding(failing[0]), rows(40, 0, "x"));
                    tx.applyUpserts(binding(missing), rows(40, 100, "y"));
                    assertThatThrownBy(tx::commit).isInstanceOf(SQLException.class);
                }
            } finally {
                failFactory.closeScoped();
            }
            assertThat(count(failing[0])).isZero();
        } finally {
            dropQuietly(basic[0], basic[1], fk[1], fk[0], failing[0]);
        }
    }
}
