package com.qqmu.jync.service.cdc;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Proxy;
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
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;

import org.junit.jupiter.api.Test;

import com.qqmu.jync.dto.SyncConfig;
import com.qqmu.jync.dto.meta.ColumnMeta;
import com.qqmu.jync.dto.meta.TableMeta;
import com.qqmu.jync.model.DatabaseConfig;
import com.qqmu.jync.model.DatabaseType;
import com.qqmu.jync.model.Project;
import com.qqmu.jync.model.SyncTargetKind;
import com.qqmu.jync.service.converter.GenericSqlDialect;
import com.qqmu.jync.service.sync.SyncContext;

/**
 * Per-table parallel JDBC apply: one source slot, several target worker connections, all
 * committed behind one barrier; small transactions and fallbacks stay on one connection.
 */
class ParallelJdbcApplySessionTest {

    private static String url() {
        return "jdbc:h2:mem:cdc_parallel_" + UUID.randomUUID().toString().replace("-", "")
                + ";DB_CLOSE_DELAY=-1;CASE_INSENSITIVE_IDENTIFIERS=TRUE";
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
        id.setPrimaryKey(true);
        ColumnMeta label = new ColumnMeta();
        label.setName("name");
        label.setJdbcType(Types.VARCHAR);
        TableMeta meta = new TableMeta();
        meta.setName(name);
        meta.setColumns(List.of(id, label));
        meta.setPrimaryKeys(List.of("id"));
        return meta;
    }

    private static CdcTableBinding binding(String table, String target) {
        return CdcTableBinding.of("src", table, meta(table), target, null);
    }

    private static Map<String, Object> row(long id, String name) {
        Map<String, Object> row = new LinkedHashMap<>();
        row.put("id", id);
        row.put("name", name);
        return row;
    }

    private static List<Map<String, Object>> rows(int count, int start) {
        List<Map<String, Object>> out = new ArrayList<>();
        for (int i = 0; i < count; i++) {
            out.add(row(start + i, "n" + (start + i)));
        }
        return out;
    }

    private static SyncContext context(String url, AtomicInteger opens) {
        DatabaseConfig target = new DatabaseConfig();
        target.setType(DatabaseType.H2);
        return SyncContext.builder()
                .config(new SyncConfig())
                .targetDialect(new GenericSqlDialect())
                .targetConfig(target)
                .targetType(DatabaseType.H2)
                .batchSize(500)
                .connectionProvider(config -> {
                    opens.incrementAndGet();
                    try {
                        return DriverManager.getConnection(url, "sa", "");
                    } catch (SQLException e) {
                        throw new RuntimeException(e);
                    }
                })
                .build();
    }

    private static void execute(String url, String... statements) throws SQLException {
        try (Connection conn = DriverManager.getConnection(url, "sa", "");
             Statement st = conn.createStatement()) {
            for (String sql : statements) {
                st.execute(sql);
            }
        }
    }

    private static int count(String url, String table) throws SQLException {
        try (Connection conn = DriverManager.getConnection(url, "sa", "");
             Statement st = conn.createStatement();
             ResultSet rs = st.executeQuery("SELECT COUNT(*) FROM " + table)) {
            rs.next();
            return rs.getInt(1);
        }
    }

    private static int worker(String table, int workers) {
        int h = table.toLowerCase(Locale.ROOT).hashCode();
        h ^= (h >>> 16);
        return Math.floorMod(h, workers);
    }

    /** Finds two table names that land on worker 0 and worker 1 for a two-worker session. */
    private static String[] namesOnDifferentWorkers() {
        String first = null;
        for (int i = 0; i < 1000; i++) {
            String name = "t" + i;
            int w = worker(name, 2);
            if (w == 0) {
                first = name;
            } else if (first != null) {
                return new String[]{first, name};
            }
        }
        throw new IllegalStateException("no table names mapped to distinct workers");
    }

    @Test
    void aMultiTableTransactionWritesOnParallelConnections() throws Exception {
        String url = url();
        String[] names = namesOnDifferentWorkers();
        execute(url, "CREATE TABLE " + names[0] + " (id BIGINT PRIMARY KEY, name VARCHAR(64))",
                "CREATE TABLE " + names[1] + " (id BIGINT PRIMARY KEY, name VARCHAR(64))");
        AtomicInteger opens = new AtomicInteger();
        SyncContext ctx = context(url, opens);
        CdcTableBinding a = binding(names[0], names[0]);
        CdcTableBinding b = binding(names[1], names[1]);
        CdcRuntimeStats stats = new CdcRuntimeStats();
        CdcTargetTransactionFactory factory = new CdcTargetTransactionFactory(stats, 30);
        factory.setScopedConnection(false);
        factory.setParallelApply(true, 2);
        try {
            try (CdcTargetTransaction tx = factory.open(project(), ctx)) {
                tx.applyUpserts(a, rows(40, 0));
                tx.applyUpserts(b, rows(40, 100));
                tx.commit();
            }
            assertThat(opens.get()).isGreaterThanOrEqualTo(2);
        } finally {
            factory.closeScoped();
        }
        assertThat(stats.snapshot())
                .containsEntry("parallelApplyWorkers", 2)
                .containsEntry("parallelApplyBatches", 1L)
                .containsEntry("parallelApplyFallbacks", 0L);
        assertThat(count(url, names[0])).isEqualTo(40);
        assertThat(count(url, names[1])).isEqualTo(40);
    }

    @Test
    void scopedWorkerConnectionsAreReusedAcrossTransactionsAndClosedOnStop() throws Exception {
        String url = url();
        String[] names = namesOnDifferentWorkers();
        execute(url, "CREATE TABLE " + names[0] + " (id BIGINT PRIMARY KEY, name VARCHAR(64))",
                "CREATE TABLE " + names[1] + " (id BIGINT PRIMARY KEY, name VARCHAR(64))");
        AtomicInteger opens = new AtomicInteger();
        SyncContext ctx = context(url, opens);
        CdcTableBinding a = binding(names[0], names[0]);
        CdcTableBinding b = binding(names[1], names[1]);
        CdcTargetTransactionFactory factory =
                new CdcTargetTransactionFactory(new CdcRuntimeStats(), 30);
        factory.setScopedConnection(true);
        factory.setParallelApply(true, 2);
        try {
            for (int round = 0; round < 2; round++) {
                try (CdcTargetTransaction tx = factory.open(project(), ctx)) {
                    tx.applyUpserts(a, rows(40, round * 1000));
                    tx.applyUpserts(b, rows(40, round * 1000 + 500));
                    tx.commit();
                }
            }
            assertThat(opens.get()).isEqualTo(2);
        } finally {
            factory.closeScoped();
        }
    }

    @Test
    void idleDeadScopedWorkerConnectionsAreReplacedBeforeReuse() throws Exception {
        CdcConnectionLiveness.setIdleProbeMsForTest(0L);
        String url = url();
        String[] names = namesOnDifferentWorkers();
        execute(url, "CREATE TABLE " + names[0] + " (id BIGINT PRIMARY KEY, name VARCHAR(64))",
                "CREATE TABLE " + names[1] + " (id BIGINT PRIMARY KEY, name VARCHAR(64))");
        AtomicInteger opens = new AtomicInteger();
        AtomicBoolean dead = new AtomicBoolean();
        List<Connection> reals = new ArrayList<>();
        DatabaseConfig target = new DatabaseConfig();
        target.setType(DatabaseType.H2);
        SyncContext ctx = SyncContext.builder()
                .config(new SyncConfig())
                .targetDialect(new GenericSqlDialect())
                .targetConfig(target)
                .targetType(DatabaseType.H2)
                .batchSize(500)
                .connectionProvider(config -> {
                    opens.incrementAndGet();
                    try {
                        Connection real = DriverManager.getConnection(url, "sa", "");
                        reals.add(real);
                        return reals.size() <= 2 ? staleProxy(real, dead) : real;
                    } catch (SQLException e) {
                        throw new RuntimeException(e);
                    }
                })
                .build();
        CdcTableBinding a = binding(names[0], names[0]);
        CdcTableBinding b = binding(names[1], names[1]);
        CdcRuntimeStats stats = new CdcRuntimeStats();
        CdcTargetTransactionFactory factory = new CdcTargetTransactionFactory(stats, 30);
        factory.setScopedConnection(true);
        factory.setParallelApply(true, 2);
        try {
            try (CdcTargetTransaction tx = factory.open(project(), ctx)) {
                tx.applyUpserts(a, rows(40, 0));
                tx.applyUpserts(b, rows(40, 100));
                tx.commit();
            }
            dead.set(true);
            for (Connection real : reals) {
                real.close();
            }
            try (CdcTargetTransaction tx = factory.open(project(), ctx)) {
                tx.applyUpserts(a, rows(40, 200));
                tx.applyUpserts(b, rows(40, 300));
                tx.commit();
            }
            assertThat(opens).hasValue(4);
            assertThat(stats.getParallelApplyFallbacks()).isZero();
            assertThat(count(url, names[0])).isEqualTo(80);
            assertThat(count(url, names[1])).isEqualTo(80);
        } finally {
            factory.closeScoped();
            CdcConnectionLiveness.clearIdleProbeForTest();
        }
    }

    private static Connection staleProxy(Connection real, AtomicBoolean dead) {
        return (Connection) Proxy.newProxyInstance(
                ParallelJdbcApplySessionTest.class.getClassLoader(),
                new Class<?>[]{Connection.class},
                (proxy, method, args) -> {
                    switch (method.getName()) {
                        case "isValid":
                            return !dead.get();
                        case "isClosed":
                            return false;
                        case "equals":
                            return proxy == args[0];
                        case "hashCode":
                            return System.identityHashCode(proxy);
                        case "toString":
                            return "stale-connection";
                        default:
                            break;
                    }
                    try {
                        return method.invoke(real, args);
                    } catch (InvocationTargetException e) {
                        throw e.getCause();
                    }
                });
    }

    @Test
    void aFailedParallelApplyRollsBackEveryWorker() throws Exception {
        String url = url();
        String[] names = namesOnDifferentWorkers();
        execute(url, "CREATE TABLE " + names[0] + " (id BIGINT PRIMARY KEY, name VARCHAR(64))");
        AtomicInteger opens = new AtomicInteger();
        SyncContext ctx = context(url, opens);
        CdcTableBinding good = binding(names[0], names[0]);
        CdcTableBinding missing = binding(names[1], "no_such_table");
        CdcTargetTransactionFactory factory =
                new CdcTargetTransactionFactory(new CdcRuntimeStats(), 30);
        factory.setScopedConnection(false);
        factory.setParallelApply(true, 2);
        try {
            try (CdcTargetTransaction tx = factory.open(project(), ctx)) {
                tx.applyUpserts(good, rows(40, 0));
                tx.applyUpserts(missing, rows(40, 100));
                assertThatThrownBy(tx::commit).isInstanceOf(SQLException.class);
            }
        } finally {
            factory.closeScoped();
        }
        assertThat(count(url, names[0])).isZero();
    }

    @Test
    void aSaturatedPoolFallsBackToTheSequentialPath() throws Exception {
        String url = url();
        String[] names = namesOnDifferentWorkers();
        execute(url, "CREATE TABLE " + names[0] + " (id BIGINT PRIMARY KEY, name VARCHAR(64))",
                "CREATE TABLE " + names[1] + " (id BIGINT PRIMARY KEY, name VARCHAR(64))");
        AtomicInteger calls = new AtomicInteger();
        DatabaseConfig target = new DatabaseConfig();
        target.setType(DatabaseType.H2);
        SyncContext ctx = SyncContext.builder()
                .config(new SyncConfig())
                .targetDialect(new GenericSqlDialect())
                .targetConfig(target)
                .targetType(DatabaseType.H2)
                .batchSize(500)
                .connectionProvider(config -> {
                    int call = calls.incrementAndGet();
                    if (call == 2) {
                        throw new SQLException("Connection is not available, request timed out");
                    }
                    try {
                        return DriverManager.getConnection(url, "sa", "");
                    } catch (SQLException e) {
                        throw new RuntimeException(e);
                    }
                })
                .build();
        CdcTableBinding a = binding(names[0], names[0]);
        CdcTableBinding b = binding(names[1], names[1]);
        CdcRuntimeStats stats = new CdcRuntimeStats();
        CdcTargetTransactionFactory factory = new CdcTargetTransactionFactory(stats, 30);
        factory.setParallelApply(true, 2);
        try {
            try (CdcTargetTransaction tx = factory.open(project(), ctx)) {
                tx.applyUpserts(a, rows(40, 0));
                tx.applyUpserts(b, rows(40, 100));
                tx.commit();
            }
        } finally {
            factory.closeScoped();
        }
        assertThat(stats.getParallelApplyFallbacks()).isEqualTo(1L);
        assertThat(stats.getParallelApplyBatches()).isZero();
        assertThat(count(url, names[0])).isEqualTo(40);
        assertThat(count(url, names[1])).isEqualTo(40);
    }

    @Test
    void aSmallMultiTableTransactionStaysOnOneConnection() throws Exception {
        String url = url();
        String[] names = namesOnDifferentWorkers();
        execute(url, "CREATE TABLE " + names[0] + " (id BIGINT PRIMARY KEY, name VARCHAR(64))",
                "CREATE TABLE " + names[1] + " (id BIGINT PRIMARY KEY, name VARCHAR(64))");
        AtomicInteger opens = new AtomicInteger();
        SyncContext ctx = context(url, opens);
        CdcTableBinding a = binding(names[0], names[0]);
        CdcTableBinding b = binding(names[1], names[1]);
        CdcTargetTransactionFactory factory =
                new CdcTargetTransactionFactory(new CdcRuntimeStats(), 30);
        factory.setParallelApply(true, 2);
        try {
            try (CdcTargetTransaction tx = factory.open(project(), ctx)) {
                tx.applyUpserts(a, rows(10, 0));
                tx.applyUpserts(b, rows(10, 100));
                tx.commit();
            }
            assertThat(opens.get()).isEqualTo(1);
        } finally {
            factory.closeScoped();
        }
        assertThat(count(url, names[0])).isEqualTo(10);
        assertThat(count(url, names[1])).isEqualTo(10);
    }

    @Test
    void upsertsAndDeletesOfOneTableKeepSubmissionOrder() throws Exception {
        String url = url();
        execute(url, "CREATE TABLE ord (id BIGINT PRIMARY KEY, name VARCHAR(64))");
        AtomicInteger opens = new AtomicInteger();
        SyncContext ctx = context(url, opens);
        CdcTableBinding ord = binding("ord", "ord");
        CdcTargetTransactionFactory factory =
                new CdcTargetTransactionFactory(new CdcRuntimeStats(), 30);
        factory.setParallelApply(true, 2);
        try {
            try (CdcTargetTransaction tx = factory.open(project(), ctx)) {
                tx.applyUpserts(ord, List.of(row(1L, "a"), row(2L, "b")));
                tx.applyDeletes(ord, List.of(row(1L, null)));
                tx.commit();
            }
        } finally {
            factory.closeScoped();
        }
        assertThat(count(url, "ord")).isEqualTo(1);
    }
    @Test
    void aCrossTableForeignKeyBatchRunsSequentiallyAndCleansesOnce() throws Exception {
        String url = url();
        String[] names = namesOnDifferentWorkers();
        execute(url,
                "CREATE TABLE " + names[0] + " (id BIGINT PRIMARY KEY, name VARCHAR(64) UNIQUE)",
                "CREATE TABLE " + names[1] + " (id BIGINT PRIMARY KEY, name VARCHAR(64),"
                        + " FOREIGN KEY(name) REFERENCES " + names[0] + "(name))");
        AtomicInteger opens = new AtomicInteger();
        DatabaseConfig target = new DatabaseConfig();
        target.setType(DatabaseType.H2);
        SyncConfig config = new SyncConfig();
        for (String table : names) {
            com.qqmu.jync.dto.ColumnRule rule = new com.qqmu.jync.dto.ColumnRule();
            rule.setTable(table);
            rule.setColumn("name");
            rule.setType(com.qqmu.jync.dto.ColumnRuleType.STRIP_PREFIX);
            rule.setArg("aa_");
            config.getColumnRules().add(rule);
        }
        SyncContext ctx = SyncContext.builder()
                .config(config)
                .targetDialect(new GenericSqlDialect())
                .targetConfig(target)
                .targetType(DatabaseType.H2)
                .batchSize(500)
                .connectionProvider(c -> {
                    opens.incrementAndGet();
                    try {
                        return DriverManager.getConnection(url, "sa", "");
                    } catch (SQLException e) {
                        throw new RuntimeException(e);
                    }
                })
                .build();
        List<Map<String, Object>> parentRows = new ArrayList<>();
        List<Map<String, Object>> childRows = new ArrayList<>();
        for (int i = 0; i < 40; i++) {
            parentRows.add(row(i, "aa_pre_n" + i));
            childRows.add(row(1000 + i, "aa_pre_n" + i));
        }
        CdcTableBinding parent = binding(names[0], names[0]);
        CdcTableBinding child = binding(names[1], names[1]);
        CdcTargetTransactionFactory factory =
                new CdcTargetTransactionFactory(new CdcRuntimeStats(), 30);
        factory.setParallelApply(true, 2);
        try (CdcTargetTransaction tx = factory.open(project(), ctx)) {
            tx.applyUpserts(parent, parentRows);
            tx.applyUpserts(child, childRows);
            tx.commit();
        } finally {
            factory.closeScoped();
        }
        // The foreign key is detected before fan-out, so only one connection is opened.
        assertThat(opens.get()).isEqualTo(1);
        try (Connection conn = DriverManager.getConnection(url, "sa", "");
             Statement st = conn.createStatement();
             ResultSet rs = st.executeQuery("SELECT name FROM " + names[0]
                     + " WHERE id = 0")) {
            assertThat(rs.next()).isTrue();
            // One strip leaves "pre_n0"; a retried cleanse would also remove it.
            assertThat(rs.getString(1)).isEqualTo("pre_n0");
        }
    }

    private static TableMeta metaWithSuffix(String name) {
        TableMeta meta = meta(name);
        ColumnMeta extra = new ColumnMeta();
        extra.setName("suffix");
        extra.setJdbcType(Types.VARCHAR);
        List<ColumnMeta> columns = new ArrayList<>(meta.getColumns());
        columns.add(extra);
        meta.setColumns(columns);
        return meta;
    }

    private static Map<String, Object> rowWithSuffix(long id, String name) {
        Map<String, Object> row = row(id, name);
        row.put("suffix", "x");
        return row;
    }

    @Test
    void aProjectionRetryRunsSequentiallyWithoutReapplyingCleansingRules() throws Exception {
        String url = url();
        String[] names = namesOnDifferentWorkers();
        execute(url,
                "CREATE TABLE \"" + names[0] + "\" (id BIGINT PRIMARY KEY, name VARCHAR(64))",
                "CREATE TABLE \"" + names[1] + "\" (id BIGINT PRIMARY KEY, name VARCHAR(64))");
        AtomicInteger opens = new AtomicInteger();
        DatabaseConfig target = new DatabaseConfig();
        target.setType(DatabaseType.H2);
        SyncConfig config = new SyncConfig();
        for (String table : names) {
            com.qqmu.jync.dto.ColumnRule rule = new com.qqmu.jync.dto.ColumnRule();
            rule.setTable(table);
            rule.setColumn("name");
            rule.setType(com.qqmu.jync.dto.ColumnRuleType.STRIP_PREFIX);
            rule.setArg("aa_");
            config.getColumnRules().add(rule);
        }
        SyncContext ctx = SyncContext.builder()
                .config(config)
                .targetDialect(new GenericSqlDialect())
                .targetConfig(target)
                .targetType(DatabaseType.H2)
                .batchSize(500)
                .connectionProvider(c -> {
                    opens.incrementAndGet();
                    try {
                        return DriverManager.getConnection(url, "sa", "");
                    } catch (SQLException e) {
                        throw new RuntimeException(e);
                    }
                })
                .build();
        CdcTableBinding a = CdcTableBinding.of("src", names[0], metaWithSuffix(names[0]),
                names[0], null);
        CdcTableBinding b = CdcTableBinding.of("src", names[1], metaWithSuffix(names[1]),
                names[1], null);
        List<Map<String, Object>> rowsA = new ArrayList<>();
        List<Map<String, Object>> rowsB = new ArrayList<>();
        for (int i = 0; i < 40; i++) {
            rowsA.add(rowWithSuffix(i, "aa_pre_n" + i));
            rowsB.add(rowWithSuffix(100 + i, "aa_pre_n" + i));
        }
        CdcRuntimeStats stats = new CdcRuntimeStats();
        CdcTargetTransactionFactory factory = new CdcTargetTransactionFactory(stats, 30);
        factory.setParallelApply(true, 2);
        try (CdcTargetTransaction tx = factory.open(project(), ctx)) {
            tx.applyUpserts(a, rowsA);
            tx.applyUpserts(b, rowsB);
            tx.commit();
        } finally {
            factory.closeScoped();
        }
        assertThat(opens.get()).isGreaterThanOrEqualTo(2);
        assertThat(stats.getParallelApplyFallbacks()).isEqualTo(1L);
        assertThat(stats.getParallelApplyBatches()).isZero();
        assertThat(count(url, names[0])).isEqualTo(40);
        assertThat(count(url, names[1])).isEqualTo(40);
        try (Connection conn = DriverManager.getConnection(url, "sa", "");
             Statement st = conn.createStatement();
             ResultSet rs = st.executeQuery("SELECT name FROM " + names[0]
                     + " WHERE id = 0")) {
            assertThat(rs.next()).isTrue();
            // One strip leaves "pre_n0"; retrying the rule would also remove that prefix.
            assertThat(rs.getString(1)).isEqualTo("pre_n0");
        }
    }

    @Test
    void repeatedFallbacksPauseParallelAttemptsUntilCooldownExpires() throws Exception {
        String url = url();
        String[] names = namesOnDifferentWorkers();
        execute(url,
                "CREATE TABLE " + names[0] + " (id BIGINT PRIMARY KEY, name VARCHAR(64))",
                "CREATE TABLE " + names[1] + " (id BIGINT PRIMARY KEY, name VARCHAR(64))");
        AtomicInteger calls = new AtomicInteger();
        DatabaseConfig target = new DatabaseConfig();
        target.setType(DatabaseType.H2);
        SyncContext ctx = SyncContext.builder()
                .config(new SyncConfig())
                .targetDialect(new GenericSqlDialect())
                .targetConfig(target)
                .targetType(DatabaseType.H2)
                .batchSize(500)
                .connectionProvider(c -> {
                    int call = calls.incrementAndGet();
                    if (call == 2 || call == 5) {
                        throw new SQLException("Connection is not available, request timed out");
                    }
                    try {
                        return DriverManager.getConnection(url, "sa", "");
                    } catch (SQLException e) {
                        throw new RuntimeException(e);
                    }
                })
                .build();
        CdcTableBinding a = binding(names[0], names[0]);
        CdcTableBinding b = binding(names[1], names[1]);
        CdcRuntimeStats stats = new CdcRuntimeStats();
        CdcTargetTransactionFactory factory = new CdcTargetTransactionFactory(stats, 30);
        factory.setParallelApply(true, 2, 60_000L);
        try {
            for (int round = 0; round < 3; round++) {
                try (CdcTargetTransaction tx = factory.open(project(), ctx)) {
                    tx.applyUpserts(a, rows(40, 0));
                    tx.applyUpserts(b, rows(40, 100));
                    tx.commit();
                }
            }
        } finally {
            factory.closeScoped();
        }
        // Two transactions fall back (opening probe+fallback connections each = 3 opens),
        // the third enters cooldown and uses one connection directly (no failed attempt).
        assertThat(calls.get()).isEqualTo(7);
        assertThat(stats.getParallelApplyFallbacks()).isEqualTo(2L);
        assertThat(stats.getParallelApplyBatches()).isZero();
        assertThat(count(url, names[0])).isEqualTo(40);
        assertThat(count(url, names[1])).isEqualTo(40);
    }

}
