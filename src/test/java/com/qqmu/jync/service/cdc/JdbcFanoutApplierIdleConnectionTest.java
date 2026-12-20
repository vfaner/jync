package com.qqmu.jync.service.cdc;

import static org.assertj.core.api.Assertions.assertThat;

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
import java.util.Map;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;

import org.junit.jupiter.api.Test;

import com.qqmu.jync.dto.SyncConfig;
import com.qqmu.jync.dto.meta.ColumnMeta;
import com.qqmu.jync.dto.meta.TableMeta;
import com.qqmu.jync.model.DatabaseConfig;
import com.qqmu.jync.model.DatabaseType;
import com.qqmu.jync.service.converter.GenericSqlDialect;
import com.qqmu.jync.service.fanout.ChangeEvent;
import com.qqmu.jync.service.sync.SyncContext;

class JdbcFanoutApplierIdleConnectionTest {

    @Test
    void anIdleDeadFanoutConnectionIsReplacedBeforeTheNextTransaction() throws Exception {
        CdcConnectionLiveness.setIdleProbeMsForTest(0L);
        String url = "jdbc:h2:mem:fanout_idle_conn;DB_CLOSE_DELAY=-1"
                + ";CASE_INSENSITIVE_IDENTIFIERS=TRUE";
        try (Connection conn = DriverManager.getConnection(url, "sa", "");
             Statement st = conn.createStatement()) {
            st.execute("DROP TABLE IF EXISTS orders_dst");
            st.execute("CREATE TABLE orders_dst (id BIGINT PRIMARY KEY, name VARCHAR(64))");
        }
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
                        return reals.size() == 1 ? staleProxy(real, dead) : real;
                    } catch (SQLException e) {
                        throw new RuntimeException(e);
                    }
                })
                .build();
        CdcTableBinding binding = binding();
        JdbcFanoutApplier applier = new JdbcFanoutApplier(ctx, new CdcRuntimeStats(),
                (schema, table) -> "app".equals(schema) && "orders".equals(table)
                        ? binding : null);
        try {
            applier.applyTransaction("tx-1", "binlog:1",
                    List.of(rowEvent(1L, "one")));
            dead.set(true);
            reals.get(0).close();
            applier.applyTransaction("tx-2", "binlog:2",
                    List.of(rowEvent(2L, "two")));
            assertThat(opens).hasValue(2);
        } finally {
            applier.close();
            CdcConnectionLiveness.clearIdleProbeForTest();
        }
        assertThat(rowCount(url)).isEqualTo(2);
    }

    private static ChangeEvent rowEvent(long id, String name) {
        Map<String, Object> row = new LinkedHashMap<>();
        row.put("id", id);
        row.put("name", name);
        return ChangeEvent.row("binlog:" + id, "tx-" + id, "app", "orders",
                ChangeEvent.ChangeOperation.UPSERT, row, null, 1L);
    }

    private static int rowCount(String url) throws SQLException {
        try (Connection conn = DriverManager.getConnection(url, "sa", "");
             Statement st = conn.createStatement();
             ResultSet rs = st.executeQuery("SELECT COUNT(*) FROM orders_dst")) {
            rs.next();
            return rs.getInt(1);
        }
    }

    private static CdcTableBinding binding() {
        TableMeta meta = new TableMeta();
        meta.setName("orders");
        ColumnMeta id = new ColumnMeta();
        id.setName("id");
        id.setJdbcType(Types.BIGINT);
        id.setPrimaryKey(true);
        ColumnMeta name = new ColumnMeta();
        name.setName("name");
        name.setJdbcType(Types.VARCHAR);
        meta.getColumns().add(id);
        meta.getColumns().add(name);
        meta.getPrimaryKeys().add("id");
        return CdcTableBinding.of("app", "orders", meta, "orders_dst", null);
    }

    private static Connection staleProxy(Connection real, AtomicBoolean dead) {
        return (Connection) Proxy.newProxyInstance(
                JdbcFanoutApplierIdleConnectionTest.class.getClassLoader(),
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
}
