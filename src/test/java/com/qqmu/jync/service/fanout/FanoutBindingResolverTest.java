package com.qqmu.jync.service.fanout;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import java.sql.SQLException;
import java.sql.Types;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;

import org.junit.jupiter.api.Test;

import com.qqmu.jync.dto.SyncConfig;
import com.qqmu.jync.dto.meta.ColumnMeta;
import com.qqmu.jync.dto.meta.TableMeta;
import com.qqmu.jync.service.cdc.CdcTableBinding;
import com.qqmu.jync.service.metadata.MetadataReader;
import com.qqmu.jync.service.sync.SyncContext;

/**
 * Every fan-out target shares one source connection for catalog reads. JDBC connections are
 * not thread-safe — SQL Server's driver corrupts its TDS stream when two workers read metadata
 * at once — so the resolver must serialize those reads. A failed read must also stay
 * uncached: one driver hiccup must not mark a table unsyncable for the whole run.
 */
class FanoutBindingResolverTest {

    private static TableMeta keyed(String name) {
        TableMeta meta = new TableMeta();
        meta.setName(name);
        ColumnMeta id = new ColumnMeta();
        id.setName("id");
        id.setJdbcType(Types.BIGINT);
        id.setPrimaryKey(true);
        meta.getColumns().add(id);
        meta.getPrimaryKeys().add("id");
        return meta;
    }

    private static SyncContext readerCtx(MetadataReader reader) {
        return SyncContext.builder()
                .config(new SyncConfig())
                .sourceSchema("dbo")
                .sourceReader(reader)
                .connectionProvider(config -> null)
                .build();
    }

    private static MetadataReader answering(
            org.mockito.stubbing.Answer<TableMeta> answer) throws SQLException {
        MetadataReader reader = mock(MetadataReader.class);
        when(reader.readTable(any(), any(), any())).thenAnswer(answer);
        return reader;
    }

    @Test
    void concurrentTargetsNeverReadTheSharedConnectionAtTheSameTime() throws Exception {
        AtomicBoolean inUse = new AtomicBoolean();
        AtomicInteger overlaps = new AtomicInteger();
        MetadataReader reader = answering(invocation -> {
            if (!inUse.compareAndSet(false, true)) {
                overlaps.incrementAndGet();
                throw new SQLException("concurrent metadata read");
            }
            try {
                Thread.sleep(15L);
                return keyed(invocation.getArgument(2));
            } finally {
                inUse.set(false);
            }
        });
        FanoutBindingResolver resolver = new FanoutBindingResolver(readerCtx(reader));

        int threads = 6;
        CountDownLatch start = new CountDownLatch(1);
        List<Thread> workers = new ArrayList<>();
        List<CdcTableBinding> seen = new java.util.concurrent.CopyOnWriteArrayList<>();
        for (int i = 0; i < threads; i++) {
            String table = "t" + i;
            Thread worker = new Thread(() -> {
                try {
                    start.await(5, TimeUnit.SECONDS);
                    seen.add(resolver.resolve("dbo", table));
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                }
            });
            workers.add(worker);
            worker.start();
        }
        start.countDown();
        for (Thread worker : workers) {
            worker.join(5_000L);
        }

        assertThat(overlaps.get()).isZero();
        assertThat(seen).hasSize(threads).doesNotContainNull();
    }

    @Test
    void aCaseMismatchedMySqlTableNameIsResolvedFromInformationSchema() throws Exception {
        MetadataReader reader = mock(MetadataReader.class);
        when(reader.readTable(any(), any(), org.mockito.ArgumentMatchers.eq("orders")))
                .thenReturn(null);
        when(reader.readTable(any(), any(), org.mockito.ArgumentMatchers.eq("ORDERS")))
                .thenAnswer(invocation -> keyed("ORDERS"));
        java.sql.Connection conn = mock(java.sql.Connection.class);
        java.sql.PreparedStatement ps = mock(java.sql.PreparedStatement.class);
        java.sql.ResultSet rs = mock(java.sql.ResultSet.class);
        when(conn.prepareStatement(org.mockito.ArgumentMatchers.contains(
                "information_schema.TABLES"))).thenReturn(ps);
        when(ps.executeQuery()).thenReturn(rs);
        when(rs.next()).thenReturn(true, false);
        when(rs.getString(1)).thenReturn("ORDERS");
        com.qqmu.jync.model.DatabaseConfig source = new com.qqmu.jync.model.DatabaseConfig();
        source.setType(com.qqmu.jync.model.DatabaseType.MYSQL);
        SyncContext ctx = SyncContext.builder()
                .config(new SyncConfig())
                .sourceConfig(source)
                .sourceSchema("dbo")
                .sourceReader(reader)
                .connectionProvider(config -> conn)
                .build();
        FanoutBindingResolver resolver = new FanoutBindingResolver(ctx);

        CdcTableBinding binding = resolver.resolve("dbo", "orders");

        assertThat(binding).isNotNull();
        assertThat(binding.getTable()).isEqualTo("ORDERS");
    }

    @Test
    void aFailedReadIsRetriedInsteadOfCachedAsUnsyncable() throws Exception {
        AtomicInteger calls = new AtomicInteger();
        MetadataReader reader = answering(invocation -> {
            if (calls.getAndIncrement() == 0) {
                throw new SQLException("driver hiccup");
            }
            return keyed(invocation.getArgument(2));
        });
        FanoutBindingResolver resolver = new FanoutBindingResolver(readerCtx(reader));

        assertThatThrownBy(() -> resolver.resolve("dbo", "orders"))
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("unavailable");
        assertThat(resolver.resolve("dbo", "orders")).isNotNull();
    }
}
