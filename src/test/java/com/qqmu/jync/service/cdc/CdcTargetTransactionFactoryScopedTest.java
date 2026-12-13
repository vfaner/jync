package com.qqmu.jync.service.cdc;

import static org.assertj.core.api.Assertions.assertThat;

import java.sql.Connection;
import java.sql.DriverManager;
import java.util.concurrent.atomic.AtomicInteger;

import org.junit.jupiter.api.Test;

import com.qqmu.jync.dto.SyncConfig;
import com.qqmu.jync.model.DatabaseConfig;
import com.qqmu.jync.model.DatabaseType;
import com.qqmu.jync.model.Project;
import com.qqmu.jync.model.SyncTargetKind;
import com.qqmu.jync.service.sync.SyncContext;

/**
 * Opt-in run-scoped target connection: every source transaction borrows the same handle,
 * commits on its own, and the manager's close releases it. Default mode keeps borrowing a
 * connection per transaction (the existing behavior).
 */
class CdcTargetTransactionFactoryScopedTest {

    private static Project project() {
        Project project = new Project();
        project.setId(1L);
        project.setTargetKind(SyncTargetKind.JDBC);
        return project;
    }

    @Test
    void scopedModeReusesOneConnectionAndCloseReleasesIt() throws Exception {
        AtomicInteger opens = new AtomicInteger();
        Connection[] opened = new Connection[1];
        DataSourceHolder holder = new DataSourceHolder();
        SyncContext ctx = context(() -> {
            opens.incrementAndGet();
            try {
                opened[0] = DriverManager.getConnection(
                        "jdbc:h2:mem:cdc_scoped;DB_CLOSE_DELAY=-1", "sa", "");
                return opened[0];
            } catch (Exception e) {
                throw new RuntimeException(e);
            }
        });

        CdcTargetTransactionFactory factory =
                new CdcTargetTransactionFactory(new CdcRuntimeStats(), 30);
        factory.setScopedConnection(true);
        try {
            for (int i = 0; i < 3; i++) {
                try (CdcTargetTransaction tx = factory.open(project(), ctx)) {
                    tx.commit();                    // one target commit per source transaction
                }
            }
            assertThat(opens).hasValue(1);
            assertThat(opened[0].isClosed()).isFalse();
        } finally {
            factory.closeScoped();
        }
        assertThat(opened[0].isClosed()).isTrue();
    }

    @Test
    void defaultModeStillBorrowsPerTransaction() throws Exception {
        AtomicInteger opens = new AtomicInteger();
        SyncContext ctx = context(() -> {
            opens.incrementAndGet();
            try {
                return DriverManager.getConnection(
                        "jdbc:h2:mem:cdc_per_tx;DB_CLOSE_DELAY=-1", "sa", "");
            } catch (Exception e) {
                throw new RuntimeException(e);
            }
        });
        CdcTargetTransactionFactory factory =
                new CdcTargetTransactionFactory(new CdcRuntimeStats(), 30);
        for (int i = 0; i < 2; i++) {
            try (CdcTargetTransaction tx = factory.open(project(), ctx)) {
                tx.commit();
            }
        }
        assertThat(opens).hasValue(2);
        factory.closeScoped();                      // no-op in the default mode
    }

    private static SyncContext context(java.util.function.Supplier<Connection> provider) {
        DatabaseConfig target = new DatabaseConfig();
        target.setType(DatabaseType.H2);
        return SyncContext.builder()
                .config(new SyncConfig())
                .targetConfig(target)
                .targetType(DatabaseType.H2)
                .connectionProvider(cfg -> provider.get())
                .build();
    }

    private static final class DataSourceHolder {
    }
}
