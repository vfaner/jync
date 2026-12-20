package com.qqmu.jync.service.cdc;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.atLeastOnce;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import java.util.Optional;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;

import com.github.shyiko.mysql.binlog.BinaryLogClient;
import com.qqmu.jync.config.SyncProperties;
import com.qqmu.jync.dto.SyncConfig;
import com.qqmu.jync.model.CdcPosition;
import com.qqmu.jync.model.Project;
import com.qqmu.jync.service.fanout.FanoutRuntime;
import com.qqmu.jync.service.fanout.FanoutRuntimeFactory;
import com.qqmu.jync.service.fanout.FanoutRuntimeRegistry;
import com.qqmu.jync.service.fanout.InMemoryEventTransport;
import com.qqmu.jync.service.sync.AutoSyncService;
import com.qqmu.jync.service.sync.SyncContext;
import com.qqmu.jync.service.sync.SyncStateWriter;
import com.qqmu.jync.service.task.SyncLockService;
import com.qqmu.jync.service.task.SyncTaskStore;

/**
 * The fan-out consumer must release its daemon lease even when it fails before a runtime
 * exists. Otherwise the lease is renewed forever and the per-project semaphore stays at
 * zero, wedging every later start on this node.
 */
class FanoutCdcConsumerLifecycleTest {

    @Test
    void aPreludeFailureStillClosesTheDaemonLock() throws Exception {
        SyncLockService.LockHandle lock = mock(SyncLockService.LockHandle.class);
        FanoutRuntimeFactory runtimes = mock(FanoutRuntimeFactory.class);
        when(runtimes.create(any(), any(), anyString(), any(), any()))
                .thenThrow(new IllegalStateException("metadata unavailable"));
        Project project = new Project();
        project.setId(9L);
        project.setName("fanout");

        FanoutCdcConsumer consumer = new FanoutCdcConsumer(project, lock,
                mock(SyncContext.class), mock(BinlogClientFactory.class),
                mock(CdcPositionStore.class), mock(CdcBaselineService.class),
                mock(SyncTaskStore.class), mock(CdcRuntimeStats.class),
                new SyncProperties(), runtimes, mock(FanoutRuntimeRegistry.class),
                mock(AutoSyncService.class), mock(SyncStateWriter.class));

        consumer.run();

        verify(lock).close();
    }

    @Test
    void aDeserializationFailureDropsTheStreamImmediatelyAndParksAfterRepeatedFailures()
            throws Exception {
        long projectId = 9L;
        Project project = new Project();
        project.setId(projectId);
        project.setName("fanout");
        SyncLockService.LockHandle lock = mock(SyncLockService.LockHandle.class);
        when(lock.renew()).thenReturn(true);
        SyncConfig config = new SyncConfig();
        config.getTables().add("orders");
        config.setObjectSelectionExplicit(true);
        SyncContext ctx = SyncContext.builder()
                .project(project).config(config).sourceSchema("app").build();
        CdcPositionStore positions = mock(CdcPositionStore.class);
        CdcPosition anchor = new CdcPosition();
        anchor.setProjectId(projectId);
        anchor.setBinlogFile("mysql-bin.000009");
        anchor.setBinlogPos(4L);
        anchor.setBaselineDone(true);
        when(positions.find(projectId)).thenReturn(Optional.of(anchor));

        FanoutRuntime runtime = mock(FanoutRuntime.class);
        when(runtime.transport()).thenReturn(new InMemoryEventTransport(16));
        FanoutRuntimeFactory runtimes = mock(FanoutRuntimeFactory.class);
        when(runtimes.create(any(), any(), anyString(), any(), any())).thenReturn(runtime);
        SyncTaskStore taskStore = mock(SyncTaskStore.class);
        SyncProperties props = new SyncProperties();
        props.getCdc().setReconnectBackoffMs(1L);
        props.getCdc().setReconnectBackoffMaxMs(1L);

        BinlogClientFactory factory = mock(BinlogClientFactory.class);
        AtomicBoolean connected = new AtomicBoolean();
        AtomicInteger connects = new AtomicInteger();
        BinaryLogClient client = mock(BinaryLogClient.class);
        AtomicReference<BinaryLogClient.LifecycleListener> lifecycle = new AtomicReference<>();
        doAnswer(inv -> {
            lifecycle.set(inv.getArgument(0));
            return null;
        }).when(client).registerLifecycleListener(any());
        when(client.isConnected()).thenAnswer(inv -> connected.get());
        doAnswer(inv -> {
            connected.set(false);
            return null;
        }).when(client).disconnect();
        doAnswer(inv -> {
            connects.incrementAndGet();
            connected.set(true);
            lifecycle.get().onConnect(client);
            // The connector swallows a decode failure and would continue to later events;
            // the consumer must disconnect from inside this callback.
            lifecycle.get().onEventDeserializationFailure(client,
                    new RuntimeException("unsupported binlog row"));
            return null;
        }).when(client).connect(anyLong());
        when(factory.createClient(any(), anyLong(), any())).thenReturn(client);
        // Inject the mock factory through the same constructor surface as production.
        FanoutCdcConsumer running = new FanoutCdcConsumer(project, lock, ctx, factory,
                positions, mock(CdcBaselineService.class), taskStore,
                mock(CdcRuntimeStats.class), props, runtimes,
                mock(FanoutRuntimeRegistry.class), mock(AutoSyncService.class),
                mock(SyncStateWriter.class));

        Thread thread = new Thread(running, "fanout-decode-failure");
        thread.start();
        thread.join(10_000);

        assertThat(thread.isAlive()).isFalse();
        assertThat(connects.get()).isEqualTo(6);
        verify(client, atLeastOnce()).disconnect();
        ArgumentCaptor<String> detail = ArgumentCaptor.forClass(String.class);
        verify(taskStore).recordCdcFailure(eq(projectId), detail.capture());
        assertThat(detail.getValue()).startsWith("DESERIALIZATION_STRIKE_OUT:")
                .contains("unsupported binlog row");
    }

    @Test
    void aNewTableDdlMovesTheSharedAnchorPastItsNextPosition() {
        SyncLockService.LockHandle lock = mock(SyncLockService.LockHandle.class);
        CdcPositionStore positions = mock(CdcPositionStore.class);
        Project project = new Project();
        project.setId(9L);
        project.setName("fanout");
        FanoutCdcConsumer consumer = new FanoutCdcConsumer(project, lock,
                mock(SyncContext.class), mock(BinlogClientFactory.class), positions,
                mock(CdcBaselineService.class), mock(SyncTaskStore.class),
                mock(CdcRuntimeStats.class), new SyncProperties(),
                mock(FanoutRuntimeFactory.class), mock(FanoutRuntimeRegistry.class),
                mock(AutoSyncService.class), mock(SyncStateWriter.class));
        BinaryLogClient client = mock(BinaryLogClient.class);
        when(client.getGtidSet()).thenReturn("gtid-set");

        consumer.advancePastNewTable("mysql-bin.000001", 123L, client);

        verify(positions).advance(9L, "mysql-bin.000001", 123L, "gtid-set");
    }
}
