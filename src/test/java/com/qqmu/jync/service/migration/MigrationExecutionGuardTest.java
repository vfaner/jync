package com.qqmu.jync.service.migration;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import org.junit.jupiter.api.Test;

import com.qqmu.jync.service.etl.EtlExecutionGuard;

class MigrationExecutionGuardTest {

    // The no-arg shared guard is in-process only (no lease store), which keeps these unit
    // tests on the local-slot semantics; the cluster cases below mock the shared guard.
    private final MigrationExecutionGuard guard =
            new MigrationExecutionGuard(new EtlExecutionGuard());

    @Test
    void oneTaskCannotBeAcquiredTwiceUntilItIsReleased() {
        assertThat(guard.tryAcquire(9L)).isTrue();
        assertThat(guard.tryAcquire(9L)).isFalse();
        assertThat(guard.isRunning(9L)).isTrue();

        guard.release(9L);

        assertThat(guard.isRunning(9L)).isFalse();
        assertThat(guard.tryAcquire(9L)).isTrue();
    }

    @Test
    void cancellingOneTaskLeavesOtherRunsAlone() {
        guard.tryAcquire(1L);
        guard.tryAcquire(2L);

        guard.cancel(1L);

        assertThat(guard.cancellation(1L).isCancelled()).isTrue();
        assertThat(guard.cancellation(2L).isCancelled()).isFalse();
    }

    @Test
    void aNewAcquisitionAfterACancelIsNotAlreadyCancelled() {
        guard.tryAcquire(1L);
        guard.cancel(1L);
        guard.release(1L);

        guard.tryAcquire(1L);

        assertThat(guard.cancellation(1L).isCancelled()).isFalse();
    }

    @Test
    void cancellingATaskThatIsNotRunningIsANoOp() {
        guard.cancel(99L);

        assertThat(guard.isRunning(99L)).isFalse();
    }

    @Test
    void aLeaseHeldByAnotherNodeRefusesTheSlotAndLeavesNoLocalToken() {
        EtlExecutionGuard leases = mock(EtlExecutionGuard.class);
        when(leases.tryAcquire("migration:9")).thenReturn(false);
        MigrationExecutionGuard guarded = new MigrationExecutionGuard(leases);

        assertThat(guarded.tryAcquire(9L)).isFalse();
        // The local slot must be given back, or a later attempt would be refused in-process
        // even after the other node finished.
        assertThat(guarded.cancellation(9L)).isNull();
    }

    @Test
    void aLiveLeaseOnAnotherNodeCountsAsRunning() {
        EtlExecutionGuard leases = mock(EtlExecutionGuard.class);
        when(leases.isLeased("migration:9")).thenReturn(true);
        MigrationExecutionGuard guarded = new MigrationExecutionGuard(leases);

        assertThat(guarded.isRunning(9L)).isTrue();
    }

    @Test
    void acquireAndReleaseGoThroughTheSharedLease() {
        EtlExecutionGuard leases = mock(EtlExecutionGuard.class);
        when(leases.tryAcquire("migration:9")).thenReturn(true);
        MigrationExecutionGuard guarded = new MigrationExecutionGuard(leases);

        assertThat(guarded.tryAcquire(9L)).isTrue();

        guarded.release(9L);

        verify(leases).release("migration:9");
        assertThat(guarded.isRunning(9L)).isFalse();
    }

    @Test
    void aFailedAcquireNeverReleasesSomebodyElsesLease() {
        EtlExecutionGuard leases = mock(EtlExecutionGuard.class);
        when(leases.tryAcquire("migration:9")).thenReturn(false);
        MigrationExecutionGuard guarded = new MigrationExecutionGuard(leases);

        guarded.tryAcquire(9L);

        verify(leases, never()).release(org.mockito.ArgumentMatchers.anyString());
        verify(leases, never()).release(anyLong());
    }
}
