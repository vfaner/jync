package com.qqmu.jync.service.etl;

import static org.assertj.core.api.Assertions.assertThat;

import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;

import org.junit.jupiter.api.Test;

class EtlBatchConcurrencyGateTest {

    @Test
    void failureHalvesTheLimitAndSuccessesRestoreItOneAtATime() throws Exception {
        EtlBatchConcurrencyGate gate = new EtlBatchConcurrencyGate(4);
        assertThat(gate.limit()).isEqualTo(4);

        gate.acquire();
        gate.acquire();
        gate.release(true);
        assertThat(gate.limit()).isEqualTo(2);
        gate.release(null);

        gate.acquire();
        gate.acquire();
        gate.release(true);
        assertThat(gate.limit()).isEqualTo(1);
        gate.release(null);

        // Two consecutive successes raise the limit back by one; a failure resets the run.
        gate.acquire();
        gate.release(false);
        assertThat(gate.limit()).isEqualTo(1);
        gate.release(false);
        assertThat(gate.limit()).isEqualTo(2);
        gate.release(false);
        assertThat(gate.limit()).isEqualTo(2);
        gate.release(false);
        assertThat(gate.limit()).isEqualTo(3);
        gate.release(true);
        assertThat(gate.limit()).isEqualTo(1);
    }

    @Test
    void acquireBlocksWhileTheReducedLimitIsFull() throws Exception {
        EtlBatchConcurrencyGate gate = new EtlBatchConcurrencyGate(2);
        gate.acquire();
        gate.acquire();
        gate.release(true); // limit 1, one active still held
        AtomicBoolean entered = new AtomicBoolean();
        CountDownLatch acquired = new CountDownLatch(1);
        Thread waiter = new Thread(() -> {
            try {
                gate.acquire();
                entered.set(true);
                acquired.countDown();
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
        });
        waiter.start();
        assertThat(acquired.await(150, TimeUnit.MILLISECONDS)).isFalse();
        assertThat(entered).isFalse();

        gate.release(null);
        assertThat(acquired.await(2, TimeUnit.SECONDS)).isTrue();
        assertThat(entered).isTrue();
        gate.release(null);
        waiter.join(2_000L);
    }
}
