package com.qqmu.jync.service.cdc;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.util.Map;

import org.junit.jupiter.api.Test;

import com.qqmu.jync.config.SyncProperties;

class CdcBudgetEscalationTest {

    private static final long MIB = 1024L * 1024L;
    private static final long GIB = 1024L * MIB;

    /** Movable heap readings: free heap is what the raise must fit into. */
    private static final class FakeHeap implements CdcBudgetEscalation.HeapProbe {
        long max = 4 * GIB;
        long used = 1 * GIB;

        @Override
        public long maxMemory() {
            return max;
        }

        @Override
        public long usedMemory() {
            return used;
        }
    }

    private static SyncProperties properties(long rows, long bytes) {
        SyncProperties properties = new SyncProperties();
        properties.getCdc().setMaxTransactionRows(rows);
        properties.getCdc().setMaxTransactionBytes(bytes);
        return properties;
    }

    private static CdcTransactionBudget.CdcTransactionTooLargeException trip(
            long rows, long bytes, long maxRows, long maxBytes) {
        return new CdcTransactionBudget.CdcTransactionTooLargeException(
                rows, bytes, maxRows, maxBytes, 0L);
    }

    @Test
    void aByteTripKeepsTheRowLimitWhenTheObservedRowsAreFarBelowIt() {
        FakeHeap heap = new FakeHeap();
        heap.max = 8 * GIB;
        heap.used = 1 * GIB;
        SyncProperties props = properties(1_000_000, 512 * MIB);
        CdcBudgetEscalation escalation = new CdcBudgetEscalation(heap);

        String note = escalation.escalate(1L,
                trip(454_889, 1_017_119_318L, 1_000_000, 512 * MIB), props);

        assertThat(note).isNotNull()
                .contains("raised to 1073741824 bytes (escalation 1/2");
        Map<String, Object> status = escalation.statusFor(1L, props);
        assertThat(status.get("effectiveRows")).isEqualTo(1_000_000L);
        assertThat(status.get("effectiveBytes")).isEqualTo(1024 * MIB);
    }

    @Test
    void aByteTripAlsoRaisesRowsWhenTheByteTargetNeedsMoreRows() {
        FakeHeap heap = new FakeHeap();
        heap.max = 8 * GIB;
        heap.used = 1 * GIB;
        SyncProperties props = properties(500_000, 1024 * MIB);
        CdcBudgetEscalation escalation = new CdcBudgetEscalation(heap);

        String note = escalation.escalate(1L,
                trip(450_000, 1024 * MIB + 1, 500_000, 1024 * MIB), props);

        assertThat(note).isNotNull().contains(" rows").contains(" bytes");
        Map<String, Object> status = escalation.statusFor(1L, props);
        assertThat((Long) status.get("effectiveRows")).isGreaterThan(500_000L)
                .isLessThanOrEqualTo(1_000_000L);
        assertThat(status.get("effectiveBytes")).isEqualTo(2048 * MIB);
    }

    @Test
    void aRowTripAlsoRaisesBytesWhenTheNewRowTargetNeedsMoreBytes() {
        FakeHeap heap = new FakeHeap();
        heap.max = 8 * GIB;
        heap.used = 1 * GIB;
        SyncProperties props = properties(100_000, 100 * MIB);
        CdcBudgetEscalation escalation = new CdcBudgetEscalation(heap);

        String note = escalation.escalate(1L,
                trip(100_001, 80 * MIB, 100_000, 100 * MIB), props);

        assertThat(note).isNotNull().contains("200000 rows").contains(" bytes");
        Map<String, Object> status = escalation.statusFor(1L, props);
        assertThat(status.get("effectiveRows")).isEqualTo(200_000L);
        assertThat((Long) status.get("effectiveBytes")).isGreaterThan(100 * MIB);
    }

    @Test
    void theAutoRaiseHeapShareIsConfigurableWithinBounds() {
        FakeHeap heap = new FakeHeap();
        heap.max = 1 * GIB;
        heap.used = 100 * MIB;
        SyncProperties props = properties(1_000_000, 256 * MIB);
        CdcBudgetEscalation escalation = new CdcBudgetEscalation(heap);

        // Default 25% = 256 MiB: the configured 256 MiB limit is already at the cap.
        assertThat(escalation.escalate(1L,
                trip(10, 300 * MIB, 1_000_000, 256 * MIB), props)).isNull();

        props.getCdc().setAutoEscalateMaxHeapPercent(40);
        assertThat(escalation.escalate(1L,
                trip(10, 300 * MIB, 1_000_000, 256 * MIB), props)).isNotNull();
        Map<String, Object> status = escalation.statusFor(1L, props);
        assertThat(status.get("autoEscalateMaxHeapPercent")).isEqualTo(40);
        assertThat(status.get("heapCapBytes")).isEqualTo(1 * GIB * 40 / 100);
        assertThat(status.get("restartResets")).isEqualTo(true);
        assertThat((Long) status.get("effectiveBytes")).isGreaterThan(256 * MIB);
    }

    @Test
    void aRowTripDoublesTheRowsAndReportsTheRaise() {
        SyncProperties props = properties(100_000, 512 * MIB);
        CdcBudgetEscalation escalation = new CdcBudgetEscalation(new FakeHeap());

        String note = escalation.escalate(1L, trip(100_001, 4_000_000, 100_000, 512 * MIB), props);

        assertThat(note).contains("200000 rows").contains("escalation 1/2");
        Map<String, Object> status = escalation.statusFor(1L, props);
        assertThat(status.get("effectiveRows")).isEqualTo(200_000L);
        assertThat(status.get("configuredBytes")).isEqualTo(512 * MIB);
        assertThat(status.get("effectiveBytes")).isEqualTo(512 * MIB);
        assertThat(status.get("raised")).isEqualTo(true);
        assertThat(status.get("heapCapBytes")).isEqualTo(1 * GIB);
        assertThat(status.get("restartResets")).isEqualTo(true);
    }

    @Test
    void aByteTripDoublesTheBytesWithinTheRaises() {
        FakeHeap heap = new FakeHeap();
        heap.max = 8 * GIB;
        SyncProperties props = properties(1_000_000, 512 * MIB);
        CdcBudgetEscalation escalation = new CdcBudgetEscalation(heap);

        String note = escalation.escalate(1L,
                trip(10, 537 * MIB, 1_000_000, 512 * MIB), props);

        assertThat(note).isNotNull();
        assertThat(escalation.statusFor(1L, props).get("effectiveBytes"))
                .isEqualTo(2 * 512 * MIB);
    }

    @Test
    void theRaiseNeverExceedsTheConfiguredCeiling() {
        SyncProperties props = properties(100_000, 0);
        CdcBudgetEscalation escalation = new CdcBudgetEscalation(new FakeHeap());

        assertThat(escalation.escalate(1L, trip(100_001, 1_000_000, 100_000, 0), props))
                .isNotNull();
        assertThat(escalation.escalate(1L, trip(200_001, 1_000_000, 200_000, 0), props))
                .isNotNull();
        assertThat(escalation.statusFor(1L, props).get("effectiveRows")).isEqualTo(400_000L);

        // A third trip under the same transaction budget stays put: this is the park path.
        assertThat(escalation.escalate(1L, trip(400_001, 1_000_000, 400_000, 0), props))
                .isNull();
    }

    @Test
    void theRaiseNeverTakesMoreThanAQuarterOfTheHeap() {
        FakeHeap heap = new FakeHeap();
        heap.max = 1 * GIB;                     // quarter = 256 MiB
        SyncProperties props = properties(1_000_000, 512 * MIB);
        CdcBudgetEscalation escalation = new CdcBudgetEscalation(heap);

        assertThat(escalation.escalate(1L,
                trip(10, 537 * MIB, 1_000_000, 512 * MIB), props)).isNull();
    }

    @Test
    void aTightHeapRefusesTheRaiseEvenWhenTheRowsWouldFit() {
        FakeHeap heap = new FakeHeap();
        heap.used = heap.max - 20 * MIB;        // less than the reserve
        SyncProperties props = properties(100_000, 512 * MIB);
        CdcBudgetEscalation escalation = new CdcBudgetEscalation(heap);

        assertThat(escalation.escalate(1L,
                trip(100_001, 4_000_000, 100_000, 512 * MIB), props)).isNull();
    }

    /**
     * The byte estimate underprices real heap cost; the trip measured 3x, so the raise
     * must demand 3x the headroom — the same trip with no measurement fits easily.
     */
    @Test
    void theObservedHeapGrowthScalesTheHeadroomTheRaiseNeeds() {
        FakeHeap heap = new FakeHeap();
        heap.max = 1 * GIB;
        heap.used = 700 * MIB;                  // 324 MiB free
        SyncProperties props = properties(100_000, 0);
        CdcBudgetEscalation escalation = new CdcBudgetEscalation(heap);

        CdcTransactionBudget.CdcTransactionTooLargeException measured =
                new CdcTransactionBudget.CdcTransactionTooLargeException(
                        100_001, 100_000_000, 100_000, 0, 300_000_000L);
        CdcTransactionBudget.CdcTransactionTooLargeException estimateOnly =
                new CdcTransactionBudget.CdcTransactionTooLargeException(
                        100_001, 100_000_000, 100_000, 0, 0L);

        assertThat(escalation.escalate(1L, measured, props)).isNull();
        assertThat(escalation.escalate(1L, estimateOnly, props)).isNotNull();
    }

    @Test
    void noSuccessYetButTwoAttemptsIsTheEnd() {
        SyncProperties props = properties(100_000, 512 * MIB);
        CdcBudgetEscalation escalation = new CdcBudgetEscalation(new FakeHeap());

        assertThat(escalation.escalate(1L, trip(100_001, 1, 100_000, 512 * MIB), props))
                .isNotNull();
        assertThat(escalation.escalate(1L, trip(200_001, 1, 200_000, 512 * MIB), props))
                .isNotNull();
        assertThat(escalation.statusFor(1L, props).get("escalations")).isEqualTo(2);
        assertThat(escalation.escalate(1L, trip(400_001, 1, 400_000, 512 * MIB), props))
                .isNull();
    }

    @Test
    void aCommittedTransactionRefillsTheAllowanceAndKeepsTheRaise() {
        SyncProperties props = properties(100_000, 512 * MIB);
        CdcBudgetEscalation escalation = new CdcBudgetEscalation(new FakeHeap());
        escalation.escalate(1L, trip(100_001, 1, 100_000, 512 * MIB), props);

        escalation.committed(1L);

        assertThat(escalation.statusFor(1L, props).get("escalations")).isEqualTo(0);
        assertThat(escalation.statusFor(1L, props).get("effectiveRows")).isEqualTo(200_000L);
        // The next trip may raise from the kept limit, not from the configured one.
        assertThat(escalation.escalate(1L, trip(200_001, 1, 200_000, 512 * MIB), props))
                .isNotNull();
        assertThat(escalation.statusFor(1L, props).get("effectiveRows")).isEqualTo(400_000L);
    }

    @Test
    void clearingRestoresTheConfiguredLimits() {
        SyncProperties props = properties(100_000, 512 * MIB);
        CdcBudgetEscalation escalation = new CdcBudgetEscalation(new FakeHeap());
        escalation.escalate(1L, trip(100_001, 1, 100_000, 512 * MIB), props);

        escalation.clear(1L);

        Map<String, Object> status = escalation.statusFor(1L, props);
        assertThat(status.get("effectiveRows")).isEqualTo(100_000L);
        assertThat(status.get("raised")).isEqualTo(false);
    }

    @Test
    void disablingTheSwitchRefusesEveryRaise() {
        SyncProperties props = properties(100_000, 512 * MIB);
        props.getCdc().setAutoEscalateTooLarge(false);
        CdcBudgetEscalation escalation = new CdcBudgetEscalation(new FakeHeap());

        assertThat(escalation.escalate(1L,
                trip(100_001, 1, 100_000, 512 * MIB), props)).isNull();
    }

    /**
     * The configured limits travel with every call: a hand-built consumer must keep its own
     * thresholds even while a Spring context has installed the component for other tests.
     */
    @Test
    void aHandBuiltBudgetUsesTheCallersPropertiesNotTheInstalledOnes() {
        SyncProperties callerProps = properties(2, 0);
        CdcBudgetEscalation previous = CdcBudgetEscalation.installed();
        CdcBudgetEscalation.installForTest(new CdcBudgetEscalation(new FakeHeap()));
        try {
            CdcTransactionBudget budget =
                    CdcBudgetEscalation.budgetFor(99L, callerProps);
            budget.add(row("id", 1));
            budget.add(row("id", 2));
            assertThatThrownBy(() -> budget.add(row("id", 3)))
                    .isInstanceOf(CdcTransactionBudget.CdcTransactionTooLargeException.class);
        } finally {
            CdcBudgetEscalation.installForTest(previous);
        }
    }

    @Test
    void theStaticHelpersStayInertWithoutAnInstalledComponent() {
        // Restore whatever a Spring-run test left installed: the static slot is
        // process-wide, and clearing it for good would change later tests' behaviour.
        SyncProperties props = properties(10, 10);
        CdcBudgetEscalation previous = CdcBudgetEscalation.installed();
        CdcBudgetEscalation.installForTest(null);
        try {
            assertThat(CdcBudgetEscalation.escalateIfTooLarge(
                    1L, trip(10, 1, 1, 1), props)).isNull();
            assertThat(CdcBudgetEscalation.budgetFor(1L, props)).isNotNull();
        } finally {
            CdcBudgetEscalation.installForTest(previous);
        }
    }

    @Test
    void theStaticHelperEscalatesThroughTheInstalledComponent() {
        SyncProperties props = properties(100_000, 512 * MIB);
        CdcBudgetEscalation previous = CdcBudgetEscalation.installed();
        CdcBudgetEscalation.installForTest(new CdcBudgetEscalation(new FakeHeap()));
        try {
            assertThat(CdcBudgetEscalation.escalateIfTooLarge(
                    1L, trip(100_001, 1, 100_000, 512 * MIB), props)).isNotNull();
        } finally {
            CdcBudgetEscalation.installForTest(previous);
        }
    }

    private static java.util.Map<String, Object> row(Object... keyValues) {
        java.util.Map<String, Object> row = new java.util.LinkedHashMap<>();
        for (int i = 0; i < keyValues.length; i += 2) {
            row.put((String) keyValues[i], keyValues[i + 1]);
        }
        return row;
    }
}
