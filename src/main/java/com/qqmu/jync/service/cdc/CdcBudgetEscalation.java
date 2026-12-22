package com.qqmu.jync.service.cdc;

import java.util.LinkedHashMap;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;

import org.springframework.stereotype.Component;

import com.qqmu.jync.config.SyncProperties;

import jakarta.annotation.PostConstruct;
import jakarta.annotation.PreDestroy;
import lombok.extern.slf4j.Slf4j;

/**
 * Raises a project's transaction-buffer limit when it trips, so a legitimately large source
 * transaction is not parked on a limit the JVM could actually afford.
 *
 * <p>{@link CdcTransactionBudget} parks the project on a trip because replaying the same
 * transaction under the same limit fails the same way. That verdict is right for a
 * transaction the heap cannot hold and wrong for one the heap can: the reported failure is
 * then an operator problem (raise {@code sync.cdc.max-transaction-rows} / {@code -bytes})
 * that the process can solve itself. This component turns the trip into a bounded retry:
 *
 * <ul>
 *   <li>the limit is doubled, but never past {@code min(4x configured, 25% of max heap)} —
 *       the operator keeps control of the ceiling and a small heap cannot be talked into
 *       an OOM;
 *   <li>the trip must be able to afford the extra rows: the free heap has to cover twice
 *       the additional estimate, measured against the heap growth the buffer actually
 *       produced (see {@link CdcTransactionBudget}), so the rough byte estimate alone
 *       cannot green-light a replay;
 *   <li>at most two escalations per transaction without a successful commit in between;
 *       the third trip parks the project with the usual verdict;
 *   <li>the raised limit is kept after a successful commit (the project has proven it
 *       needs the room), while the escalation allowance refills so a later, larger
 *       transaction gets its own two steps.
 * </ul>
 *
 * <p>Replay is safe for the same reason parking was: the tripped transaction is applied as
 * one target commit or not at all, and the position is only persisted after the commit, so
 * the consumer reconnects and re-reads the very same transaction under the new limit.
 *
 * <p>Reached through a process-wide accessor because consumers are constructed directly in
 * tests; when no Spring context installed the component, everything behaves exactly as
 * before (configured limits, park on trip).
 */
@Component
@Slf4j
public class CdcBudgetEscalation {

    /** How many times one transaction may be retried with a raised limit. */
    static final int MAX_ESCALATIONS = 2;

    /** Default / limits for the share of max heap one escalated buffer may use. */
    static final int DEFAULT_HEAP_SHARE_PERCENT = 25;
    static final int MIN_HEAP_SHARE_PERCENT = 10;
    static final int MAX_HEAP_SHARE_PERCENT = 50;

    /** Keep this much heap free of the transaction buffer for everything else. */
    static final long FREE_HEAP_RESERVE_BYTES = 64L * 1024 * 1024;

    private static volatile CdcBudgetEscalation current;

    /** Heap readings; an interface so the escalation arithmetic is testable. */
    interface HeapProbe {
        long maxMemory();

        long usedMemory();
    }

    private static final HeapProbe RUNTIME = new HeapProbe() {
        @Override
        public long maxMemory() {
            return Runtime.getRuntime().maxMemory();
        }

        @Override
        public long usedMemory() {
            return usedHeap();
        }
    };

    private record State(long rows, long bytes, int escalations, long totalEscalations) {
    }

    private final HeapProbe heap;
    private final ConcurrentHashMap<Long, State> states = new ConcurrentHashMap<>();

    public CdcBudgetEscalation() {
        this(RUNTIME);
    }

    CdcBudgetEscalation(HeapProbe heap) {
        this.heap = heap;
    }

    @PostConstruct
    void install() {
        current = this;
    }

    @PreDestroy
    void uninstall() {
        if (current == this) {
            current = null;
        }
    }

    /** The installed component, or {@code null} outside a Spring context (tests). */
    static CdcBudgetEscalation installed() {
        return current;
    }

    /** Test hook: install or clear the process-wide instance; always restore in finally. */
    static void installForTest(CdcBudgetEscalation escalation) {
        current = escalation;
    }

    /** Heap in use right now, shared with {@link CdcTransactionBudget} by default. */
    static long usedHeap() {
        Runtime runtime = Runtime.getRuntime();
        return runtime.totalMemory() - runtime.freeMemory();
    }

    /**
     * A budget for this project: the configured limits, or the escalated ones after a trip.
     * The configuration always travels with the call — consumers hand in the properties they
     * were built with (the application bean in production, a test instance under test), so a
     * hand-built consumer still sees its own limits even while a Spring context has installed
     * this component. Callers without a Spring context fall back to the plain budget.
     */
    static CdcTransactionBudget budgetFor(long projectId, SyncProperties properties) {
        CdcBudgetEscalation escalation = current;
        return escalation != null
                ? escalation.budgetForProject(projectId, properties)
                : CdcTransactionBudget.from(properties);
    }

    CdcTransactionBudget budgetForProject(long projectId, SyncProperties properties) {
        long[] limits = limitsFor(projectId, properties);
        return new CdcTransactionBudget(limits[0], limits[1]);
    }

    /** {rows, bytes} in force for the project: the raised limits, else the configured ones. */
    static long[] limitsFor(long projectId, SyncProperties properties) {
        CdcBudgetEscalation escalation = current;
        State state = escalation != null ? escalation.states.get(projectId) : null;
        return state != null
                ? new long[] {state.rows(), state.bytes()}
                : new long[] {Math.max(0L, properties.getCdc().getMaxTransactionRows()),
                        Math.max(0L, properties.getCdc().getMaxTransactionBytes())};
    }

    /**
     * Decides whether a trip may be retried with a raised limit.
     *
     * @return the change-log note describing the raise, or {@code null} when the consumer
     *         must park as before (disabled, no more attempts, ceiling reached, or not
     *         enough free heap)
     */
    static String escalateIfTooLarge(long projectId, Throwable failure,
                                     SyncProperties properties) {
        CdcBudgetEscalation escalation = current;
        if (escalation == null || failure == null) {
            return null;
        }
        CdcTransactionBudget.CdcTransactionTooLargeException trip = findTooLarge(failure);
        return trip == null ? null : escalation.escalate(projectId, trip, properties);
    }

    private static CdcTransactionBudget.CdcTransactionTooLargeException findTooLarge(
            Throwable failure) {
        // A depth cap also covers pathological two-cause cycles; real chains are shorter.
        int depth = 0;
        for (Throwable candidate = failure;
             candidate != null && depth++ < 32;
             candidate = candidate.getCause()) {
            if (candidate instanceof CdcTransactionBudget.CdcTransactionTooLargeException trip) {
                return trip;
            }
            if (candidate.getCause() == candidate) {
                break;
            }
        }
        return null;
    }

    /** Package-private so tests can drive the arithmetic without a Spring context. */
    String escalate(long projectId,
                    CdcTransactionBudget.CdcTransactionTooLargeException trip,
                    SyncProperties properties) {
        if (!properties.getCdc().isAutoEscalateTooLarge()) {
            return null;
        }
        long configuredRows = Math.max(0L, properties.getCdc().getMaxTransactionRows());
        long configuredBytes = Math.max(0L, properties.getCdc().getMaxTransactionBytes());
        State state = states.computeIfAbsent(projectId,
                ignored -> new State(configuredRows, configuredBytes, 0, 0));
        if (state.escalations() >= MAX_ESCALATIONS) {
            log.warn("CDC transaction buffer for project {} stays at rows {}, bytes {}: the"
                            + " limit was already raised {} times without a successful commit",
                    projectId, state.rows(), state.bytes(), state.escalations());
            return null;
        }

        boolean rowsTripped = trip.maxRows() > 0 && trip.rows() > trip.maxRows();
        boolean bytesTripped = trip.maxBytes() > 0 && trip.bytes() > trip.maxBytes();
        if (!rowsTripped && !bytesTripped) {
            return null;
        }

        int heapPercent = heapSharePercent(properties);
        long heapCap = Math.max(FREE_HEAP_RESERVE_BYTES,
                heap.maxMemory() * heapPercent / 100);
        long ceilRows = configuredRows > 0 ? saturatingMultiply(configuredRows, 4) : 0;
        long ceilBytes = configuredBytes > 0
                ? Math.min(saturatingMultiply(configuredBytes, 4), heapCap)
                : 0;
        long averageRow = trip.rows() > 0
                ? Math.max(48L, trip.bytes() / trip.rows()) : 48L;

        long newRows = state.rows();
        long newBytes = state.bytes();
        if (rowsTripped && newRows > 0) {
            newRows = Math.min(saturatingMultiply(newRows, 2), ceilRows);
            if (configuredBytes == 0) {
                // The byte dimension is the memory guard, and the operator disabled it:
                // rows are the only bound, so cap them by the heap as well.
                newRows = Math.min(newRows, Math.max(1L, heapCap / averageRow));
            }
        }
        if (bytesTripped && newBytes > 0) {
            newBytes = Math.min(saturatingMultiply(newBytes, 2), ceilBytes);
        }
        // Envelope co-adjustment: use the observed average row size to keep the other
        // dimension from becoming the next trip in the same replay. Only raise it when the
        // projected target actually needs more room (never lower it, never blindly double).
        if (bytesTripped && configuredRows > 0 && newRows > 0 && newBytes > 0) {
            long rowsForBytes = ceilDiv(newBytes, averageRow);
            if (rowsForBytes > newRows) {
                long stepCap = Math.min(saturatingMultiply(state.rows(), 2), ceilRows);
                newRows = Math.max(newRows, Math.min(rowsForBytes, stepCap));
            }
        } else if (rowsTripped && configuredBytes > 0 && newBytes > 0) {
            long bytesForRows = saturatingMultiply(newRows, averageRow);
            if (bytesForRows > newBytes) {
                long stepCap = Math.min(saturatingMultiply(state.bytes(), 2), ceilBytes);
                newBytes = Math.max(newBytes, Math.min(bytesForRows, stepCap));
            }
        }
        boolean rowRaised = newRows > state.rows();
        boolean byteRaised = newBytes > state.bytes();
        if ((rowsTripped && !rowRaised) || (bytesTripped && !byteRaised)) {
            // The dimension that tripped already sits at its ceiling: raising the other
            // one cannot help, so replay would only burn an attempt.
            log.warn("CDC transaction buffer for project {} stays at rows {}, bytes {}: the"
                            + " dimension that tripped is at its escalation ceiling"
                            + " (configured x4 or {}% of max heap = {} byte(s); configured"
                            + " rows {} / bytes {}); parking", projectId, state.rows(),
                    state.bytes(), heapPercent, heapCap, configuredRows, configuredBytes);
            return null;
        }
        if ((rowRaised && newRows < trip.rows()) || (byteRaised && newBytes < trip.bytes())) {
            // The transaction already buffered more than the raised limit would allow;
            // the replay would trip in the same place.
            log.warn("CDC transaction buffer for project {} stays at rows {}, bytes {}: the"
                            + " transaction already buffered more than the raised limit"
                            + " would allow; parking", projectId, state.rows(), state.bytes());
            return null;
        }
        // Size the headroom from the envelope the two limits jointly allow. Summing the
        // two dimensions double-counts one buffer; min(bytes cap, rows cap) is the real
        // ceiling the replay can reach before one of them trips.
        long targetCapacity;
        if (configuredBytes > 0 && newBytes > 0) {
            targetCapacity = newBytes;
            if (configuredRows > 0 && newRows > 0) {
                targetCapacity = Math.min(targetCapacity,
                        saturatingMultiply(newRows, averageRow));
            }
        } else if (configuredRows > 0 && newRows > 0) {
            targetCapacity = saturatingMultiply(newRows, averageRow);
        } else {
            targetCapacity = trip.bytes();
        }
        long additional = Math.max(0L, targetCapacity - trip.bytes());
        additional = scaleByObservedGrowth(additional, trip);
        long freeHeap = Math.max(0L, heap.maxMemory() - heap.usedMemory());
        if (freeHeap < Math.max(FREE_HEAP_RESERVE_BYTES, saturatingMultiply(additional, 2))) {
            log.warn("CDC transaction buffer for project {} stays at rows {}, bytes {}: the"
                            + " transaction needs about {} more byte(s) but only {} byte(s) of"
                            + " heap are free (heap share {}% = {} byte(s))", projectId,
                    state.rows(), state.bytes(), additional, freeHeap, heapPercent, heapCap);
            return null;
        }

        int attempt = state.escalations() + 1;
        states.put(projectId, new State(newRows, newBytes, attempt,
                state.totalEscalations() + 1));
        log.warn("CDC transaction buffer for project {} raised: rows {} -> {}, bytes {} -> {}"
                        + " (escalation {}/{}; heap share {}% = {} byte(s); {} byte(s) free;"
                        + " observed {} row(s) / {} byte(s), avg {} byte(s)/row); replaying"
                        + " from the saved position", projectId, state.rows(), newRows,
                state.bytes(), newBytes, attempt, MAX_ESCALATIONS, heapPercent, heapCap,
                freeHeap, trip.rows(), trip.bytes(), averageRow);
        // Name only the dimensions that actually moved: "unlimited rows" next to a byte
        // raise reads like something changed on the row dimension.
        StringBuilder note = new StringBuilder("CDC transaction buffer raised to ");
        if (rowRaised) {
            note.append(newRows).append(" rows");
        }
        if (rowRaised && byteRaised) {
            note.append(" / ");
        }
        if (byteRaised) {
            note.append(newBytes).append(" bytes");
        }
        return note.append(" (escalation ").append(attempt).append("/")
                .append(MAX_ESCALATIONS).append("; observed ").append(trip.rows())
                .append(" rows / ").append(trip.bytes()).append(" bytes); replaying from"
                        + " the saved position").toString();
    }

    private static int heapSharePercent(SyncProperties properties) {
        int configured = properties == null || properties.getCdc() == null
                ? DEFAULT_HEAP_SHARE_PERCENT
                : properties.getCdc().getAutoEscalateMaxHeapPercent();
        return Math.max(MIN_HEAP_SHARE_PERCENT,
                Math.min(MAX_HEAP_SHARE_PERCENT, configured));
    }

    private static long ceilDiv(long value, long divisor) {
        if (divisor <= 0) {
            return value;
        }
        return value / divisor + (value % divisor == 0 ? 0L : 1L);
    }

    /**
     * A transaction committed under the (possibly raised) limit. The raise stays — the
     * project has proven it needs the room — while the allowance refills so a later,
     * larger transaction gets its own two steps.
     */
    void committed(long projectId) {
        states.computeIfPresent(projectId,
                (ignored, state) -> new State(state.rows(), state.bytes(), 0,
                        state.totalEscalations()));
    }

    /** Releases the project's override when its consumer stops; a restart starts fresh. */
    void clear(long projectId) {
        states.remove(projectId);
    }

    /**
     * What the status card shows: the configured limits, the limits in force on this node,
     * and how often they were raised since the last commit. Empty when nothing is raised.
     */
    public Map<String, Object> statusFor(long projectId, SyncProperties properties) {
        Map<String, Object> status = new LinkedHashMap<>();
        long configuredRows = Math.max(0L, properties.getCdc().getMaxTransactionRows());
        long configuredBytes = Math.max(0L, properties.getCdc().getMaxTransactionBytes());
        State state = states.get(projectId);
        long effectiveRows = state != null ? state.rows() : configuredRows;
        long effectiveBytes = state != null ? state.bytes() : configuredBytes;
        status.put("configuredRows", configuredRows);
        status.put("configuredBytes", configuredBytes);
        status.put("configuredBytesLabel", humanBytes(configuredBytes));
        status.put("effectiveRows", effectiveRows);
        status.put("effectiveBytes", effectiveBytes);
        status.put("effectiveBytesLabel", humanBytes(effectiveBytes));
        status.put("escalations", state != null ? state.escalations() : 0);
        status.put("totalEscalations", state != null ? state.totalEscalations() : 0);
        status.put("maxEscalations", MAX_ESCALATIONS);
        status.put("autoEscalate", properties.getCdc().isAutoEscalateTooLarge());
        int heapPercent = heapSharePercent(properties);
        status.put("autoEscalateMaxHeapPercent", heapPercent);
        status.put("heapCapBytes", Math.max(FREE_HEAP_RESERVE_BYTES,
                heap.maxMemory() * heapPercent / 100));
        status.put("restartResets", true);
        status.put("raised", state != null && (effectiveRows != configuredRows
                || effectiveBytes != configuredBytes));
        return status;
    }

    private static String humanBytes(long bytes) {
        if (bytes <= 0) {
            return "∞";
        }
        if (bytes >= 1L << 30) {
            return String.format(java.util.Locale.ROOT, "%.1f GiB", bytes / (double) (1L << 30));
        }
        if (bytes >= 1L << 20) {
            return String.format(java.util.Locale.ROOT, "%.0f MiB", bytes / (double) (1L << 20));
        }
        if (bytes >= 1L << 10) {
            return String.format(java.util.Locale.ROOT, "%.0f KiB", bytes / (double) (1L << 10));
        }
        return bytes + " B";
    }

    private static long saturatingMultiply(long value, long factor) {
        return value > Long.MAX_VALUE / factor ? Long.MAX_VALUE : value * factor;
    }

    private static long saturatingAdd(long left, long right) {
        return left > Long.MAX_VALUE - right ? Long.MAX_VALUE : left + right;
    }

    /**
     * Turns the estimated extra buffer into the heap it will really cost: the estimate
     * underprices map entry overhead, and the trip already measured the real multiple.
     * The factor is clamped to [1, 10] — a small transaction in a noisy heap must not
     * inflate it, and a single outlier sample must not block every raise.
     */
    private static long scaleByObservedGrowth(
            long additional, CdcTransactionBudget.CdcTransactionTooLargeException trip) {
        if (additional <= 0 || trip.bytes() <= 0 || trip.observedHeapGrowth() <= 0) {
            return additional;
        }
        double factor = Math.min(10.0, Math.max(1.0,
                (double) trip.observedHeapGrowth() / trip.bytes()));
        if (additional > Long.MAX_VALUE / factor) {
            return Long.MAX_VALUE;
        }
        return (long) (additional * factor);
    }
}
