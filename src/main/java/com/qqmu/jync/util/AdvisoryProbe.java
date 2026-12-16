package com.qqmu.jync.util;

import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Future;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.function.Supplier;

import org.springframework.security.core.context.SecurityContext;
import org.springframework.security.core.context.SecurityContextHolder;

import lombok.extern.slf4j.Slf4j;

/**
 * Runs an advisory probe (a live query against the user's database whose only purpose is a
 * page hint) under a render budget. Without it, a page render waits for every probe up to
 * the metadata query timeout — 60 seconds by default — so a slow or half-open source makes
 * "back to the project page" sit for seconds or worse. A probe that overruns is abandoned:
 * the hint is simply absent, which is the same outcome as a probe that failed.
 *
 * <p>The probe runs on a daemon thread with the caller's security context copied across, so
 * service code that inspects it (and MockMvc-free unit tests) behave as before.
 */
@Slf4j
public final class AdvisoryProbe {

    /** Budget for probes that exist only to decorate a page. */
    public static final long PAGE_TIMEOUT_MS = 3_000L;

    /**
     * Bounded: every probe may hold a source connection while it runs, and an unbounded
     * cached pool let many tabs/editors multiply those threads without limit (each page opens
     * up to four probes). When all threads are busy the probe is skipped for this render;
     * it must never run inline on the request thread, which would defeat the timeout budget
     * and make the page wait for the probe's own JDBC timeout.
     */
    private static final int MAX_THREADS = 8;

    private static final ExecutorService POOL = new java.util.concurrent.ThreadPoolExecutor(
            0, MAX_THREADS, 60L, TimeUnit.SECONDS,
            new java.util.concurrent.SynchronousQueue<>(),
            runnable -> {
                Thread thread = new Thread(runnable, "jync-advisory-probe");
                thread.setDaemon(true);
                return thread;
            },
            new java.util.concurrent.ThreadPoolExecutor.AbortPolicy());

    private AdvisoryProbe() {
    }

    /** Runs {@code probe} with the default page budget; null on failure or overrun. */
    public static <T> T run(String label, Supplier<T> probe) {
        return run(label, PAGE_TIMEOUT_MS, probe);
    }

    public static <T> T run(String label, long timeoutMs, Supplier<T> probe) {
        return run(label, timeoutMs, probe, null);
    }

    /**
     * As above, with a caller-side handler for the probe <em>failing</em> (not for a
     * timeout — that is an expected trade-off and stays at DEBUG). Callers whose failure
     * used to surface at WARN keep that visibility, so an operator still sees the cause
     * chain while the page itself is never held hostage by it.
     */
    public static <T> T run(String label, long timeoutMs, Supplier<T> probe,
                            java.util.function.Consumer<Throwable> onFailure) {
        return await(submit(probe), timeoutMs, label, onFailure);
    }

    /**
     * Starts a probe now and returns its handle, so a page can run several independent
     * probes concurrently and collect them under one shared budget. The caller MUST collect
     * the future ({@link #await}) or it is abandoned at the next timeout.
     */
    public static <T> Future<T> submit(Supplier<T> probe) {
        SecurityContext context = SecurityContextHolder.getContext();
        try {
            return POOL.submit(() -> {
                SecurityContext previous = SecurityContextHolder.getContext();
                SecurityContextHolder.setContext(context);
                try {
                    return probe.get();
                } finally {
                    SecurityContextHolder.setContext(previous);
                }
            });
        } catch (RejectedExecutionException saturated) {
            // The bounded pool is full: skip the hint rather than blocking this render on
            // the caller thread (which would make await()'s timeout unenforceable).
            log.debug("Advisory probe pool is saturated; hint skipped");
            return CompletableFuture.completedFuture(null);
        }
    }

    /** Collects a submitted probe; null on failure, overrun, or interruption. */
    public static <T> T await(Future<T> future, long timeoutMs, String label,
                              java.util.function.Consumer<Throwable> onFailure) {
        if (future == null) {
            return null;
        }
        try {
            return future.get(timeoutMs, TimeUnit.MILLISECONDS);
        } catch (TimeoutException e) {
            future.cancel(true);
            log.debug("Advisory probe '{}' exceeded {}ms; the hint is skipped", label, timeoutMs);
            return null;
        } catch (ExecutionException e) {
            Throwable cause = e.getCause() == null ? e : e.getCause();
            if (onFailure != null) {
                onFailure.accept(cause);
            } else {
                log.debug("Advisory probe '{}' failed: {}", label, cause.toString());
            }
            return null;
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            future.cancel(true);
            return null;
        }
    }
}
