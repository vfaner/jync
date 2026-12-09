package com.qqmu.jync.util;

import java.time.Duration;
import java.time.Instant;
import java.time.LocalDateTime;
import java.time.ZoneId;
import java.util.Optional;

import org.springframework.scheduling.support.CronExpression;

/**
 * The most recent cron firing inside a look-back window — the question every startup
 * catch-up answers: "did a scheduled firing pass while all instances were down?"
 *
 * <p>Evaluation uses the JVM default zone through {@link CronExpression}, exactly like the
 * {@code CronTrigger} the ETL and migration schedulers register, so the computed fire time
 * matches what the trigger would have done. Spring's cron dialect only computes
 * <em>next</em> fire times, so the last fire before now is found by walking forward from the
 * window start; the iteration cap bounds a pathological every-second expression.
 */
public final class CronMisfires {

    /** Every-second cron over the maximum 168h window is 604,800 fires; cap above that. */
    private static final int MAX_ITERATIONS = 1_000_000;

    private CronMisfires() {
    }

    /**
     * The latest firing of {@code cron} strictly before {@code now} and not older than
     * {@code now - window}; empty when the window holds no firing, the expression is
     * invalid, or the window is not positive.
     */
    public static Optional<Instant> lastFireBefore(String cron, Instant now, Duration window) {
        if (cron == null || cron.isBlank() || window == null
                || window.isZero() || window.isNegative()) {
            return Optional.empty();
        }
        ZoneId zone = ZoneId.systemDefault();
        try {
            CronExpression expression = CronExpression.parse(cron.trim());
            LocalDateTime limit = LocalDateTime.ofInstant(now, zone);
            LocalDateTime cursor = LocalDateTime.ofInstant(now.minus(window), zone);
            LocalDateTime last = null;
            for (int i = 0; i < MAX_ITERATIONS; i++) {
                LocalDateTime next = expression.next(cursor);
                if (next == null || !next.isBefore(limit)) {
                    break;
                }
                last = next;
                cursor = next;
            }
            return Optional.ofNullable(last).map(at -> at.atZone(zone).toInstant());
        } catch (RuntimeException e) {
            // An invalid expression cannot fire at all; the scheduler logs it when it
            // refuses to register the trigger, and catch-up simply has nothing to do.
            return Optional.empty();
        }
    }

    /**
     * Whether a firing was missed: one exists inside the window and it is newer than the
     * last recorded run start. A schedule that has never run is deliberately NOT behind —
     * a task enabled at 10:00 with a 09:00 daily cron must not fire the moment the instance
     * boots; its first firing is the next real one.
     */
    public static boolean missedFire(String cron, Instant lastRunStart, Instant now,
                                     Duration window) {
        if (lastRunStart == null) {
            return false;
        }
        return lastFireBefore(cron, now, window)
                .map(fire -> fire.isAfter(lastRunStart))
                .orElse(false);
    }
}
