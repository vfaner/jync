package com.qqmu.jync.service.fanout;

import java.time.Duration;
import java.util.List;

/**
 * Fan-out transport: one capture publishes every event to every target subscription.
 *
 * <p>The first implementation is in-process; a disk-backed/Redis Stream transport can
 * implement the same contract later without touching the target workers.
 */
public interface EventTransport extends AutoCloseable {

    Subscription subscribe(String consumerGroup);

    /**
     * Subscribe knowing whether a full baseline is about to run. A transport that creates a
     * consumer group can then start a brand-new group at the stream tail (the baseline
     * republishes everything the target needs), while a group created during normal resume
     * still starts at the head to replay any backlog.
     */
    default Subscription subscribe(String consumerGroup, boolean newGroupAtTail) {
        return subscribe(consumerGroup);
    }

    void publish(ChangeEvent event) throws InterruptedException;

    /**
     * Publishes several events in order. Transports that implement {@link BatchEventTransport}
     * can coalesce the write; every other transport (and mocks) keeps the per-event contract.
     */
    static void publishAll(EventTransport transport, List<ChangeEvent> events)
            throws InterruptedException {
        if (events == null || events.isEmpty()) {
            return;
        }
        if (transport instanceof BatchEventTransport batch) {
            batch.publishBatch(events);
            return;
        }
        for (ChangeEvent event : events) {
            transport.publish(event);
        }
    }

    /**
     * True when this transport had to drop events for a target (for example the spool hit
     * its cap). The caller must treat the capture anchor as no longer trustworthy and
     * re-baseline before continuing, or the dropped window stays missing forever.
     */
    default boolean needsRebaseline() {
        return false;
    }

    /** Clears the state behind {@link #needsRebaseline()} once a fresh baseline ran. */
    default void clearRebaselineMarks() {
    }

    interface Subscription extends AutoCloseable {
        String group();

        /** @return the next event, or null when the timeout elapsed or the transport closed */
        ChangeEvent poll(Duration timeout) throws InterruptedException;

        /** Acknowledges an event for this group; the PoC transport uses it for lag accounting. */
        void ack(ChangeEvent event);

        /**
         * Rewinds this subscription to its last acknowledged offset. Used when a target worker
         * is replaced: events delivered but not yet committed must be replayed, not skipped.
         */
        default void rewindToAck() {
        }

        /** True when this subscription can no longer accept events (spool cap/io error). */
        default boolean failed() {
            return false;
        }
    }
}
