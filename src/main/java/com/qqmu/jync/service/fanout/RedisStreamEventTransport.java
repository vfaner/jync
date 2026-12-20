package com.qqmu.jync.service.fanout;

import java.io.IOException;
import java.time.Duration;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Deque;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CopyOnWriteArrayList;

import io.lettuce.core.ClientOptions;
import io.lettuce.core.Consumer;
import io.lettuce.core.RedisBusyException;
import io.lettuce.core.RedisClient;
import io.lettuce.core.RedisURI;
import io.lettuce.core.RedisFuture;
import io.lettuce.core.StreamMessage;
import io.lettuce.core.TimeoutOptions;
import io.lettuce.core.XGroupCreateArgs;
import io.lettuce.core.XReadArgs;
import io.lettuce.core.api.StatefulRedisConnection;
import io.lettuce.core.api.sync.RedisStreamCommands;
import io.lettuce.core.codec.ByteArrayCodec;
import io.lettuce.core.codec.RedisCodec;
import io.lettuce.core.codec.StringCodec;

import lombok.extern.slf4j.Slf4j;

/**
 * Optional fan-out transport backed by a Redis Stream.
 *
 * <p>One stream per project; one consumer group per target. The capture appends without
 * waiting for a subscriber, so a slow or dead target no longer backpressures the others —
 * the same isolation the disk spool gives, without sharing a filesystem between nodes.
 *
 * <p>Delivery is at-least-once: an event is read with {@code XREADGROUP}, applied by the
 * target worker, and only then {@code XACK}ed. A worker restart re-reads this consumer's
 * pending entries ({@code XREADGROUP ... 0}) before new ones, which is exactly what
 * {@link Subscription#rewindToAck()} asks for. The consumer name is derived from the group
 * (that is, the target), so a restarted process finds its own pending list.
 *
 * <p>The stream is not trimmed by default: trimming could drop an event no target has
 * acknowledged yet, which is data loss. Operators who cap it knowingly trade that safety
 * for disk, and {@code XINFO STREAM} is their monitoring hook.
 */
@Slf4j
public final class RedisStreamEventTransport implements BatchEventTransport {

    private static final RedisCodec<String, byte[]> CODEC =
            RedisCodec.of(StringCodec.UTF8, ByteArrayCodec.INSTANCE);

    /** Events handed to one poll from Redis at a time; the rest stay on the server. */
    private static final int READ_BATCH = 16;

    private final RedisClient client;
    private final String streamKey;
    private final long maxLen;
    /** Set after an XTRIM failure so an unsupported command cannot fail every publish. */
    private volatile boolean trimDisabled;
    /** Publishes since the last XTRIM; guarded by publishLock like the trim itself. */
    private long publishesSinceTrim;
    /** Last id appended by this transport; trimming waits for every group to ack it. */
    private volatile String lastPublishedId;
    private final StatefulRedisConnection<String, byte[]> publisher;
    private final Object publishLock = new Object();
    private final List<Sub> subscriptions = new CopyOnWriteArrayList<>();
    private volatile boolean closed;

    private final boolean newGroupsAtTail;

    public RedisStreamEventTransport(RedisURI uri, String streamKey) {
        this(uri, streamKey, 0L, false);
    }

    public RedisStreamEventTransport(RedisURI uri, String streamKey, long maxLen) {
        this(uri, streamKey, maxLen, false);
    }

    public RedisStreamEventTransport(RedisURI uri, String streamKey, long maxLen,
                                     boolean newGroupsAtTail) {
        this.newGroupsAtTail = newGroupsAtTail;
        this.client = RedisClient.create(uri);
        this.maxLen = maxLen;
        // A blocking XREADGROUP parks the command for the poll timeout; the command timeout
        // has to sit above it or an idle stream would be cancelled as a failure.
        this.client.setOptions(ClientOptions.builder()
                .timeoutOptions(TimeoutOptions.enabled(Duration.ofSeconds(30)))
                .build());
        this.publisher = client.connect(CODEC);
        this.streamKey = streamKey;
    }

    @Override
    public Subscription subscribe(String consumerGroup) {
        return subscribe(consumerGroup, newGroupsAtTail);
    }

    @Override
    public Subscription subscribe(String consumerGroup, boolean newGroupAtTail) {
        if (closed) {
            throw new IllegalStateException("transport is closed");
        }
        Sub sub = new Sub(consumerGroup == null ? "default" : consumerGroup, newGroupAtTail);
        subscriptions.add(sub);
        return sub;
    }

    @Override
    public void publish(ChangeEvent event) throws InterruptedException {
        if (event == null) {
            return;
        }
        publishBatch(List.of(event));
    }

    /**
     * Pipelines every XADD of the batch on one connection flush (Lettuce async commands with
     * auto-flush disabled), so a 500-row baseline/transaction pays one network round trip
     * instead of hundreds. The trim check stays outside the per-event loop.
     */
    @Override
    public void publishBatch(List<ChangeEvent> events) throws InterruptedException {
        if (events == null || events.isEmpty()) {
            return;
        }
        if (closed) {
            throw new IllegalStateException("transport is closed");
        }
        List<byte[]> payloads = new ArrayList<>(events.size());
        boolean baselineBatch = false;
        for (ChangeEvent event : events) {
            if (event == null) {
                continue;
            }
            payloads.add(EventCodec.serialize(event));
            if (event.transactionId() != null
                    && event.transactionId().startsWith("baseline")) {
                baselineBatch = true;
            }
        }
        if (payloads.isEmpty()) {
            return;
        }
        synchronized (publishLock) {
            // Trim only when every active target has acknowledged every event published so
            // far; otherwise MAXLEN could remove an event a slow target has not read yet.
            // Safe only if every group had acknowledged the previous batch AND the new
            // batch itself fits inside the retained window. XTRIM removes the oldest
            // entries: with payloads.size() <= maxLen, every entry it can remove belongs
            // to the already-acknowledged prefix, never to the batch just published.
            boolean safeToTrim = allGroupsCaughtUp()
                    && (maxLen <= 0L || payloads.size() <= maxLen);
            List<RedisFuture<String>> futures = new ArrayList<>(payloads.size());
            publisher.setAutoFlushCommands(false);
            try {
                for (byte[] bytes : payloads) {
                    futures.add(publisher.async().xadd(streamKey, Map.of("e", bytes)));
                }
                publisher.flushCommands();
                String lastId = null;
                for (RedisFuture<String> future : futures) {
                    try {
                        lastId = future.get();
                    } catch (java.util.concurrent.ExecutionException e) {
                        throw new IllegalStateException("fan-out Redis publish failed on "
                                + streamKey + ": " + e.getCause(), e.getCause());
                    } catch (java.util.concurrent.CancellationException e) {
                        throw new IllegalStateException("fan-out Redis publish was cancelled on "
                                + streamKey, e);
                    }
                }
                if (lastId != null) {
                    lastPublishedId = lastId;
                }
            } finally {
                publisher.setAutoFlushCommands(true);
            }
            // In steady state every group is caught up, so an unthrottled check would put
            // a second synchronous round trip (XTRIM) on the capture thread per event.
            // MAXLEN is approximate anyway, so trimming every 256 publishes is exact enough.
            publishesSinceTrim += payloads.size();
            if (safeToTrim && maxLen > 0L && !trimDisabled && !baselineBatch
                    && publishesSinceTrim >= 256) {
                publishesSinceTrim = 0;
                try {
                    // Approximate trimming is deliberate: exact MAXLEN is O(stream) and
                    // Redis recommends ~. 0 means the operator chose never to trim.
                    publisher.sync().xtrim(streamKey, true, maxLen);
                } catch (RuntimeException e) {
                    // Old Redis or a command error must not turn every publish into a
                    // failure; stop trimming and keep the transport alive.
                    trimDisabled = true;
                    log.warn("Redis Stream trimming is disabled after a failure on {}: {}",
                            streamKey, e.toString());
                }
            }
        }
    }

    /** True when every active consumer group has acknowledged the last published event. */
    private boolean allGroupsCaughtUp() {
        String published = lastPublishedId;
        if (published == null) {
            return true;
        }
        boolean any = false;
        for (Sub sub : subscriptions) {
            if (sub.closed) {
                continue;
            }
            any = true;
            if (sub.lastAckedId == null || compareIds(sub.lastAckedId, published) < 0) {
                return false;
            }
        }
        return any;
    }

    /** Redis stream ids are {@code <milliseconds>-<sequence>}; compare numerically. */
    static int compareIds(String left, String right) {
        if (left == null) {
            return right == null ? 0 : -1;
        }
        if (right == null) {
            return 1;
        }
        String[] a = left.split("-", 2);
        String[] b = right.split("-", 2);
        try {
            int cmp = Long.compare(Long.parseLong(a[0]), Long.parseLong(b[0]));
            return cmp != 0 ? cmp : Long.compare(
                    a.length > 1 ? Long.parseLong(a[1]) : 0L,
                    b.length > 1 ? Long.parseLong(b[1]) : 0L);
        } catch (NumberFormatException e) {
            return left.compareTo(right);
        }
    }

    @Override
    public void close() {
        closed = true;
        for (Sub sub : subscriptions) {
            sub.close();
        }
        subscriptions.clear();
        publisher.close();
        client.shutdown();
    }

    private final class Sub implements Subscription {
        private final String group;
        private final String consumerName;
        private final StatefulRedisConnection<String, byte[]> connection;
        private final Deque<StreamMessage<String, byte[]>> buffer = new ArrayDeque<>();
        /**
         * Entry ids handed to the worker since the last successful transaction. The worker
         * acknowledges once per COMMIT (or DDL), and on the spool that offset covers the
         * rows before it; a Redis PEL is per entry, so every delivered row id is kept here
         * and acknowledged together with the commit. Without this the row entries stayed
         * pending forever and the PEL grew without bound.
         */
        private final List<String> deliveredIds = new java.util.ArrayList<>();
        /**
         * Pending-entry drain. A restart starts on the PEL (the previous process may have
         * read rows without committing them); {@code pendingCursor} advances past every
         * batch so a transaction larger than READ_BATCH entries is not re-read from the
         * same first entries forever.
         */
        private boolean rewindPending = true;
        private String pendingCursor = "0";
        /** Highest id this group has successfully acknowledged. */
        private volatile String lastAckedId;
        private volatile boolean closed;

        Sub(String group, boolean newGroupAtTail) {
            this.group = group;
            this.consumerName = "target-" + group;
            this.connection = client.connect(CODEC);
            try {
                // A group created for a run that will publish a full baseline starts at the
                // tail: the baseline republishes everything the target needs, so replaying
                // the stream's entire history (weeks, with trimming off) is unnecessary.
                // Any other new group starts at 0 and replays the backlog — starting at "$"
                // there would silently skip events after a lost group.
                String start = newGroupAtTail ? "$" : "0";
                connection.sync().xgroupCreate(
                        XReadArgs.StreamOffset.from(streamKey, start), group,
                        XGroupCreateArgs.Builder.mkstream());
            } catch (RedisBusyException e) {
                // The group already exists — its pending list is the resume point.
            }
        }

        @Override
        public String group() {
            return group;
        }

        @Override
        public ChangeEvent poll(Duration timeout) throws InterruptedException {
            if (closed) {
                return null;
            }
            if (buffer.isEmpty()) {
                fill(timeout);
            }
            if (buffer.isEmpty()) {
                return null;
            }
            StreamMessage<String, byte[]> message = buffer.poll();
            byte[] payload = message.getBody().get("e");
            if (payload == null) {
                // Foreign entry (another producer on this key); drop it rather than stall.
                log.warn("Fan-out Redis stream {} has an entry without an 'e' field;"
                        + " acknowledging and skipping {}", streamKey, message.getId());
                ackForeign(message.getId());
                return null;
            }
            try {
                ChangeEvent event = EventCodec.deserialize(payload);
                deliveredIds.add(message.getId());
                return event;
            } catch (IOException e) {
                // Never ack an entry this process cannot read: skipping it would apply a
                // partial transaction (the COMMIT still arrives) and lose rows silently.
                // The worker stops with its pending list intact, so nothing is lost.
                throw new FanoutFatalTargetException("fan-out Redis stream entry "
                        + message.getId() + " cannot be decoded; the same entry would be"
                        + " re-read on every rewind — trim or rebuild the fan-out stream", e);
            }
        }

        private void fill(Duration timeout) throws InterruptedException {
            RedisStreamCommands<String, byte[]> commands = connection.sync();
            if (rewindPending) {
                List<StreamMessage<String, byte[]>> pending = commands.xreadgroup(
                        Consumer.from(group, consumerName),
                        XReadArgs.Builder.count(READ_BATCH),
                        XReadArgs.StreamOffset.from(streamKey, pendingCursor));
                if (pending != null && !pending.isEmpty()) {
                    buffer.addAll(pending);
                    pendingCursor = pending.get(pending.size() - 1).getId();
                    if (pending.size() < READ_BATCH) {
                        // This was the tail of the PEL; switch to new entries after it is
                        // consumed. An exactly-full batch is followed by one more read from
                        // the advanced cursor, which then returns the tail (or nothing).
                        rewindPending = false;
                    }
                    return;
                }
                rewindPending = false;
            }
            List<StreamMessage<String, byte[]>> fresh = commands.xreadgroup(
                    Consumer.from(group, consumerName),
                    XReadArgs.Builder.count(READ_BATCH)
                            .block(Math.max(1L, timeout.toMillis())),
                    XReadArgs.StreamOffset.lastConsumed(streamKey));
            if (fresh != null && !fresh.isEmpty()) {
                buffer.addAll(fresh);
            }
        }

        private void ackIds(List<String> ids) {
            if (ids.isEmpty()) {
                return;
            }
            try {
                connection.sync().xack(streamKey, group, ids.toArray(new String[0]));
            } catch (RuntimeException e) {
                // Do NOT swallow this. The entries stay pending, and the worker must stop
                // and rewind from the PEL: continuing would let a later successful XACK
                // move lastAckedId past them, and a trim could then delete entries this
                // target never applied.
                log.warn("Fan-out Redis XACK {} failed; restarting the target from its"
                        + " pending list: {}", ids, e.toString());
                throw e;
            }
            for (String id : ids) {
                if (lastAckedId == null || compareIds(id, lastAckedId) > 0) {
                    lastAckedId = id;
                }
            }
        }

        /**
         * A foreign entry (another producer on the same stream key) is acknowledged so it
         * does not sit in the PEL, but it must not advance the applied watermark: doing so
         * would let trimming pass Jync events with lower ids that this target has not
         * applied yet. A failed ack only leaves a harmless foreign entry pending.
         */
        private void ackForeign(String id) {
            try {
                connection.sync().xack(streamKey, group, id);
            } catch (RuntimeException e) {
                log.debug("Fan-out Redis XACK of foreign entry {} failed: {}", id, e.toString());
            }
        }

        @Override
        public void ack(ChangeEvent event) {
            List<String> ids = new java.util.ArrayList<>(deliveredIds);
            // Clear only after XACK succeeded: a failure throws, the worker stops, and
            // rewindToAck() replays the PEL (idempotent). Clearing first would lose the
            // in-memory knowledge of what is still pending.
            ackIds(ids);
            deliveredIds.clear();
        }

        @Override
        public void rewindToAck() {
            buffer.clear();
            deliveredIds.clear();
            pendingCursor = "0";
            rewindPending = true;
        }

        @Override
        public void close() {
            closed = true;
            try {
                connection.close();
            } catch (RuntimeException e) {
                log.debug("Fan-out Redis subscription close failed: {}", e.toString());
            }
        }
    }
}
