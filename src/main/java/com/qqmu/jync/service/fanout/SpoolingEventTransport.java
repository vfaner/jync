package com.qqmu.jync.service.fanout;

import java.io.IOException;
import java.io.RandomAccessFile;
import java.nio.ByteBuffer;
import java.nio.channels.FileChannel;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;

import lombok.extern.slf4j.Slf4j;
import tools.jackson.databind.ObjectMapper;

/**
 * Disk-backed fan-out transport: every target has an append-only JSON-lines spool and its own
 * acknowledged offset. The capture appends without waiting for a consumer, so a slow target
 * no longer blocks the others; the per-target byte cap is the safety valve that turns a
 * permanently dead target into a visible error instead of a full disk.
 *
 * <p>The spool is a transport, not a system of record: a crash may replay from the last
 * acknowledged offset, which is safe because target writes are idempotent upserts. Compaction
 * (rewriting the file after the offset moves) is left for the operational phase; the cap and
 * monitoring make a runaway file visible first.
 */
@Slf4j
public final class SpoolingEventTransport implements BatchEventTransport {

    private final Path directory;
    private final long maxBytesPerTarget;
    private final ObjectMapper mapper;
    private final List<SpoolSubscription> subscriptions = new CopyOnWriteArrayList<>();
    private volatile boolean closed;

    public SpoolingEventTransport(Path directory, long maxBytesPerTarget, ObjectMapper mapper)
            throws IOException {
        this.directory = directory;
        this.maxBytesPerTarget = maxBytesPerTarget;
        this.mapper = mapper;
        Files.createDirectories(directory);
    }

    @Override
    public Subscription subscribe(String consumerGroup) {
        if (closed) {
            throw new IllegalStateException("transport is closed");
        }
        try {
            SpoolSubscription sub = new SpoolSubscription(consumerGroup == null
                    ? "default" : consumerGroup);
            subscriptions.add(sub);
            return sub;
        } catch (IOException e) {
            throw new IllegalStateException("could not open the fan-out spool for "
                    + consumerGroup, e);
        }
    }

    @Override
    public void publish(ChangeEvent event) {
        if (closed) {
            throw new IllegalStateException("transport is closed");
        }
        byte[] bytes = EventCodec.serialize(event);
        byte[] frame = new byte[4 + bytes.length];
        frame[0] = (byte) (bytes.length >>> 24);
        frame[1] = (byte) (bytes.length >>> 16);
        frame[2] = (byte) (bytes.length >>> 8);
        frame[3] = (byte) bytes.length;
        System.arraycopy(bytes, 0, frame, 4, bytes.length);
        publishFrame(frame, frame.length);
    }

    /** Serializes the batch once, then appends it per target under one lock and one write. */
    @Override
    public void publishBatch(List<ChangeEvent> events) {
        if (events == null || events.isEmpty()) {
            return;
        }
        if (closed) {
            throw new IllegalStateException("transport is closed");
        }
        List<byte[]> frames = new ArrayList<>(events.size());
        for (ChangeEvent event : events) {
            frames.add(EventCodec.serialize(event));
        }
        // Bound one in-memory frame array: huge transactions are split into write chunks,
        // while callers still get lock/syscall amortization over hundreds of rows.
        final long maxChunkBytes = 8L * 1024 * 1024;
        int start = 0;
        while (start < frames.size()) {
            int end = start;
            long chunkBytes = 0L;
            while (end < frames.size() && end - start < 512) {
                long add = 4L + frames.get(end).length;
                if (end > start && chunkBytes + add > maxChunkBytes) {
                    break;
                }
                chunkBytes += add;
                end++;
            }
            // Build the frame once and hand the same bytes to every target: building a
            // contiguous copy per subscription multiplied memory/copy cost by target count.
            long add = 0L;
            for (int i = start; i < end; i++) {
                add += 4L + frames.get(i).length;
            }
            if (add > Integer.MAX_VALUE - 8L) {
                throw new IllegalStateException("fan-out spool batch is too large");
            }
            byte[] frame = new byte[(int) add];
            int pos = 0;
            for (int i = start; i < end; i++) {
                byte[] payload = frames.get(i);
                int length = payload.length;
                frame[pos++] = (byte) (length >>> 24);
                frame[pos++] = (byte) (length >>> 16);
                frame[pos++] = (byte) (length >>> 8);
                frame[pos++] = (byte) length;
                System.arraycopy(payload, 0, frame, pos, length);
                pos += length;
            }
            publishFrame(frame, pos);
            start = end;
        }
    }

    private void publishFrame(byte[] frame, int length) {
        RuntimeException failure = null;
        for (SpoolSubscription sub : subscriptions) {
            if (sub.closed) {
                continue;
            }
            if (sub.failure != null) {
                if (failure == null) {
                    failure = sub.failure;
                }
                continue;
            }
            try {
                sub.appendFrame(frame, length);
            } catch (RuntimeException e) {
                // One target at its cap must not abort the write for every other target —
                // that is the isolation this transport exists for. The failed subscription
                // stops accepting events and makes its worker fail visibly; the healthy
                // targets still receive this same event. After all targets were offered
                // the batch, throw so the capture does NOT advance the shared anchor past
                // an event this target never received.
                sub.markFailed(e);
                if (failure == null) {
                    failure = e;
                }
            }
        }
        if (failure != null) {
            throw failure;
        }
    }

    /** True while any subscription has stopped accepting events. */
    public boolean hasFailedSubscription() {
        for (SpoolSubscription sub : subscriptions) {
            if (!sub.closed && sub.failure != null) {
                return true;
            }
        }
        return false;
    }

    @Override
    public boolean needsRebaseline() {
        try (java.util.stream.Stream<Path> files = Files.list(directory)) {
            return files.anyMatch(path -> path.getFileName().toString().endsWith(".failed"));
        } catch (IOException e) {
            return false;
        }
    }

    @Override
    public void clearRebaselineMarks() {
        try (java.util.stream.Stream<Path> files = Files.list(directory)) {
            files.filter(path -> path.getFileName().toString().endsWith(".failed"))
                    .forEach(path -> {
                        try {
                            Files.deleteIfExists(path);
                        } catch (IOException e) {
                            log.debug("Could not delete {}: {}", path, e.toString());
                        }
                    });
        } catch (IOException e) {
            log.debug("Could not list {} for marker cleanup: {}", directory, e.toString());
        }
    }

    @Override
    public void close() {
        closed = true;
        for (SpoolSubscription sub : subscriptions) {
            sub.close();
        }
        subscriptions.clear();
    }

    private static void forceDirectory(Path dir) {
        try (FileChannel channel = FileChannel.open(dir,
                java.nio.file.StandardOpenOption.READ)) {
            channel.force(true);
        } catch (IOException | RuntimeException ignored) {
            // Best effort: some platforms/filesystems cannot fsync a directory handle.
        }
    }

    private final class SpoolSubscription implements Subscription {
        private final String group;
        private final Path logPath;
        private final Path offsetPath;
        private final RandomAccessFile spool;
        /**
         * Cached file length, maintained under the same monitor as every append/ack. The
         * baseline publishes one event per row and used to call {@code spool.length()} (a
         * stat syscall) for each of them; a multi-million-row baseline paid that per row per
         * target. Only this class truncates the file, so the cache cannot drift.
         */
        private long size;
        private long readPosition;
        private long ackPosition;
        private volatile boolean closed;
        /** Set when this target can no longer accept events (cap reached, disk full). */
        private volatile RuntimeException failure;
        /** One early warning per fall-behind episode, rearmed once the spool drains. */
        private boolean capWarned;

        SpoolSubscription(String group) throws IOException {
            this.group = group;
            this.logPath = directory.resolve(group + ".log");
            this.offsetPath = directory.resolve(group + ".offset");
            // A crash between the tmp write and the atomic rename leaves one orphan beside
            // the offset file; nothing ever reads it again, so drop it at open.
            Files.deleteIfExists(
                    offsetPath.resolveSibling(offsetPath.getFileName() + ".tmp"));
            this.spool = new RandomAccessFile(logPath.toFile(), "rw");
            // Any failure after the handle is open (length reads, truncation, offset write)
            // must close it: subscribe() only wraps the exception, and a half-built
            // subscription never reaches the list transport.close() walks — one leaked
            // descriptor per failed retry until "too many open files".
            try {
                long ack = readOffset();
                this.ackPosition = Math.min(ack, spool.length());
                this.readPosition = ackPosition;
                // A .failed marker means this target missed events and the consumer is about
                // to re-baseline. The file is often already at its cap, so keeping it would
                // make every baseline publish fail at the same cap and the barrier never
                // complete. Reset it now; the marker stays until clearRebaselineMarks().
                if (Files.exists(directory.resolve(group + ".failed"))) {
                    log.warn("Fan-out spool for target '{}' failed earlier; resetting its"
                            + " {} byte(s) for the pending re-baseline", group, spool.length());
                    spool.setLength(0);
                    this.ackPosition = 0L;
                    this.readPosition = 0L;
                    Files.writeString(offsetPath, "0");
                }
                truncateIncompleteTail();
                this.size = spool.length();
            } catch (IOException | RuntimeException e) {
                try {
                    spool.close();
                } catch (IOException suppressed) {
                    e.addSuppressed(suppressed);
                }
                throw e;
            }
        }

        /**
         * A crash between the 4-byte length and the payload leaves a truncated record at the
         * end of the file. Reading it again after restart fails forever (the supervisor
         * restarts the worker onto the same bytes), so the tail is cut back to the last
         * complete record when the spool is opened.
         */
        private void truncateIncompleteTail() throws IOException {
            long length = spool.length();
            long pos = ackPosition;
            final long bufferedLimit = 16L * 1024 * 1024;
            long scanLength = length - pos;
            if (scanLength > 0 && scanLength <= bufferedLimit) {
                // One sequential read for typical spool sizes instead of two seek/read
                // syscalls per record (the old loop took seconds on millions of tiny rows).
                byte[] data = new byte[(int) scanLength];
                spool.seek(pos);
                spool.readFully(data);
                int at = 0;
                while (at + 4 <= data.length) {
                    int size = ((data[at] & 0xFF) << 24) | ((data[at + 1] & 0xFF) << 16)
                            | ((data[at + 2] & 0xFF) << 8) | (data[at + 3] & 0xFF);
                    if (size <= 0 || size > 64 * 1024 * 1024 || at + 4L + size > data.length) {
                        break;
                    }
                    at += 4 + size;
                }
                pos += at;
            } else {
                while (pos + 4L <= length) {
                    spool.seek(pos);
                    int size = spool.readInt();
                    if (size <= 0 || size > 64 * 1024 * 1024) {
                        break;
                    }
                    long end = pos + 4L + size;
                    if (end > length) {
                        break;
                    }
                    pos = end;
                }
            }
            if (pos < length) {
                log.warn("Truncating {} byte(s) of an incomplete fan-out record at the tail"
                        + " of {}", length - pos, logPath);
                spool.setLength(pos);
            }
        }

        private long readOffset() {
            try {
                if (!Files.exists(offsetPath)) {
                    return 0L;
                }
                return Long.parseLong(Files.readString(offsetPath).trim());
            } catch (IOException | NumberFormatException e) {
                log.warn("Fan-out spool offset '{}' unreadable; replaying from the start: {}",
                        group, e.toString());
                return 0L;
            }
        }

        /** Appends one already-framed batch with a single seek, write and fsync. */
        synchronized void appendFrame(byte[] frame, int frameLength) {
            if (closed) {
                throw new IllegalStateException("subscription '" + group + "' is closed");
            }
            try {
                long current = size;
                if (current + frameLength > maxBytesPerTarget) {
                    throw new IllegalStateException("fan-out spool for target '" + group
                            + "' reached its " + maxBytesPerTarget + "-byte cap; the target is"
                            + " too far behind (or dead) — fix it, then restart the group");
                }
                if (!capWarned && current > maxBytesPerTarget * 4 / 5) {
                    capWarned = true;
                    log.warn("Fan-out spool for target '{}' passed 80% of its {}-byte cap"
                            + " ({} byte(s)); the target is falling behind", group,
                            maxBytesPerTarget, current);
                }
                spool.seek(current);
                spool.write(frame, 0, frameLength);
                // Durable before the capture advances its persisted anchor: a crash after
                // the position write must not leave a torn/missing spool record.
                spool.getFD().sync();
                size = current + frameLength;
                // Wake a poller parked on the end of the file; without this every target
                // worker would busy-spin at EOF instead of sleeping between records.
                notifyAll();
            } catch (IOException e) {
                throw new IllegalStateException("could not append to the fan-out spool for '"
                        + group, e);
            }
        }

        @Override
        public String group() {
            return group;
        }

        @Override
        public boolean failed() {
            return failure != null;
        }

        void markFailed(RuntimeException e) {
            if (failure == null) {
                failure = e;
                log.error("Fan-out spool for target '{}' stopped accepting events: {}",
                        group, e.getMessage());
                // The capture keeps advancing for the healthy targets, so the events this
                // target missed are gone from the stream. The marker makes the next start
                // re-baseline instead of resuming and pretending nothing happened.
                try {
                    Files.writeString(directory.resolve(group + ".failed"),
                            e.getMessage() == null ? e.toString() : e.getMessage());
                } catch (IOException marker) {
                    log.warn("Could not write the fan-out rebaseline marker for '{}': {}",
                            group, marker.toString());
                }
            }
        }

        @Override
        public synchronized ChangeEvent poll(Duration timeout) throws InterruptedException {
            if (closed) {
                return null;
            }
            if (failure != null) {
                throw new FanoutFatalTargetException("fan-out spool for target '" + group
                        + "' is no longer writable", failure);
            }
            try {
                spool.seek(readPosition);
                int length;
                try {
                    length = spool.readInt();
                } catch (java.io.EOFException eof) {
                    waitForData(timeout);
                    return null;
                }
                if (length <= 0 || length > 64 * 1024 * 1024) {
                    throw new IOException("invalid fan-out record length " + length);
                }
                byte[] bytes = new byte[length];
                long recordStart = readPosition;
                try {
                    spool.readFully(bytes);
                } catch (java.io.EOFException eof) {
                    // The writer has not finished this record yet (or died mid-write and the
                    // tail was not cut at open). Do not consume it: poll again later.
                    spool.seek(recordStart);
                    waitForData(timeout);
                    return null;
                }
                readPosition = spool.getFilePointer();
                return EventCodec.deserialize(bytes);
            } catch (IOException e) {
                // Name the cause in the message: the target panel shows this string, and
                // "could not read the spool" alone hides a decode rejection (an unsupported
                // value type) behind what looks like a disk problem. The same bytes will
                // fail on every rewind, so this is fatal for the run; mark it so the next
                // start re-baselines instead of resuming from the corrupt tail.
                IllegalStateException fatal = new IllegalStateException(
                        "could not read the fan-out spool for '" + group + "': " + e, e);
                markFailed(fatal);
                throw new FanoutFatalTargetException(fatal.getMessage(), e);
            }
        }

        /** Park on the subscription until an append notifies or the poll timeout elapses. */
        private void waitForData(Duration timeout) throws InterruptedException {
            long millis = timeout == null ? 0L : timeout.toMillis();
            if (millis > 0L) {
                wait(millis);
            }
        }

        @Override
        public synchronized void ack(ChangeEvent event) {
            if (event == null) {
                return;
            }
            ackPosition = readPosition;
            try {
                // A crash mid-write must not leave a half-number offset file: write beside
                // it and rename atomically, falling back to a plain replace where the file
                // system refuses atomic moves.
                Path tmp = offsetPath.resolveSibling(offsetPath.getFileName() + ".tmp");
                byte[] offsetBytes = Long.toString(ackPosition)
                        .getBytes(java.nio.charset.StandardCharsets.UTF_8);
                try (FileChannel channel = FileChannel.open(tmp,
                        java.nio.file.StandardOpenOption.CREATE,
                        java.nio.file.StandardOpenOption.WRITE,
                        java.nio.file.StandardOpenOption.TRUNCATE_EXISTING)) {
                    channel.write(ByteBuffer.wrap(offsetBytes));
                    channel.force(true);
                }
                try {
                    Files.move(tmp, offsetPath, java.nio.file.StandardCopyOption.REPLACE_EXISTING,
                            java.nio.file.StandardCopyOption.ATOMIC_MOVE);
                } catch (java.nio.file.AtomicMoveNotSupportedException noAtomic) {
                    Files.move(tmp, offsetPath, java.nio.file.StandardCopyOption.REPLACE_EXISTING);
                }
                forceDirectory(directory);
                // Caught up: the whole file is acknowledged, so truncating it cannot drop
                // unread events and keeps a long-running spool from growing forever.
                if (ackPosition == size && ackPosition > 0) {
                    spool.setLength(0);
                    size = 0;
                    readPosition = 0;
                    ackPosition = 0;
                    Files.writeString(offsetPath, "0");
                }
                if (capWarned && size < maxBytesPerTarget / 2) {
                    capWarned = false;
                }
            } catch (IOException e) {
                try {
                    Files.deleteIfExists(
                            offsetPath.resolveSibling(offsetPath.getFileName() + ".tmp"));
                } catch (IOException cleanup) {
                    e.addSuppressed(cleanup);
                }
                throw new IllegalStateException("could not persist the fan-out offset for '"
                        + group, e);
            }
        }

        @Override
        public synchronized void rewindToAck() {
            readPosition = ackPosition;
        }

        @Override
        public synchronized void close() {
            closed = true;
            try {
                spool.close();
            } catch (IOException e) {
                log.debug("Fan-out spool close failed for '{}': {}", group, e.toString());
            }
        }
    }
}
