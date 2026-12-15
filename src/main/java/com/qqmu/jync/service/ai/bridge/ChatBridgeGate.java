package com.qqmu.jync.service.ai.bridge;

import java.util.ArrayDeque;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;

/**
 * Shared in-process access control for chat-bot callbacks: allowlist matching, per-conversation
 * rate windows, message/event dedupe and failed-verification throttling. One instance belongs
 * to one platform bridge; all maps are bounded or pruned so a public callback cannot grow the
 * heap without limit.
 */
final class ChatBridgeGate {

    private static final long RATE_WINDOW_MS = 60_000L;
    private static final int SEEN_RETENTION = 1024;
    private static final long SEEN_TTL_MS = 3_600_000L;
    private static final int VERIFY_FAILURE_LIMIT = 20;
    private static final int MAP_PRUNE_THRESHOLD = 512;

    /** Access-ordered LRU bounded by SEEN_RETENTION; values carry the acceptance timestamp. */
    private final Map<String, Long> seen = Collections.synchronizedMap(
            new LinkedHashMap<>(128, 0.75f, true) {
                @Override
                protected boolean removeEldestEntry(Map.Entry<String, Long> eldest) {
                    return size() > SEEN_RETENTION;
                }
            });
    private final Map<String, ArrayDeque<Long>> rateWindows = new ConcurrentHashMap<>();
    private final Map<String, ArrayDeque<Long>> verifyFailureWindows =
            new ConcurrentHashMap<>();

    /** Exact, comma-separated allowlist match against any of the supplied platform ids. */
    boolean allowed(String configured, String... ids) {
        if (configured == null || configured.isBlank()) {
            return false;
        }
        Set<String> allowed = new HashSet<>();
        Arrays.stream(configured.split(",")).map(String::trim).filter(s -> !s.isEmpty())
                .forEach(allowed::add);
        if (ids != null) {
            for (String id : ids) {
                if (id != null && allowed.contains(id)) {
                    return true;
                }
            }
        }
        return false;
    }

    /** Per-conversation sliding window; a null/blank key shares the "-" bucket. */
    boolean withinRate(String conversationId, int limit) {
        int effective = Math.max(1, limit);
        String key = conversationId == null || conversationId.isBlank() ? "-" : conversationId;
        ArrayDeque<Long> window = rateWindows.computeIfAbsent(key, k -> new ArrayDeque<>());
        long now = System.currentTimeMillis();
        synchronized (window) {
            while (!window.isEmpty() && now - window.peekFirst() > RATE_WINDOW_MS) {
                window.pollFirst();
            }
            if (window.size() >= effective) {
                return false;
            }
            window.addLast(now);
        }
        if (rateWindows.size() > MAP_PRUNE_THRESHOLD) {
            purgeWindows(rateWindows);
        }
        return true;
    }

    /** True when this message/event id has already been accepted within the retention window. */
    boolean duplicate(String id) {
        if (id == null || id.isBlank()) {
            return false;
        }
        long now = System.currentTimeMillis();
        synchronized (seen) {
            Long previous = seen.get(id);
            if (previous != null && now - previous <= SEEN_TTL_MS) {
                return true;
            }
            seen.put(id, now);
            return false;
        }
    }

    /** Sliding-window throttle for requests that failed signature/token verification. */
    boolean allowVerificationFailure(String clientKey) {
        String key = clientKey == null ? "-" : clientKey;
        ArrayDeque<Long> window = verifyFailureWindows.computeIfAbsent(key,
                k -> new ArrayDeque<>());
        long now = System.currentTimeMillis();
        synchronized (window) {
            while (!window.isEmpty() && now - window.peekFirst() > RATE_WINDOW_MS) {
                window.pollFirst();
            }
            if (window.size() >= VERIFY_FAILURE_LIMIT) {
                return false;
            }
            window.addLast(now);
        }
        if (verifyFailureWindows.size() > MAP_PRUNE_THRESHOLD) {
            purgeWindows(verifyFailureWindows);
        }
        return true;
    }

    private static void purgeWindows(Map<String, ArrayDeque<Long>> windows) {
        long cutoff = System.currentTimeMillis() - RATE_WINDOW_MS;
        windows.entrySet().removeIf(entry -> {
            ArrayDeque<Long> window = entry.getValue();
            synchronized (window) {
                while (!window.isEmpty() && window.peekFirst() < cutoff) {
                    window.pollFirst();
                }
                return window.isEmpty();
            }
        });
    }
}
