package com.qqmu.jync.service.audit;

import java.net.DatagramPacket;
import java.net.DatagramSocket;
import java.net.InetSocketAddress;
import java.net.Socket;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.time.Instant;
import java.util.concurrent.ArrayBlockingQueue;
import java.util.concurrent.ThreadPoolExecutor;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;

import org.springframework.stereotype.Component;

import com.qqmu.jync.model.AuditEvent;
import com.qqmu.jync.service.settings.SecurityPolicyService;

import lombok.extern.slf4j.Slf4j;

/**
 * Ships a copy of each audit row to an external collector (syslog UDP/TCP or an HTTP JSON
 * endpoint) when 系统配置 → 安全加固 enables it.
 *
 * <p>Local auditing never depends on this: rows are committed first, the copy is queued on a
 * bounded single-thread executor and a full queue drops the copy with a throttled warning.
 * Delivery is best-effort — the audit trail of record is still the metadata store.
 */
@Component
@Slf4j
public class AuditForwarder {

    private static final int QUEUE_CAPACITY = 1000;
    private static final int SOCKET_TIMEOUT_MS = 3000;
    private static final long WARN_EVERY_MS = 60_000L;

    private final SecurityPolicyService policy;
    private final ThreadPoolExecutor executor;
    private final AtomicLong dropped = new AtomicLong();
    private final AtomicLong lastWarn = new AtomicLong();

    public AuditForwarder(SecurityPolicyService policy) {
        this.policy = policy;
        this.executor = new ThreadPoolExecutor(1, 1, 0L, TimeUnit.MILLISECONDS,
                new ArrayBlockingQueue<>(QUEUE_CAPACITY), runnable -> {
                    Thread thread = new Thread(runnable, "jync-audit-forward");
                    thread.setDaemon(true);
                    return thread;
                }, (runnable, executor) -> {
                    // DiscardPolicy would drop silently and the counter would never move;
                    // a rejected copy must at least be counted and logged (throttled).
                    dropped.incrementAndGet();
                    warnDropped();
                });
    }

    /** Queues the row; returns immediately even when the collector is unreachable. */
    public void forward(AuditEvent event) {
        if (event == null) {
            return;
        }
        SecurityPolicyService.Policy current = policy.policy();
        if (!current.auditForwardEnabled()
                || current.auditForwardTarget() == null || current.auditForwardTarget().isBlank()) {
            return;
        }
        String line = line(event);
        String target = current.auditForwardTarget();
        String protocol = current.auditForwardProtocol();
        try {
            executor.execute(() -> send(protocol, target, line, event));
        } catch (RuntimeException rejected) {
            dropped.incrementAndGet();
            warnDropped();
        }
    }

    @jakarta.annotation.PreDestroy
    void shutdown() {
        executor.shutdownNow();
    }

    private void send(String protocol, String target, String line, AuditEvent event) {
        try {
            switch (protocol) {
                case "tcp" -> tcp(target, line);
                case "http" -> http(target, event);
                default -> udp(target, line);
            }
        } catch (Exception e) {
            dropped.incrementAndGet();
            warnDropped();
        }
    }

    private static String line(AuditEvent event) {
        long epochSeconds = event.getOccurredAt() == null
                ? Instant.now().getEpochSecond() : event.getOccurredAt().getEpochSecond();
        // RFC 5424: user facility (1) * 8 + informational severity (6) = 14.
        String json = "{\"time\":\"" + Instant.ofEpochSecond(epochSeconds) + "\","
                + "\"actor\":\"" + escape(event.getActor()) + "\","
                + "\"action\":\"" + event.getAction().name() + "\","
                + "\"detail\":\"" + escape(event.getDetail()) + "\"}";
        return "<14>1 " + Instant.ofEpochSecond(epochSeconds) + " - jync - - - " + json;
    }

    private static String escape(String value) {
        if (value == null) {
            return "";
        }
        return value.replace("\\", "\\\\").replace("\"", "\\\"")
                .replace("\n", " ").replace("\r", " ");
    }

    /** Shared: one connection pool for the life of the process, not one handshake per event. */
    private static final HttpClient HTTP_CLIENT = HttpClient.newBuilder()
            .connectTimeout(Duration.ofMillis(SOCKET_TIMEOUT_MS)).build();

    private static void udp(String target, String line) throws Exception {
        InetSocketAddress address = address(target);
        byte[] payload = line.getBytes(StandardCharsets.UTF_8);
        try (DatagramSocket socket = new DatagramSocket()) {
            socket.send(new DatagramPacket(payload, payload.length, address));
        }
    }

    private static void tcp(String target, String line) throws Exception {
        InetSocketAddress address = address(target);
        try (Socket socket = new Socket()) {
            socket.connect(address, SOCKET_TIMEOUT_MS);
            socket.getOutputStream().write((line + "\n").getBytes(StandardCharsets.UTF_8));
            socket.getOutputStream().flush();
        }
    }

    private static void http(String target, AuditEvent event) throws Exception {
        String body = "{\"time\":\"" + event.getOccurredAt() + "\","
                + "\"actor\":\"" + escape(event.getActor()) + "\","
                + "\"action\":\"" + event.getAction().name() + "\","
                + "\"detail\":\"" + escape(event.getDetail()) + "\"}";
        HttpClient client = HTTP_CLIENT;
        HttpRequest request = HttpRequest.newBuilder(URI.create(target))
                .timeout(Duration.ofMillis(SOCKET_TIMEOUT_MS))
                .header("Content-Type", "application/json")
                .POST(HttpRequest.BodyPublishers.ofString(body, StandardCharsets.UTF_8))
                .build();
        int status = client.send(request, HttpResponse.BodyHandlers.discarding()).statusCode();
        if (status < 200 || status >= 300) {
            // A collector that answers 4xx/5xx did not take the event; counting it as
            // delivered would hide a misconfigured SIEM behind a quiet log.
            throw new java.io.IOException("collector answered HTTP " + status);
        }
    }

    private static InetSocketAddress address(String target) {
        String host;
        String port;
        if (target.startsWith("[")) {
            // IPv6 literal: [::1]:514 — splitting at the last inner colon would misparse it.
            int close = target.indexOf(']');
            if (close < 0 || close + 1 >= target.length() || target.charAt(close + 1) != ':') {
                throw new IllegalArgumentException("error.systemConfig.setting.invalid");
            }
            host = target.substring(1, close);
            port = target.substring(close + 2);
        } else {
            int colon = target.lastIndexOf(':');
            if (colon <= 0 || colon == target.length() - 1) {
                throw new IllegalArgumentException("error.systemConfig.setting.invalid");
            }
            host = target.substring(0, colon);
            port = target.substring(colon + 1);
        }
        return new InetSocketAddress(host, Integer.parseInt(port));
    }

    private void warnDropped() {
        long now = System.currentTimeMillis();
        long previous = lastWarn.get();
        if (now - previous > WARN_EVERY_MS && lastWarn.compareAndSet(previous, now)) {
            log.warn("Audit forwarding skipped {} event(s); check the collector at 系统配置 → 安全加固",
                    dropped.getAndSet(0));
        }
    }
}
