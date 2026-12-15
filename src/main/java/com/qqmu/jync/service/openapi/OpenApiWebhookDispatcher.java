package com.qqmu.jync.service.openapi;

import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.time.Instant;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.ArrayBlockingQueue;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.ThreadPoolExecutor;
import java.util.concurrent.TimeUnit;

import javax.crypto.Mac;
import javax.crypto.spec.SecretKeySpec;

import jakarta.annotation.PreDestroy;

import org.springframework.context.event.EventListener;
import org.springframework.stereotype.Component;

import com.qqmu.jync.model.ApiWebhook;
import com.qqmu.jync.repository.ApiWebhookRepository;
import com.qqmu.jync.util.CryptoUtil;

import lombok.extern.slf4j.Slf4j;
import tools.jackson.databind.ObjectMapper;

/**
 * Fans run-lifecycle events out to the subscribed webhook endpoints.
 *
 * <p>Delivery runs on one daemon thread so a slow receiver can never sit on an engine thread;
 * a full queue drops the event with a warning instead of growing without bound. Each attempt
 * signs the raw body with the endpoint secret (HMAC-SHA256, hex, header
 * {@code X-Jync-Signature}) and retries twice with a short backoff. There is deliberately no
 * durable outbox: receivers that stay down miss the event and reconcile through the read API,
 * which is the documented contract.
 */
@Slf4j
@Component
public class OpenApiWebhookDispatcher {

    public static final String SIGNATURE_HEADER = "X-Jync-Signature";
    /**
     * 国密套件下并行发出的 HMAC-SM3 签名头。旧头保持不变：开关一开就悄悄换签名会让所有
     * 现有消费方立刻验签失败，所以两个头同时存在，由消费方自行选择。
     */
    public static final String SIGNATURE_HEADER_V2 = "X-Jync-Signature-V2";
    public static final String EVENT_HEADER = "X-Jync-Event";
    public static final String DELIVERY_HEADER = "X-Jync-Delivery";
    private static final long[] BACKOFF_MS = {500L, 2_000L};

    private final ApiWebhookRepository webhooks;
    private final CryptoUtil crypto;
    /** Optional so hand-built tests keep their constructor; absent reads as the default suite. */
    @org.springframework.beans.factory.annotation.Autowired(required = false)
    private com.qqmu.jync.config.SyncProperties properties;
    /** Runtime suite switch (系统配置); absent reads the yml value. */
    @org.springframework.beans.factory.annotation.Autowired(required = false)
    private com.qqmu.jync.service.settings.CryptoSuiteResolver suiteResolver;
    private final ObjectMapper objectMapper;
    private final HttpClient http = HttpClient.newBuilder()
            .connectTimeout(Duration.ofSeconds(5)).build();
    /**
     * One delivery thread with a bounded queue: a dead receiver costs up to ~32s per event,
     * so an unbounded queue would be an OOM waiting for the outage to end. Overflow drops the
     * event with a warning — receivers reconcile through the read API.
     */
    private final ExecutorService sender = new ThreadPoolExecutor(1, 1, 0L,
            TimeUnit.MILLISECONDS, new ArrayBlockingQueue<>(500), runnable -> {
                Thread thread = new Thread(runnable, "jync-webhook");
                thread.setDaemon(true);
                return thread;
            }, (runnable, executor) -> {
                log.warn("Webhook queue is full; dropping an event delivery");
                // execute() otherwise returns normally, and the caller could not tell a
                // dropped test from a queued one. Event publishing swallows this.
                throw new RejectedExecutionException("webhook delivery queue is full");
            });

    /**
     * One single-thread lane per webhook: deliveries to one endpoint keep their order, but a
     * hung receiver can no longer stall every other subscription behind it on the shared
     * sender thread. Idle lanes die after a minute; deleted webhooks are pruned on delivery.
     */
    private final Map<Long, ThreadPoolExecutor> lanes = new ConcurrentHashMap<>();

    private ThreadPoolExecutor lane(Long webhookId) {
        return lanes.computeIfAbsent(webhookId, id -> {
            ThreadPoolExecutor executor = new ThreadPoolExecutor(1, 1, 60L, TimeUnit.SECONDS,
                    new ArrayBlockingQueue<>(64), runnable -> {
                        Thread thread = new Thread(runnable, "jync-webhook-" + id);
                        thread.setDaemon(true);
                        return thread;
                    }, (runnable, rejected) -> {
                        log.warn("Webhook {} lane is full; dropping a delivery", id);
                        throw new RejectedExecutionException("webhook lane full");
                    });
            executor.allowCoreThreadTimeOut(true);
            return executor;
        });
    }

    public OpenApiWebhookDispatcher(ApiWebhookRepository webhooks, CryptoUtil crypto,
                                    ObjectMapper objectMapper) {
        this.webhooks = webhooks;
        this.crypto = crypto;
        this.objectMapper = objectMapper;
    }

    @PreDestroy
    void shutdown() {
        sender.shutdownNow();
        lanes.values().forEach(ThreadPoolExecutor::shutdownNow);
        lanes.clear();
    }

    @EventListener
    public void onEvent(OpenApiEvent event) {
        try {
            sender.execute(() -> deliver(event));
        } catch (RejectedExecutionException e) {
            // Already logged by the rejection handler; the engine must not see backpressure
            // from a slow webhook receiver.
        }
    }

    /**
     * The management page's "send a test" button; bypasses the event subscription and answers
     * immediately — a dead receiver must not hold the admin request for its retries.
     *
     * @return false when the bounded queue is full, so the page can say the test was not
     *         queued instead of flashing a success that never happened
     */
    public boolean sendTestAsync(ApiWebhook webhook) {
        try {
            lane(webhook.getId()).execute(() -> sendTest(webhook));
            return true;
        } catch (RejectedExecutionException e) {
            log.warn("Webhook test delivery dropped: the endpoint lane is full");
            return false;
        }
    }

    /** Synchronous variant kept for tests; the page always uses the queued form. */
    void sendTest(ApiWebhook webhook) {
        sendOne(webhook, new OpenApiEvent("webhook.test", "system", null, null, true,
                Map.of()));
    }

    private void deliver(OpenApiEvent event) {
        List<ApiWebhook> enabled = webhooks.findByEnabledTrue();
        // Lanes of deleted webhooks must not accumulate forever. Prune against ALL enabled
        // webhooks, not the ones subscribed to this event type: pruning by subscription
        // would drop (and orphan) the lane of every endpoint that ignores this event.
        java.util.Set<Long> enabledIds = new java.util.HashSet<>();
        enabled.forEach(webhook -> enabledIds.add(webhook.getId()));
        lanes.entrySet().removeIf(entry -> {
            if (enabledIds.contains(entry.getKey())) {
                return false;
            }
            entry.getValue().shutdownNow();
            return true;
        });
        List<ApiWebhook> subscribed = enabled.stream()
                .filter(webhook -> subscribed(webhook, event.type()))
                .toList();
        for (ApiWebhook webhook : subscribed) {
            try {
                lane(webhook.getId()).execute(() -> sendOne(webhook, event));
            } catch (RejectedExecutionException e) {
                // Logged by the lane's rejection handler; other endpoints still get theirs.
            }
        }
    }

    private void sendOne(ApiWebhook webhook, OpenApiEvent event) {
        Map<String, Object> payload = new LinkedHashMap<>();
        String delivery = UUID.randomUUID().toString();
        payload.put("event", event.type());
        payload.put("at", Instant.now().toString());
        payload.put("delivery", delivery);
        Map<String, Object> data = new LinkedHashMap<>();
        data.put("entityType", event.entityType());
        data.put("entityId", event.entityId());
        data.put("runId", event.runId());
        data.put("success", event.success());
        if (event.data() != null) {
            data.putAll(event.data());
        }
        payload.put("data", data);
        String body = objectMapper.writeValueAsString(payload);
        String secret;
        try {
            secret = webhook.getSecretEnc() == null ? null
                    : crypto.decrypt(webhook.getSecretEnc());
        } catch (RuntimeException e) {
            // A webhook created under a key this instance no longer holds cannot be
            // signed; record it instead of letting the lane worker die silently.
            log.warn("Open API webhook {} secret cannot be decrypted; delivery skipped: {}",
                    webhook.getId(), e.getMessage());
            record(webhook, 0, "error.openapi.webhook.secretUnreadable");
            return;
        }
        int attempt = 0;
        while (true) {
            int status = post(webhook.getUrl(), body, secret, event.type(), delivery);
            if (status >= 200 && status < 300) {
                record(webhook, status, null);
                return;
            }
            if (attempt >= BACKOFF_MS.length) {
                record(webhook, status, "error.openapi.webhook.failed:" + status);
                return;
            }
            try {
                Thread.sleep(BACKOFF_MS[attempt]);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                record(webhook, status, "error.openapi.webhook.failed:interrupted");
                return;
            }
            attempt++;
        }
    }

    @org.springframework.beans.factory.annotation.Value("${alert.webhook.allow-private:false}")
    private boolean allowPrivateWebhook;

    /** Host only: the path/query of a webhook URL often contains its secret token. */
    private static String hostOf(String url) {
        try {
            String host = java.net.URI.create(url).getHost();
            return host == null ? "?" : host;
        } catch (RuntimeException e) {
            return "?";
        }
    }

    private int post(String url, String body, String secret, String eventType, String delivery) {
        // Same guard as the alert webhooks, re-resolved per delivery so a DNS answer cannot
        // be rebound between the save-time check and the send. A refused endpoint counts as
        // a failed delivery (the retry loop above stops at a zero status).
        try {
            com.qqmu.jync.service.alert.WebhookAddressPolicy.check(
                    java.net.InetAddress.getAllByName(URI.create(url).getHost()),
                    allowPrivateWebhook);
        } catch (Exception refused) {
            org.slf4j.LoggerFactory.getLogger(OpenApiWebhookDispatcher.class)
                    .warn("Open API webhook target refused for delivery: {}", refused.getMessage());
            return 0;
        }
        try {
            HttpRequest.Builder builder = HttpRequest.newBuilder(URI.create(url))
                    .timeout(Duration.ofSeconds(10))
                    .header("Content-Type", "application/json")
                    .header(EVENT_HEADER, eventType)
                    // 文档与 i18n 帮助都写了这个头；此前只在 body 里有 delivery，头一直
                    // 缺着，接收方按文档做幂等会拿不到。
                    .header(DELIVERY_HEADER, delivery)
                    .POST(HttpRequest.BodyPublishers.ofString(body, StandardCharsets.UTF_8));
            if (secret != null && !secret.isBlank()) {
                builder.header(SIGNATURE_HEADER, sign(body, secret));
                com.qqmu.jync.service.settings.CryptoSuiteResolver resolver = suiteResolver;
                boolean gm = resolver != null ? resolver.gm()
                        : properties != null
                                && "gm".equalsIgnoreCase(properties.getCryptoSuite());
                if (gm) {
                    builder.header(SIGNATURE_HEADER_V2, "sm3=" + signSm3(body, secret));
                }
            }
            HttpResponse<Void> response = http.send(builder.build(),
                    HttpResponse.BodyHandlers.discarding());
            return response.statusCode();
        } catch (RuntimeException | java.io.IOException e) {
            // The URL is a bearer credential for many receivers (token in the path); log
            // only the host, like AlertNotifier.
            log.debug("Webhook delivery to {} failed: {}", hostOf(url), e.toString());
            return -1;
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            return -1;
        }
    }

    /** HMAC-SM3 in hex; the v2 header prefixes it with {@code sm3=} so consumers can tell. */
    public static String signSm3(String body, String secret) {
        com.qqmu.jync.util.CryptoProviders.ensure();
        try {
            javax.crypto.Mac mac = javax.crypto.Mac.getInstance("HmacSM3",
                    org.bouncycastle.jce.provider.BouncyCastleProvider.PROVIDER_NAME);
            mac.init(new javax.crypto.spec.SecretKeySpec(
                    secret.getBytes(StandardCharsets.UTF_8), "HmacSM3"));
            byte[] raw = mac.doFinal(body.getBytes(StandardCharsets.UTF_8));
            StringBuilder sb = new StringBuilder(raw.length * 2);
            for (byte b : raw) {
                sb.append(Character.forDigit((b >> 4) & 0xF, 16));
                sb.append(Character.forDigit(b & 0xF, 16));
            }
            return sb.toString();
        } catch (Exception e) {
            throw new IllegalStateException("HMAC-SM3 is unavailable", e);
        }
    }

    public static String sign(String body, String secret) {
        try {
            Mac mac = Mac.getInstance("HmacSHA256");
            mac.init(new SecretKeySpec(secret.getBytes(StandardCharsets.UTF_8), "HmacSHA256"));
            byte[] raw = mac.doFinal(body.getBytes(StandardCharsets.UTF_8));
            StringBuilder sb = new StringBuilder(raw.length * 2);
            for (byte b : raw) {
                sb.append(Character.forDigit((b >> 4) & 0xF, 16));
                sb.append(Character.forDigit(b & 0xF, 16));
            }
            return sb.toString();
        } catch (Exception e) {
            throw new IllegalStateException("HMAC-SHA256 is unavailable", e);
        }
    }

    private void record(ApiWebhook webhook, int status, String error) {
        try {
            // Re-read before writing: the row may have been disabled or deleted while the
            // retries were in flight, and a stale full-row save would resurrect it.
            ApiWebhook fresh = webhooks.findById(webhook.getId()).orElse(null);
            if (fresh == null) {
                return;
            }
            fresh.setLastSentAt(Instant.now());
            fresh.setLastStatus(status);
            fresh.setLastError(error);
            webhooks.save(fresh);
        } catch (RuntimeException e) {
            log.debug("Could not record the webhook delivery state: {}", e.getMessage());
        }
    }

    static boolean subscribed(ApiWebhook webhook, String type) {
        for (String part : webhook.getEvents().split(",")) {
            String value = part.trim();
            if (value.equals("*") || value.equals(type)) {
                return true;
            }
        }
        return false;
    }
}
