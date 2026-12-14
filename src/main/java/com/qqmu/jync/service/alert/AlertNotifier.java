package com.qqmu.jync.service.alert;

import java.io.InputStream;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.time.Instant;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;

import jakarta.annotation.PreDestroy;

import org.springframework.stereotype.Service;

import com.qqmu.jync.model.AlertWebhookFormat;

import lombok.extern.slf4j.Slf4j;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.ObjectMapper;

/**
 * Posts one alert to the configured webhook.
 *
 * <p>Delivery is best-effort and out of band: {@link #send} hands the work to a single daemon
 * thread, so an unreachable chat server can never hold up the evaluator or a sync cycle. The
 * URL is the credential, so it is never written to a log line — only the failure itself is.
 */
@Service
@Slf4j
public class AlertNotifier {

    static final Duration TIMEOUT = Duration.ofSeconds(3);

    /** Enough for a chat platform's verdict envelope; anything larger is not one. */
    static final int MAX_RESPONSE_BYTES = 64 * 1024;

    /** One failure log line per URL per interval: a down channel must not flood the log. */
    static final Duration WARN_INTERVAL = Duration.ofMinutes(10);

    /**
     * WeCom rejects a text message whose {@code content} exceeds 2048 bytes — with HTTP 200 and
     * a non-zero errcode, so the alert would silently disappear.
     */
    static final int WE_COM_MAX_CONTENT_BYTES = 2048;

    private static final ObjectMapper JSON = new ObjectMapper();

    /** One delivery's outcome, shown on the settings page so a silent channel is visible. */
    public record Delivery(Instant at, boolean ok, String detail) {
    }

    /** Beyond this many queued alerts the new alert is dropped visibly instead of growing the queue forever. */
    static final int QUEUE_CAPACITY = 128;
    /** Two transient retries before a delivery is given up; the last outcome stays visible. */
    static final long[] RETRY_DELAYS_MS = {2_000L, 5_000L};

    private final boolean allowPrivateWebhook;
    private final HttpClient client;
    private final ExecutorService executor;
    private final long[] retryDelaysMs;
    private final AtomicReference<Delivery> lastDelivery = new AtomicReference<>();
    private final AtomicReference<String> lastWarnKey = new AtomicReference<>();
    private final AtomicLong lastWarnAt = new AtomicLong();

    public AlertNotifier() {
        this(false);
    }

    /** Spring wiring: the same allow-private switch the save-time validation uses. */
    @org.springframework.beans.factory.annotation.Autowired
    public AlertNotifier(
            @org.springframework.beans.factory.annotation.Value(
                    "${alert.webhook.allow-private:false}") boolean allowPrivateWebhook) {
        this(allowPrivateWebhook, RETRY_DELAYS_MS);
    }

    /** Test seam: zero delays make retry behavior observable without slowing the suite. */
    AlertNotifier(boolean allowPrivateWebhook, long[] retryDelaysMs) {
        this.allowPrivateWebhook = allowPrivateWebhook;
        this.client = HttpClient.newBuilder().connectTimeout(TIMEOUT).build();
        this.retryDelaysMs = retryDelaysMs.clone();
        this.executor = new java.util.concurrent.ThreadPoolExecutor(1, 1, 0L,
                java.util.concurrent.TimeUnit.MILLISECONDS,
                new java.util.concurrent.ArrayBlockingQueue<>(QUEUE_CAPACITY),
                runnable -> {
                    Thread thread = new Thread(runnable, "jync-alert-webhook");
                    thread.setDaemon(true);
                    return thread;
                },
                (runnable, pool) -> {
                    // Never block the evaluator, and never grow without bound. The drop is
                    // visible in the same "last delivery" line the settings page shows.
                    lastDelivery.set(new Delivery(Instant.now(), false,
                            "delivery queue full; alert dropped"));
                    warnOnce("queue-full", "alert webhook queue is full; an alert was dropped");
                });
    }

    /** The most recent delivery attempt, or {@code null} before the first one. */
    public Delivery lastDelivery() {
        return lastDelivery.get();
    }

    /** Queues the alert; returns immediately. */
    public void send(String url, AlertWebhookFormat format, String text) {
        send(url, format, null, text);
    }

    /** The channel path with the optional DingTalk/Feishu signing secret. */
    public void send(String url, AlertWebhookFormat format, String secret, String text) {
        executor.execute(() -> sendWithRetry(url, format, secret, text));
    }

    /**
     * The asynchronous channel retries transient failures a couple of times. Event alerts
     * (skipped DDL, drift, a repaired table) and completion notices are sent once; without
     * this a single timeout silently lost them. A platform verdict (bad sign/keyword) and
     * 4xx responses are not retried — they will fail the same way.
     */
    private void sendWithRetry(String url, AlertWebhookFormat format, String secret, String text) {
        Delivery delivery = deliver(url, format, secret, text);
        for (int attempt = 0; !delivery.ok() && attempt < retryDelaysMs.length
                && retryable(delivery); attempt++) {
            try {
                Thread.sleep(retryDelaysMs[attempt]);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                return;
            }
            delivery = deliver(url, format, secret, text);
        }
    }

    static boolean retryable(Delivery delivery) {
        String detail = delivery == null ? null : delivery.detail();
        if (detail == null) {
            return false;
        }
        if (detail.startsWith("HTTP ")) {
            try {
                int status = Integer.parseInt(detail.substring(5).trim());
                return status == 408 || status == 429 || status >= 500;
            } catch (NumberFormatException e) {
                return false;
            }
        }
        String lower = detail.toLowerCase(java.util.Locale.ROOT);
        return lower.contains("timeout") || lower.contains("timed out")
                || lower.contains("connect") || lower.contains("network")
                || lower.contains("temporary");
    }

    /**
     * Posts synchronously and reports whether the endpoint accepted the message.
     *
     * <p>Used by the settings page's test button, which must tell the administrator now whether
     * the URL works. Every failure is swallowed into {@code false}: an alert channel that is
     * down is never allowed to break the caller.
     */
    public boolean sendNow(String url, AlertWebhookFormat format, String text) {
        return sendNow(url, format, null, text);
    }

    public boolean sendNow(String url, AlertWebhookFormat format, String secret, String text) {
        return deliver(url, format, secret, text).ok();
    }

    /**
     * The test-send face: same delivery, but the caller gets the platform's own verdict —
     * a DingTalk 310000 "keyword mismatch" belongs on the settings page next to the test
     * button, not only in the delivery history line.
     */
    public Delivery sendTest(String url, AlertWebhookFormat format, String text) {
        return sendTest(url, format, null, text);
    }

    public Delivery sendTest(String url, AlertWebhookFormat format, String secret, String text) {
        return deliver(url, format, secret, text);
    }

    /**
     * Synchronous delivery for callers that are NOT the alert channel: the AI digest needs the
     * verdict before deciding whether to mark the day as sent, and chat replies must not
     * overwrite the settings page's "last delivery" line (which belongs to real alerts).
     */
    public Delivery deliverQuiet(String url, AlertWebhookFormat format, String secret,
                                 String text) {
        return deliver(url, format, secret, text, false);
    }

    private Delivery deliver(String url, AlertWebhookFormat format, String secret, String text) {
        return deliver(url, format, secret, text, true);
    }

    private Delivery deliver(String url, AlertWebhookFormat format, String secret, String text,
                             boolean record) {
        if (!addressStillAllowed(url)) {
            Delivery refused = new Delivery(Instant.now(), false,
                    "webhook address refused by policy");
            if (record) {
                lastDelivery.set(refused);
            }
            return refused;
        }
        Delivery delivery;
        try {
            String target = signedUrl(format, url, secret);
            HttpRequest request = HttpRequest.newBuilder()
                    .uri(URI.create(target))
                    .timeout(TIMEOUT)
                    .header("Content-Type", "application/json; charset=UTF-8")
                    .POST(HttpRequest.BodyPublishers.ofString(
                            payload(format, text, secret), StandardCharsets.UTF_8))
                    .build();
            HttpResponse<InputStream> response = client.send(request,
                    HttpResponse.BodyHandlers.ofInputStream());
            String body;
            try (InputStream stream = response.body()) {
                body = new String(stream.readNBytes(MAX_RESPONSE_BYTES),
                        StandardCharsets.UTF_8);
            }
            int status = response.statusCode();
            delivery = status < 200 || status >= 300
                    ? new Delivery(Instant.now(), false, "HTTP " + status)
                    : verdict(format, body);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            delivery = new Delivery(Instant.now(), false, "interrupted");
        } catch (Exception e) {
            delivery = new Delivery(Instant.now(), false,
                    detailOf(e, url));
        }
        if (record) {
            lastDelivery.set(delivery);
        }
        if (!delivery.ok()) {
            warnOnce(url, delivery.detail());
        }
        return delivery;
    }

    /**
     * The verdict for a 2xx response.
     *
     * <p>The chat platforms answer a rejected message with HTTP 200 and put the reason in the
     * body ({@code errcode}/{@code code}); trusting the status alone reported a dropped alert
     * as delivered. A body that is empty, not JSON, or carries no such field cannot be judged
     * and is accepted — the generic format has no agreed envelope at all.
     */
    private static Delivery verdict(AlertWebhookFormat format, String body) {
        if (body == null || body.isBlank()) {
            return new Delivery(Instant.now(), true, null);
        }
        try {
            JsonNode root = JSON.readTree(body);
            if (root == null || !root.isObject()) {
                return new Delivery(Instant.now(), true, null);
            }
            // Feishu has two bot envelopes: older {@code code}/{@code msg}, newer
            // {@code StatusCode}/{@code StatusMessage}. Reading only "code" accepted a
            // rejected newer response as delivered.
            String field = null;
            JsonNode code = null;
            if (format == AlertWebhookFormat.FEISHU) {
                for (String candidate : new String[] {"code", "StatusCode"}) {
                    JsonNode node = root.get(candidate);
                    if (node != null && node.isNumber()) {
                        field = candidate;
                        code = node;
                        break;
                    }
                }
            } else if (format == AlertWebhookFormat.DING_TALK
                    || format == AlertWebhookFormat.WE_COM) {
                code = root.get("errcode");
                field = "errcode";
            }
            if (code == null || !code.isNumber()) {
                return new Delivery(Instant.now(), true, null);
            }
            if (code.asInt() == 0) {
                return new Delivery(Instant.now(), true, null);
            }
            String reason = firstText(root, "errmsg", "msg", "message", "StatusMessage");
            return new Delivery(Instant.now(), false,
                    field + " " + code.asInt() + (reason == null ? "" : ": " + reason));
        } catch (RuntimeException e) {
            return new Delivery(Instant.now(), true, null);
        }
    }

    private static String firstText(JsonNode root, String... fields) {
        for (String field : fields) {
            JsonNode node = root.get(field);
            if (node != null && node.isString() && !node.asString().isBlank()) {
                return truncate(node.asString());
            }
        }
        return null;
    }

    /** Keeps a platform message on one line and small enough for the settings page. */
    static String truncate(String value) {
        String flat = value.replaceAll("[\\r\\n\\t]+", " ").trim();
        if (flat.length() <= 200) {
            return flat;
        }
        int end = 200;
        if (Character.isHighSurrogate(flat.charAt(end - 1))) {
            // The cut is a UTF-16 offset: landing between the halves of a surrogate pair would
            // leave an unpaired surrogate — a replacement glyph on the page, and a character
            // some JSON writers refuse to encode. Drop the pair rather than half of it.
            end--;
        }
        return flat.substring(0, end) + "…";
    }

    /**
     * A failed delivery is an operator-visible event, but a channel that is down would write a
     * line every evaluation. One line per URL per {@link #WARN_INTERVAL} is the compromise; the
     * settings page shows the most recent outcome regardless.
     */
    private void warnOnce(String url, String detail) {
        long now = System.currentTimeMillis();
        // A hash keeps the credential-bearing URL out of both the log and the key.
        String key = Integer.toHexString(url.hashCode());
        String previous = lastWarnKey.get();
        long previousAt = lastWarnAt.get();
        if (key.equals(previous) && now - previousAt < WARN_INTERVAL.toMillis()) {
            return;
        }
        lastWarnKey.set(key);
        lastWarnAt.set(now);
        log.warn("Alert webhook delivery failed: {}", detail);
    }

    /** Never echoes the URL: it is the room's secret token. */
    private static String detailOf(Exception e, String url) {
        String message = e.getMessage();
        if (message == null) {
            return e.getClass().getSimpleName();
        }
        return e.getClass().getSimpleName() + ": " + message.replace(url, "<webhook>");
    }

    /**
     * DingTalk's "加签" mode: the timestamp (milliseconds) and an HMAC-SHA256 of
     * {@code timestamp + "\n" + secret} (base64, then URL-encoded) ride as query parameters.
     * The algorithm is the platform's protocol requirement — it does not follow the national
     * crypto suite; SM4/SM3 govern our stored secrets and Jync's own webhook headers.
     */
    static String signedUrl(AlertWebhookFormat format, String url, String secret) {
        if (format != AlertWebhookFormat.DING_TALK || secret == null || secret.isBlank()) {
            return url;
        }
        long timestamp = System.currentTimeMillis();
        String sign = base64HmacSha256(secret, timestamp + "\n" + secret);
        String separator = url.contains("?") ? "&" : "?";
        return url + separator + "timestamp=" + timestamp + "&sign="
                + java.net.URLEncoder.encode(sign, StandardCharsets.UTF_8);
    }

    /**
     * Feishu's counterpart: the timestamp (seconds) and sign live in the JSON body. Feishu
     * signs with KEY = {@code timestamp + "\n" + secret} and an EMPTY message — the DingTalk
     * scheme (key=secret, message=timestamp+"\n"+secret) is always rejected with 19021.
     */
    private static String feishuSignFields(String secret) {
        long timestamp = System.currentTimeMillis() / 1000L;
        String sign = base64HmacSha256(timestamp + "\n" + secret, "");
        return "\"timestamp\":\"" + timestamp + "\",\"sign\":\"" + escape(sign) + "\",";
    }

    static String base64HmacSha256(String secret, String message) {
        try {
            javax.crypto.Mac mac = javax.crypto.Mac.getInstance("HmacSHA256");
            mac.init(new javax.crypto.spec.SecretKeySpec(
                    secret.getBytes(StandardCharsets.UTF_8), "HmacSHA256"));
            return java.util.Base64.getEncoder()
                    .encodeToString(mac.doFinal(message.getBytes(StandardCharsets.UTF_8)));
        } catch (java.security.GeneralSecurityException e) {
            throw new IllegalStateException("HMAC-SHA256 is unavailable", e);
        }
    }

    /** The JSON body for one message, in the selected product's envelope. */
    static String payload(AlertWebhookFormat format, String text) {
        return payload(format, text, null);
    }

    static String payload(AlertWebhookFormat format, String text, String secret) {
        String content = format == AlertWebhookFormat.WE_COM
                ? fitBytes(text, WE_COM_MAX_CONTENT_BYTES) : text;
        String escaped = escape(content);
        switch (format) {
            case WE_COM:
            case DING_TALK:
                return "{\"msgtype\":\"text\",\"text\":{\"content\":\"" + escaped + "\"}}";
            case FEISHU:
                String signFields = secret == null || secret.isBlank()
                        ? "" : feishuSignFields(secret);
                return "{" + signFields + "\"msg_type\":\"text\",\"content\":{\"text\":\""
                        + escaped + "\"}}";
            case GENERIC:
            default:
                return "{\"event\":\"jync.alert\",\"text\":\"" + escaped + "\"}";
        }
    }

    /**
     * Cuts a message to fit a byte limit, ending on a code-point boundary so the result is still
     * valid UTF-8, and marking the cut so the reader knows the alert continues.
     */
    static String fitBytes(String text, int maxBytes) {
        if (text == null) {
            return "";
        }
        byte[] bytes = text.getBytes(StandardCharsets.UTF_8);
        if (bytes.length <= maxBytes) {
            return text;
        }
        int end = maxBytes - "…".getBytes(StandardCharsets.UTF_8).length;
        // A continuation byte (10xxxxxx) means the cut landed inside a character.
        while (end > 0 && (bytes[end] & 0xC0) == 0x80) {
            end--;
        }
        return new String(bytes, 0, end, StandardCharsets.UTF_8) + "…";
    }

    /** Minimal JSON string escaping — enough for the text field of a fixed envelope. */
    static String escape(String value) {
        if (value == null) {
            return "";
        }
        StringBuilder out = new StringBuilder(value.length() + 16);
        for (int i = 0; i < value.length(); i++) {
            char c = value.charAt(i);
            switch (c) {
                case '"' -> out.append("\\\"");
                case '\\' -> out.append("\\\\");
                case '\n' -> out.append("\\n");
                case '\r' -> out.append("\\r");
                case '\t' -> out.append("\\t");
                default -> {
                    if (c < 0x20) {
                        out.append(String.format("\\u%04x", (int) c));
                    } else {
                        out.append(c);
                    }
                }
            }
        }
        return out.toString();
    }

    @PreDestroy
    public void shutdown() {
        executor.shutdownNow();
    }

    /**
     * The stored URL was validated when it was saved, but alerts fire hours or days later:
     * DNS may now answer with a link-local/metadata/RFC1918 address (rebinding), and the
     * allow-private toggle was frozen at save time. Re-resolve immediately before
     * connecting and refuse the send when any answer violates the current policy. An
     * unresolvable host is still attempted — the POST will fail anyway, and an intranet
     * webhook may legitimately be unresolvable from this node.
     */
    private boolean addressStillAllowed(String url) {
        try {
            WebhookAddressPolicy.check(
                    java.net.InetAddress.getAllByName(java.net.URI.create(url).getHost()),
                    allowPrivateWebhook);
            return true;
        } catch (java.net.UnknownHostException e) {
            return true;
        } catch (IllegalArgumentException e) {
            log.warn("Refusing an alert webhook whose address no longer passes the policy: {}",
                    e.getMessage());
            return false;
        }
    }
}
