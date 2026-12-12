package com.qqmu.jync.service.ai.bridge;

import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.util.ArrayDeque;
import java.util.Arrays;
import java.util.Base64;
import java.util.HashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.RejectedExecutionException;
import java.util.function.Predicate;

import javax.crypto.Mac;
import javax.crypto.spec.SecretKeySpec;

import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.context.MessageSource;
import org.springframework.stereotype.Component;

import com.qqmu.jync.model.AlertWebhookFormat;
import com.qqmu.jync.model.UserRole;
import com.qqmu.jync.service.ai.support.SupportAssistantService;
import com.qqmu.jync.service.alert.AlertNotifier;
import com.qqmu.jync.service.ai.support.SupportChatRequest;
import com.qqmu.jync.service.ai.support.SupportSink;
import com.qqmu.jync.service.auth.AccessGuard;

import lombok.extern.slf4j.Slf4j;

/**
 * 钉钉机器人「接收消息」回调的只读问答桥。
 *
 * <p>安全模型：
 * <ul>
 *   <li>回调地址是公开的（钉钉服务器发来），因此入口只信签名：{@code timestamp} 头与
 *       {@code sign = Base64(HMAC-SHA256(timestamp + "\n" + appSecret))}，时间戳只接受
 *       一小时内的请求，签名比较用常量时间；</li>
 *   <li>会话/提问人必须在白名单内（留空即全部拒绝）；</li>
 *   <li>每个会话每分钟限几条问题（AI 调用有成本，也是防刷的第一道闸）；</li>
 *   <li>工具集会再过滤一层：control / draft 这类写操作工具对聊天入口完全不可见，
 *       即使模型凭空给出名字也不会执行——写操作只能去 Jync 页面完成。</li>
 * </ul>
 *
 * <p>钉钉要求回调快速应答，因此这里只做验签与入队，答案在后台生成后经
 * {@code sessionWebhook} 回发；同一 msgId 只处理一次（钉钉会重试）。
 */
@Component
@Slf4j
public class DingTalkRobotBridge {

    /** DingTalk signs timestamp + "\n" + secret; anything older than this is refused. */
    private static final long MAX_SKEW_MS = 3_600_000L;
    private static final long RATE_WINDOW_MS = 60_000L;
    private static final int SEEN_RETENTION = 1024;
    private static final int MAX_REPLY_CHARS = 3_000;

    public record RobotMessage(String conversationId, String messageId, String senderNick,
                               String senderStaffId, String sessionWebhook, String text) {
    }

    public record Outcome(boolean accepted, String reason) {
        static Outcome yes() {
            return new Outcome(true, "ok");
        }

        static Outcome no(String reason) {
            return new Outcome(false, reason);
        }
    }

    private final AiBridgeSettings bridgeSettings;
    private final SupportAssistantService assistant;
    private final MessageSource messages;
    private final AlertNotifier notifier;
    private final ExecutorService workers;

    private final Map<String, Long> seenMessages = new ConcurrentHashMap<>();
    private final Map<String, ArrayDeque<Long>> rateWindows = new ConcurrentHashMap<>();
    private final Map<String, ArrayDeque<Long>> verifyFailureWindows = new ConcurrentHashMap<>();

    @Autowired
    public DingTalkRobotBridge(AiBridgeSettings bridgeSettings, SupportAssistantService assistant,
                               MessageSource messages, AlertNotifier notifier) {
        this(bridgeSettings, assistant, messages, notifier, defaultWorkers());
    }

    /** Two answering threads with a bounded queue: a burst parks, it does not grow a heap. */
    private static ExecutorService defaultWorkers() {
        java.util.concurrent.ThreadFactory factory = runnable -> {
            Thread thread = new Thread(runnable, "jync-dingtalk-bridge");
            thread.setDaemon(true);
            return thread;
        };
        return new java.util.concurrent.ThreadPoolExecutor(2, 2, 0L,
                java.util.concurrent.TimeUnit.MILLISECONDS,
                new java.util.concurrent.ArrayBlockingQueue<>(64), factory,
                new java.util.concurrent.ThreadPoolExecutor.AbortPolicy());
    }

    /** Test seam: a direct executor makes the asynchronous answer run inline. */
    DingTalkRobotBridge(AiBridgeSettings bridgeSettings, SupportAssistantService assistant,
                        MessageSource messages, AlertNotifier notifier,
                        ExecutorService workers) {
        this.bridgeSettings = bridgeSettings;
        this.assistant = assistant;
        this.messages = messages;
        this.notifier = notifier;
        this.workers = workers;
    }

    @jakarta.annotation.PreDestroy
    void shutdown() {
        workers.shutdownNow();
    }

    public boolean isEnabled() {
        return bridgeSettings.enabled();
    }

    /** {@code sign = Base64(HMAC-SHA256(timestamp + "\n" + appSecret))}, constant-time compare. */
    public boolean verify(String timestamp, String sign) {
        if (timestamp == null || sign == null || timestamp.isBlank()) {
            return false;
        }
        String secret = bridgeSettings.appSecret();
        if (secret == null || secret.isBlank()) {
            return false;
        }
        long ts;
        try {
            ts = Long.parseLong(timestamp.trim());
        } catch (NumberFormatException e) {
            return false;
        }
        if (Math.abs(System.currentTimeMillis() - ts) > MAX_SKEW_MS) {
            return false;
        }
        String expected = sign(timestamp.trim(), secret);
        return expected != null && MessageDigest.isEqual(
                expected.getBytes(StandardCharsets.UTF_8), sign.trim().getBytes(StandardCharsets.UTF_8));
    }

    /**
     * Throttles requests that FAIL signature verification, per caller address. The body limit
     * filter caps each request; this keeps a scanner from making the 401 path free.
     */
    public boolean allowVerificationFailure(String remoteAddress) {
        String key = remoteAddress == null ? "-" : remoteAddress;
        ArrayDeque<Long> window = verifyFailureWindows.computeIfAbsent(key,
                k -> new ArrayDeque<>());
        long now = System.currentTimeMillis();
        synchronized (window) {
            while (!window.isEmpty() && now - window.peekFirst() > RATE_WINDOW_MS) {
                window.pollFirst();
            }
            if (window.size() >= 20) {
                return false;
            }
            window.addLast(now);
            return true;
        }
    }

    /** Package-private for the test; the same primitive DingTalk documents. */
    static String sign(String timestamp, String secret) {
        try {
            Mac mac = Mac.getInstance("HmacSHA256");
            mac.init(new SecretKeySpec(secret.getBytes(StandardCharsets.UTF_8), "HmacSHA256"));
            return Base64.getEncoder().encodeToString(
                    mac.doFinal((timestamp + "\n" + secret).getBytes(StandardCharsets.UTF_8)));
        } catch (Exception e) {
            return null;
        }
    }

    /** Parses the DingTalk text message; null when the payload is not one. */
    public static RobotMessage parse(Map<String, Object> body) {
        if (body == null || !"text".equals(body.get("msgtype"))) {
            return null;
        }
        Object textNode = body.get("text");
        if (!(textNode instanceof Map<?, ?> text)) {
            return null;
        }
        Object content = text.get("content");
        if (!(content instanceof String value) || value.isBlank()) {
            return null;
        }
        return new RobotMessage(str(body.get("conversationId")), str(body.get("msgId")),
                str(body.get("senderNick")), str(body.get("senderStaffId")),
                str(body.get("sessionWebhook")), value.trim());
    }

    private static String str(Object value) {
        return value instanceof String s && !s.isBlank() ? s : null;
    }

    /**
     * Gate + enqueue. Returns immediately (the platform needs a fast 200); the answer is
     * generated on a worker and pushed to the session webhook.
     */
    public Outcome handle(RobotMessage message) {
        if (!isEnabled()) {
            return Outcome.no("disabled");
        }
        if (!allowed(message)) {
            // Deliberately logs the identifiers (not the question): the operator needs the
            // conversationId/senderStaffId to fill allowed-conversations, and the address is
            // public anyway — the signature already proves the caller is DingTalk.
            log.info("DingTalk question refused: conversationId={} senderStaffId={} "
                            + "(add one of them to sync.ai.bridge.allowed-conversations)",
                    message.conversationId(), message.senderStaffId());
            return Outcome.no("not-allowed");
        }
        // Rate-limit BEFORE touching the dedupe map: otherwise a valid-signature caller can
        // grow seenMessages without limit while the rate window (correctly) rejects them.
        if (!withinRate(message)) {
            log.info("DingTalk question throttled: conversationId={}", message.conversationId());
            return Outcome.no("rate-limited");
        }
        if (message.messageId() != null
                && seenMessages.putIfAbsent(message.messageId(), System.currentTimeMillis()) != null) {
            log.debug("DingTalk retry ignored: msgId={}", message.messageId());
            return Outcome.no("duplicate");
        }
        trimSeen();
        try {
            workers.submit(() -> answer(message));
        } catch (RejectedExecutionException e) {
            log.warn("DingTalk bridge queue full; dropping one question");
            return Outcome.no("busy");
        }
        return Outcome.yes();
    }

    private boolean allowed(RobotMessage message) {
        String configured = bridgeSettings.allowedConversations();
        if (configured == null || configured.isBlank()) {
            return false;
        }
        Set<String> ids = new java.util.HashSet<>();
        Arrays.stream(configured.split(",")).map(String::trim).filter(s -> !s.isEmpty())
                .forEach(ids::add);
        return (message.conversationId() != null && ids.contains(message.conversationId()))
                || (message.senderStaffId() != null && ids.contains(message.senderStaffId()));
    }

    private boolean withinRate(RobotMessage message) {
        int limit = Math.max(1, bridgeSettings.rateLimitPerMinute());
        String key = message.conversationId() == null ? "-" : message.conversationId();
        ArrayDeque<Long> window = rateWindows.computeIfAbsent(key, k -> new ArrayDeque<>());
        long now = System.currentTimeMillis();
        synchronized (window) {
            while (!window.isEmpty() && now - window.peekFirst() > RATE_WINDOW_MS) {
                window.pollFirst();
            }
            if (window.size() >= limit) {
                return false;
            }
            window.addLast(now);
            return true;
        }
    }

    private void trimSeen() {
        long cutoff = System.currentTimeMillis() - MAX_SKEW_MS;
        if (seenMessages.size() > SEEN_RETENTION) {
            seenMessages.entrySet().removeIf(entry -> entry.getValue() < cutoff);
        }
        // The window maps are keyed by caller/ip: prune empty and expired deques so a scanner
        // cannot grow them indefinitely.
        if (rateWindows.size() > 512) {
            purgeWindows(rateWindows);
        }
        if (verifyFailureWindows.size() > 512) {
            purgeWindows(verifyFailureWindows);
        }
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

    /**
     * Write-capable tools are never offered or executed on this path: control/draft/update
     * covers every mutating tool the registry exposes today (the update_* family changes
     * project parameters); read-only tools all keep other names.
     */
    static boolean readOnlyTool(String name) {
        String lower = name == null ? "" : name.toLowerCase(Locale.ROOT);
        return !lower.startsWith("control") && !lower.startsWith("draft")
                && !lower.startsWith("update");
    }

    private void answer(RobotMessage message) {
        StringBuilder out = new StringBuilder();
        boolean[] writeAttempted = {false};
        try {
            AccessGuard actor = AccessGuard.of(
                    "dingtalk:" + (message.senderStaffId() == null
                            ? "anonymous" : message.senderStaffId()), UserRole.VIEWER);
            assistant.askWithToolFilter(actor, "zh",
                    new SupportChatRequest(message.text(), List.of()),
                    new SupportSink() {
                        @Override
                        public void delta(String chunk) {
                            out.append(chunk);
                        }

                        @Override
                        public void tool(String callId, String name, String labelKey,
                                         ToolState state) {
                            // Progress is a UI concern; the chat answer is the final text.
                        }

                        @Override
                        public void draft(DraftView draft) {
                            writeAttempted[0] = true;
                        }

                        @Override
                        public void action(ActionView action) {
                            writeAttempted[0] = true;
                        }

                        @Override
                        public void error(String messageKey) {
                            out.setLength(0);
                            out.append(localize(messageKey));
                        }

                        @Override
                        public void error(String messageKey, String detail) {
                            out.setLength(0);
                            out.append(localize(messageKey));
                            if (detail != null && !detail.isBlank()) {
                                out.append("（").append(detail).append('）');
                            }
                        }

                        @Override
                        public void done() {
                        }
                    }, () -> false, DingTalkRobotBridge::readOnlyTool);
        } catch (RuntimeException e) {
            log.warn("DingTalk bridge answer failed: {}", e.toString());
            out.setLength(0);
            out.append(localize("ai.bridge.failed"));
        }
        String text = out.toString().trim();
        if (writeAttempted[0]) {
            text = text.isEmpty() ? localize("ai.bridge.writeBlocked")
                    : text + "\n" + localize("ai.bridge.writeBlocked");
        }
        if (text.isEmpty()) {
            text = localize("ai.bridge.empty");
        }
        if (text.length() > MAX_REPLY_CHARS) {
            text = text.substring(0, MAX_REPLY_CHARS) + "…";
        }
        if (message.sessionWebhook() == null) {
            return;
        }
        // The signature only covers the timestamp header, not the body: without this check a
        // captured (timestamp, sign) pair could make Jync POST the answer to an arbitrary URL.
        if (!message.sessionWebhook().startsWith("https://oapi.dingtalk.com/")) {
            log.warn("DingTalk reply refused: sessionWebhook is not a DingTalk address");
            return;
        }
        try {
            // Synchronous and quiet: the answer must not overwrite the alert settings page's
            // "last delivery" line, and a failure should be visible in this log.
            notifier.deliverQuiet(message.sessionWebhook(), AlertWebhookFormat.DING_TALK, null,
                    text);
        } catch (RuntimeException e) {
            log.warn("DingTalk reply dispatch failed: {}", e.toString());
        }
    }

    private String localize(String key) {
        return messages.getMessage(key, null, Locale.SIMPLIFIED_CHINESE);
    }
}
