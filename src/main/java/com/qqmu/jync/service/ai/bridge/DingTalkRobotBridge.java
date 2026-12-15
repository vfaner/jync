package com.qqmu.jync.service.ai.bridge;

import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.util.Base64;
import java.util.Map;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.RejectedExecutionException;

import javax.crypto.Mac;
import javax.crypto.spec.SecretKeySpec;

import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.stereotype.Component;

import com.qqmu.jync.model.AlertWebhookFormat;
import com.qqmu.jync.service.alert.AlertNotifier;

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
 *   <li>工具集会再过滤一层：只有显式声明只读的工具对聊天入口可见，即使模型凭空给出
 *       写工具名字也不会执行——写操作只能去 Jync 页面完成。</li>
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
    private final ReadOnlyChatAnswerer answerer;
    private final AlertNotifier notifier;
    private final ExecutorService workers;
    private final ExecutorService feedbackWorkers;
    private final ChatBridgeGate gate = new ChatBridgeGate();

    @Autowired
    public DingTalkRobotBridge(AiBridgeSettings bridgeSettings, ReadOnlyChatAnswerer answerer,
                               AlertNotifier notifier) {
        this(bridgeSettings, answerer, notifier, defaultWorkers(), defaultFeedbackWorkers());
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

    /** Separate tiny queue so a throttled/busy notice still goes out while answers are full. */
    private static ExecutorService defaultFeedbackWorkers() {
        java.util.concurrent.ThreadFactory factory = runnable -> {
            Thread thread = new Thread(runnable, "jync-dingtalk-feedback");
            thread.setDaemon(true);
            return thread;
        };
        return new java.util.concurrent.ThreadPoolExecutor(1, 1, 0L,
                java.util.concurrent.TimeUnit.MILLISECONDS,
                new java.util.concurrent.ArrayBlockingQueue<>(16), factory,
                new java.util.concurrent.ThreadPoolExecutor.DiscardPolicy());
    }

    /** Test seam: a direct executor makes the asynchronous answer run inline. */
    DingTalkRobotBridge(AiBridgeSettings bridgeSettings, ReadOnlyChatAnswerer answerer,
                        AlertNotifier notifier, ExecutorService workers) {
        this(bridgeSettings, answerer, notifier, workers, workers);
    }

    DingTalkRobotBridge(AiBridgeSettings bridgeSettings, ReadOnlyChatAnswerer answerer,
                        AlertNotifier notifier, ExecutorService workers,
                        ExecutorService feedbackWorkers) {
        this.bridgeSettings = bridgeSettings;
        this.answerer = answerer;
        this.notifier = notifier;
        this.workers = workers;
        this.feedbackWorkers = feedbackWorkers;
    }

    @jakarta.annotation.PreDestroy
    void shutdown() {
        workers.shutdownNow();
        if (feedbackWorkers != workers) {
            feedbackWorkers.shutdownNow();
        }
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
        return gate.allowVerificationFailure(remoteAddress);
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
        if (!gate.allowed(bridgeSettings.allowedConversations(),
                message.conversationId(), message.senderStaffId())) {
            // Deliberately logs the identifiers (not the question): the operator needs the
            // conversationId/senderStaffId to fill allowed-conversations, and the address is
            // public anyway — the signature already proves the caller is DingTalk.
            log.info("DingTalk question refused: conversationId={} senderStaffId={} "
                            + "(add one of them to sync.ai.bridge.allowed-conversations)",
                    message.conversationId(), message.senderStaffId());
            return Outcome.no("not-allowed");
        }
        if (gate.alreadyHandled(message.messageId())) {
            log.debug("DingTalk retry ignored: msgId={}", message.messageId());
            return Outcome.no("duplicate");
        }
        if (!gate.withinRate(message.conversationId(),
                bridgeSettings.rateLimitPerMinute())) {
            log.info("DingTalk question throttled: conversationId={}", message.conversationId());
            sendFeedback(message, "ai.bridge.rateLimited");
            return Outcome.no("rate-limited");
        }
        if (!gate.claim(message.messageId())) {
            log.debug("DingTalk retry ignored: msgId={}", message.messageId());
            return Outcome.no("duplicate");
        }
        try {
            workers.submit(() -> answer(message));
        } catch (RejectedExecutionException e) {
            log.warn("DingTalk bridge queue full; dropping one question");
            sendFeedback(message, "ai.bridge.busy");
            return Outcome.no("busy");
        }
        return Outcome.yes();
    }

    private static boolean isSafeWebhook(String url) {
        return url != null && url.startsWith("https://oapi.dingtalk.com/");
    }

    private void sendFeedback(RobotMessage message, String key) {
        String webhook = message.sessionWebhook();
        if (!isSafeWebhook(webhook)) {
            return;
        }
        try {
            feedbackWorkers.submit(() -> {
                try {
                    notifier.deliverQuiet(webhook, AlertWebhookFormat.DING_TALK, null,
                            answerer.localize(key));
                } catch (RuntimeException e) {
                    log.warn("DingTalk feedback dispatch failed: {}", e.toString());
                }
            });
        } catch (RejectedExecutionException e) {
            log.debug("DingTalk feedback queue full; notice dropped");
        }
    }

    private void answer(RobotMessage message) {
        String text = answerer.answer("dingtalk", message.senderStaffId(), message.text());
        if (message.sessionWebhook() == null) {
            return;
        }
        // The signature only covers the timestamp header, not the body: without this check a
        // captured (timestamp, sign) pair could make Jync POST the answer to an arbitrary URL.
        if (!isSafeWebhook(message.sessionWebhook())) {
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
}
