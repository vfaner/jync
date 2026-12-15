package com.qqmu.jync.service.ai.bridge;

import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.util.Base64;
import java.util.HexFormat;
import java.util.Locale;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.RejectedExecutionException;
import java.util.regex.Pattern;

import javax.crypto.Cipher;
import javax.crypto.spec.IvParameterSpec;
import javax.crypto.spec.SecretKeySpec;

import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.stereotype.Component;

import lombok.extern.slf4j.Slf4j;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.ObjectMapper;

/**
 * 飞书自建应用机器人事件订阅的只读问答桥。
 *
 * <p>回调安全：配置了 Encrypt Key 时按飞书规则校验 {@code X-Lark-Signature}（SHA-256 of
 * timestamp+nonce+encryptKey+raw body）并用 AES-256-CBC 解密 {@code encrypt}；配置了
 * Verification Token 时校验 challenge/事件 header 的 token。白名单、限流、event_id 去重与
 * 只读工具过滤和钉钉入口一致；答案通过飞书开放平台消息接口异步回发。
 */
@Component
@Slf4j
public class FeishuRobotBridge {

    public record RobotMessage(String eventId, String messageId, String chatId,
                               String openId, String userId, String unionId, String text) {
        String senderId() {
            if (openId != null) {
                return openId;
            }
            if (userId != null) {
                return userId;
            }
            return unionId;
        }
    }

    public record Outcome(boolean accepted, String reason) {
        static Outcome yes() {
            return new Outcome(true, "ok");
        }

        static Outcome no(String reason) {
            return new Outcome(false, reason);
        }
    }

    /** Controller-facing result: challenge text, auth/body rejection, or message outcome. */
    public record CallbackResult(String challenge, String rejection, Outcome outcome) {
        static CallbackResult challenge(String value) {
            return new CallbackResult(value, null, null);
        }

        static CallbackResult rejected(String reason) {
            return new CallbackResult(null, reason, null);
        }

        static CallbackResult handled(Outcome outcome) {
            return new CallbackResult(null, null, outcome);
        }
    }

    private static final Pattern MENTION_TOKEN = Pattern.compile("@_user_\\d+\\s*");

    private final FeishuBridgeSettings settings;
    private final ReadOnlyChatAnswerer answerer;
    private final FeishuApiClient api;
    private final ExecutorService workers;
    private final ExecutorService feedbackWorkers;
    private final ChatBridgeGate gate = new ChatBridgeGate();
    private final ObjectMapper mapper = new ObjectMapper();

    @Autowired
    public FeishuRobotBridge(FeishuBridgeSettings settings, ReadOnlyChatAnswerer answerer,
                             FeishuApiClient api) {
        this(settings, answerer, api, defaultWorkers(), defaultFeedbackWorkers());
    }

    private static ExecutorService defaultWorkers() {
        java.util.concurrent.ThreadFactory factory = runnable -> {
            Thread thread = new Thread(runnable, "jync-feishu-bridge");
            thread.setDaemon(true);
            return thread;
        };
        return new java.util.concurrent.ThreadPoolExecutor(2, 2, 0L,
                java.util.concurrent.TimeUnit.MILLISECONDS,
                new java.util.concurrent.ArrayBlockingQueue<>(64), factory,
                new java.util.concurrent.ThreadPoolExecutor.AbortPolicy());
    }

    private static ExecutorService defaultFeedbackWorkers() {
        java.util.concurrent.ThreadFactory factory = runnable -> {
            Thread thread = new Thread(runnable, "jync-feishu-feedback");
            thread.setDaemon(true);
            return thread;
        };
        return new java.util.concurrent.ThreadPoolExecutor(1, 1, 0L,
                java.util.concurrent.TimeUnit.MILLISECONDS,
                new java.util.concurrent.ArrayBlockingQueue<>(16), factory,
                new java.util.concurrent.ThreadPoolExecutor.DiscardPolicy());
    }

    /** Test seam: direct executors run answers inline. */
    FeishuRobotBridge(FeishuBridgeSettings settings, ReadOnlyChatAnswerer answerer,
                      FeishuApiClient api, ExecutorService workers) {
        this(settings, answerer, api, workers, workers);
    }

    FeishuRobotBridge(FeishuBridgeSettings settings, ReadOnlyChatAnswerer answerer,
                      FeishuApiClient api, ExecutorService workers,
                      ExecutorService feedbackWorkers) {
        this.settings = settings;
        this.answerer = answerer;
        this.api = api;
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
        return settings.enabled();
    }

    public boolean allowVerificationFailure(String clientIp) {
        return gate.allowVerificationFailure(clientIp);
    }

    /** Verifies signature (when Encrypt Key is configured) and decrypts/parses the callback. */
    public CallbackResult process(byte[] rawBody, String timestamp, String nonce,
                                  String signature) {
        if (rawBody == null || rawBody.length == 0) {
            return CallbackResult.rejected("malformed");
        }
        FeishuBridgeSettings.Snapshot snapshot = settings.snapshot();
        if (!verifySignature(snapshot.encryptKey(), timestamp, nonce, signature, rawBody)) {
            log.debug("Feishu callback signature refused");
            return CallbackResult.rejected("invalid-signature");
        }
        JsonNode payload = decodePayload(rawBody, snapshot.encryptKey());
        if (payload == null || !payload.isObject()) {
            return CallbackResult.rejected("malformed");
        }
        if (!tokenMatches(payload, snapshot)) {
            log.debug("Feishu callback verification token refused");
            return CallbackResult.rejected("invalid-token");
        }
        String challenge = challengeOf(payload);
        if (challenge != null) {
            return CallbackResult.challenge(challenge);
        }
        RobotMessage message = parseMessage(payload);
        if (message == null) {
            return CallbackResult.handled(Outcome.no("ignored"));
        }
        return CallbackResult.handled(handle(message, snapshot));
    }

    boolean verifySignature(String encryptKey, String timestamp, String nonce,
                            String signature, byte[] rawBody) {
        if (encryptKey == null || encryptKey.isBlank()) {
            return true;
        }
        if (timestamp == null || nonce == null || signature == null
                || timestamp.isBlank() || nonce.isBlank() || signature.isBlank()) {
            return false;
        }
        try {
            MessageDigest md = MessageDigest.getInstance("SHA-256");
            md.update((timestamp + nonce + encryptKey).getBytes(StandardCharsets.UTF_8));
            String expected = HexFormat.of().formatHex(md.digest(rawBody));
            return MessageDigest.isEqual(
                    expected.getBytes(StandardCharsets.US_ASCII),
                    signature.trim().toLowerCase(Locale.ROOT)
                            .getBytes(StandardCharsets.US_ASCII));
        } catch (Exception e) {
            return false;
        }
    }

    private JsonNode decodePayload(byte[] rawBody, String encryptKey) {
        try {
            JsonNode root = mapper.readTree(rawBody);
            if (root == null || !root.isObject()) {
                return null;
            }
            JsonNode encrypted = root.get("encrypt");
            if (encrypted == null || !encrypted.isString()) {
                return root;
            }
            if (encryptKey == null || encryptKey.isBlank()) {
                log.warn("Feishu callback is encrypted but no Encrypt Key is configured");
                return null;
            }
            byte[] decoded = Base64.getDecoder().decode(encrypted.asString());
            if (decoded.length <= 16) {
                return null;
            }
            byte[] key = MessageDigest.getInstance("SHA-256")
                    .digest(encryptKey.getBytes(StandardCharsets.UTF_8));
            byte[] iv = java.util.Arrays.copyOfRange(decoded, 0, 16);
            byte[] cipherText = java.util.Arrays.copyOfRange(decoded, 16, decoded.length);
            Cipher cipher = Cipher.getInstance("AES/CBC/PKCS5Padding");
            cipher.init(Cipher.DECRYPT_MODE, new SecretKeySpec(key, "AES"),
                    new IvParameterSpec(iv));
            byte[] plain = cipher.doFinal(cipherText);
            return mapper.readTree(plain);
        } catch (Exception e) {
            log.debug("Feishu callback decode failed: {}", e.getMessage());
            return null;
        }
    }

    private static boolean tokenMatches(JsonNode payload, FeishuBridgeSettings.Snapshot snapshot) {
        String configured = snapshot.verificationToken();
        if (configured == null || configured.isBlank()) {
            // Without a verification token the Encrypt Key signature is the only proof of
            // origin; refuse a callback with neither configured so the endpoint is never open.
            return snapshot.encryptKey() != null && !snapshot.encryptKey().isBlank();
        }
        JsonNode tokenNode = payload.get("token");
        if (tokenNode == null || !tokenNode.isString()) {
            tokenNode = payload.path("header").get("token");
        }
        if (tokenNode == null || !tokenNode.isString()) {
            return false;
        }
        return MessageDigest.isEqual(configured.getBytes(StandardCharsets.UTF_8),
                tokenNode.asString().getBytes(StandardCharsets.UTF_8));
    }

    private static String challengeOf(JsonNode payload) {
        JsonNode challenge = payload.get("challenge");
        if (challenge == null || !challenge.isString() || challenge.asString().isBlank()) {
            return null;
        }
        return challenge.asString();
    }

    private RobotMessage parseMessage(JsonNode payload) {
        JsonNode header = payload.path("header");
        String eventType = text(header, "event_type");
        if (!"im.message.receive_v1".equals(eventType)) {
            return null;
        }
        JsonNode event = payload.path("event");
        JsonNode sender = event.path("sender");
        String senderType = text(sender, "sender_type");
        if (senderType != null && !"user".equals(senderType)) {
            return null;
        }
        JsonNode message = event.path("message");
        if (!"text".equals(text(message, "message_type"))) {
            return null;
        }
        String contentJson = text(message, "content");
        if (contentJson == null) {
            return null;
        }
        String question;
        try {
            JsonNode content = mapper.readTree(contentJson);
            question = text(content, "text");
        } catch (RuntimeException e) {
            return null;
        }
        if (question == null) {
            return null;
        }
        question = stripMentions(question, message);
        if (question.isBlank()) {
            return null;
        }
        JsonNode senderId = sender.path("sender_id");
        String messageId = text(message, "message_id");
        String chatId = text(message, "chat_id");
        if (messageId == null || chatId == null) {
            return null;
        }
        String eventId = text(header, "event_id");
        return new RobotMessage(eventId == null ? messageId : eventId, messageId, chatId,
                text(senderId, "open_id"), text(senderId, "user_id"),
                text(senderId, "union_id"), question);
    }

    private static String stripMentions(String text, JsonNode message) {
        String cleaned = text;
        JsonNode mentions = message.get("mentions");
        if (mentions != null && mentions.isArray()) {
            for (JsonNode mention : mentions) {
                String key = text(mention, "key");
                if (key != null && !key.isBlank()) {
                    cleaned = cleaned.replace(key, "");
                }
            }
        }
        return MENTION_TOKEN.matcher(cleaned).replaceAll("").trim();
    }

    private static String text(JsonNode node, String field) {
        if (node == null) {
            return null;
        }
        JsonNode value = node.get(field);
        if (value == null || !value.isString() || value.asString().isBlank()) {
            return null;
        }
        return value.asString();
    }

    private Outcome handle(RobotMessage message, FeishuBridgeSettings.Snapshot snapshot) {
        if (!gate.allowed(snapshot.allowedConversations(), message.chatId(),
                message.openId(), message.userId(), message.unionId())) {
            log.info("Feishu question refused: chatId={} openId={} userId={} "
                            + "(add one of them to ai.feishu-bridge.allowed-conversations)",
                    message.chatId(), message.openId(), message.userId());
            return Outcome.no("not-allowed");
        }
        if (gate.alreadyHandled(message.eventId())) {
            log.debug("Feishu retry ignored: eventId={}", message.eventId());
            return Outcome.no("duplicate");
        }
        if (!gate.withinRate(message.chatId(), snapshot.rateLimitPerMinute())) {
            log.info("Feishu question throttled: chatId={}", message.chatId());
            sendFeedback(message, snapshot, "ai.bridge.rateLimited");
            return Outcome.no("rate-limited");
        }
        if (!gate.claim(message.eventId())) {
            log.debug("Feishu retry ignored: eventId={}", message.eventId());
            return Outcome.no("duplicate");
        }
        try {
            workers.submit(() -> answer(message, snapshot));
        } catch (RejectedExecutionException e) {
            log.warn("Feishu bridge queue full; dropping one question");
            sendFeedback(message, snapshot, "ai.bridge.busy");
            return Outcome.no("busy");
        }
        return Outcome.yes();
    }

    private void sendFeedback(RobotMessage message, FeishuBridgeSettings.Snapshot snapshot,
                              String key) {
        try {
            feedbackWorkers.submit(() -> {
                try {
                    api.sendText(snapshot.appId(), snapshot.appSecret(), message.chatId(),
                            answerer.localize(key));
                } catch (RuntimeException e) {
                    log.warn("Feishu feedback dispatch failed: {}", e.toString());
                }
            });
        } catch (RejectedExecutionException e) {
            log.debug("Feishu feedback queue full; notice dropped");
        }
    }

    private void answer(RobotMessage message, FeishuBridgeSettings.Snapshot snapshot) {
        String text = answerer.answer("feishu", message.senderId(), message.text());
        try {
            api.sendText(snapshot.appId(), snapshot.appSecret(), message.chatId(), text);
        } catch (RuntimeException e) {
            log.warn("Feishu reply dispatch failed: {}", e.toString());
        }
    }
}
