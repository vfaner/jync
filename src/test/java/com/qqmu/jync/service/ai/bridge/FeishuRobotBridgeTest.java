package com.qqmu.jync.service.ai.bridge;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.lenient;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.util.Base64;
import java.util.HexFormat;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.RejectedExecutionException;

import javax.crypto.Cipher;
import javax.crypto.spec.IvParameterSpec;
import javax.crypto.spec.SecretKeySpec;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;

import tools.jackson.databind.ObjectMapper;
import tools.jackson.databind.node.ArrayNode;
import tools.jackson.databind.node.ObjectNode;

@ExtendWith(MockitoExtension.class)
class FeishuRobotBridgeTest {

    @Mock FeishuBridgeSettings settings;
    @Mock ReadOnlyChatAnswerer answerer;
    @Mock FeishuApiClient api;

    private final ObjectMapper mapper = new ObjectMapper();
    private FeishuRobotBridge bridge;

    @BeforeEach
    void setUp() {
        lenient().when(settings.snapshot()).thenReturn(snapshot(true));
        lenient().when(answerer.answer(anyString(), any(), anyString())).thenReturn("服务正常。");
        lenient().when(answerer.localize(anyString()))
                .thenAnswer(invocation -> invocation.getArgument(0));
        ExecutorService direct = mock(ExecutorService.class);
        lenient().doAnswer(invocation -> {
            ((Runnable) invocation.getArgument(0)).run();
            return null;
        }).when(direct).submit(any(Runnable.class));
        bridge = new FeishuRobotBridge(settings, answerer, api, direct);
    }

    private static FeishuBridgeSettings.Snapshot snapshot(boolean enabled) {
        return new FeishuBridgeSettings.Snapshot(enabled, "cli_app", "app-secret",
                "verify-token", "encrypt-key", "oc_1", 2);
    }

    private ObjectNode eventNode(String eventId, String messageId, String chatId,
                                 String openId, String text) {
        ObjectNode root = mapper.createObjectNode();
        ObjectNode header = root.putObject("header");
        header.put("event_id", eventId);
        header.put("event_type", "im.message.receive_v1");
        header.put("token", "verify-token");
        ObjectNode event = root.putObject("event");
        ObjectNode sender = event.putObject("sender");
        sender.put("sender_type", "user");
        sender.putObject("sender_id").put("open_id", openId);
        ObjectNode message = event.putObject("message");
        message.put("message_id", messageId);
        message.put("chat_id", chatId);
        message.put("message_type", "text");
        ObjectNode content = mapper.createObjectNode();
        content.put("text", text);
        message.put("content", content.toString());
        ArrayNode mentions = message.putArray("mentions");
        ObjectNode mention = mentions.addObject();
        mention.put("key", "@_user_1");
        mention.put("name", "Jync");
        return root;
    }

    private static String signature(String timestamp, String nonce, String encryptKey,
                                    byte[] body) throws Exception {
        MessageDigest md = MessageDigest.getInstance("SHA-256");
        md.update((timestamp + nonce + encryptKey).getBytes(StandardCharsets.UTF_8));
        return HexFormat.of().formatHex(md.digest(body));
    }

    private static String encrypt(String json, String encryptKey) throws Exception {
        byte[] key = MessageDigest.getInstance("SHA-256")
                .digest(encryptKey.getBytes(StandardCharsets.UTF_8));
        byte[] iv = "0123456789abcdef".getBytes(StandardCharsets.UTF_8);
        Cipher cipher = Cipher.getInstance("AES/CBC/PKCS5Padding");
        cipher.init(Cipher.ENCRYPT_MODE, new SecretKeySpec(key, "AES"),
                new IvParameterSpec(iv));
        byte[] encrypted = cipher.doFinal(json.getBytes(StandardCharsets.UTF_8));
        byte[] joined = new byte[iv.length + encrypted.length];
        System.arraycopy(iv, 0, joined, 0, iv.length);
        System.arraycopy(encrypted, 0, joined, iv.length, encrypted.length);
        return Base64.getEncoder().encodeToString(joined);
    }

    @Test
    void urlVerificationChallengeIsReturnedAfterTokenCheck() throws Exception {
        ObjectNode challenge = mapper.createObjectNode();
        challenge.put("challenge", "ch-123");
        challenge.put("token", "verify-token");
        challenge.put("type", "url_verification");
        byte[] body = challenge.toString().getBytes(StandardCharsets.UTF_8);
        String ts = "1700000000";
        String nonce = "nonce-1";

        FeishuRobotBridge.CallbackResult result =
                bridge.process(body, ts, nonce, signature(ts, nonce, "encrypt-key", body));

        assertThat(result.rejection()).isNull();
        assertThat(result.challenge()).isEqualTo("ch-123");
    }

    @Test
    void anEncryptedSignedEventIsDecryptedAndAnswered() throws Exception {
        ObjectNode root = eventNode("ev-1", "om_1", "oc_1", "ou_1",
                "@_user_1 现在有异常吗");
        ObjectNode wrapper = mapper.createObjectNode();
        String encrypted = encrypt(root.toString(), "encrypt-key");
        wrapper.put("encrypt", encrypted);
        byte[] body = wrapper.toString().getBytes(StandardCharsets.UTF_8);
        String ts = "1700000000";
        String nonce = "nonce-1";

        FeishuRobotBridge.CallbackResult result = bridge.process(body, ts, nonce,
                signature(ts, nonce, "encrypt-key", body));

        assertThat(result.rejection()).isNull();
        assertThat(result.outcome().accepted()).isTrue();
        verify(answerer).answer("feishu", "ou_1", "现在有异常吗");
        verify(api).sendText("cli_app", "app-secret", "oc_1", "服务正常。");
    }

    @Test
    void badSignatureOrTokenIsRejected() throws Exception {
        byte[] body = eventNode("ev-2", "om_2", "oc_1", "ou_1", "hello")
                .toString().getBytes(StandardCharsets.UTF_8);
        String ts = "1700000000";
        FeishuRobotBridge.CallbackResult badSig =
                bridge.process(body, ts, "n", "deadbeef");
        assertThat(badSig.rejection()).isEqualTo("invalid-signature");

        when(settings.snapshot()).thenReturn(new FeishuBridgeSettings.Snapshot(
                true, "cli_app", "app-secret", "other-token", "encrypt-key", "oc_1", 2));
        FeishuRobotBridge.CallbackResult badToken = bridge.process(body, ts, "n",
                signature(ts, "n", "encrypt-key", body));
        assertThat(badToken.rejection()).isEqualTo("invalid-token");
    }

    @Test
    void whitelistRateLimitDedupeAndBusyFeedbackWork() throws Exception {
        when(settings.snapshot()).thenReturn(new FeishuBridgeSettings.Snapshot(
                true, "cli_app", "app-secret", "verify-token", "", "oc_1", 2));
        byte[] first = eventNode("ev-a", "om_a", "oc_1", "ou_1", "一")
                .toString().getBytes(StandardCharsets.UTF_8);
        byte[] second = eventNode("ev-b", "om_b", "oc_1", "ou_1", "二")
                .toString().getBytes(StandardCharsets.UTF_8);
        byte[] third = eventNode("ev-c", "om_c", "oc_1", "ou_1", "三")
                .toString().getBytes(StandardCharsets.UTF_8);

        assertThat(bridge.process(first, null, null, null).outcome().accepted()).isTrue();
        assertThat(bridge.process(first, null, null, null).outcome().reason())
                .isEqualTo("duplicate");
        assertThat(bridge.process(second, null, null, null).outcome().accepted()).isTrue();
        assertThat(bridge.process(third, null, null, null).outcome().reason())
                .isEqualTo("rate-limited");
        verify(api).sendText("cli_app", "app-secret", "oc_1", "ai.bridge.rateLimited");

        when(settings.snapshot()).thenReturn(new FeishuBridgeSettings.Snapshot(
                true, "cli_app", "app-secret", "verify-token", "", "other-chat", 2));
        assertThat(bridge.process(second, null, null, null).outcome().reason())
                .isEqualTo("not-allowed");

        when(settings.snapshot()).thenReturn(new FeishuBridgeSettings.Snapshot(
                true, "cli_app", "app-secret", "verify-token", "", "oc_1", 5));
        ExecutorService rejecting = mock(ExecutorService.class);
        when(rejecting.submit(any(Runnable.class)))
                .thenThrow(new RejectedExecutionException("full"));
        ExecutorService feedback = mock(ExecutorService.class);
        doAnswer(invocation -> {
            ((Runnable) invocation.getArgument(0)).run();
            return null;
        }).when(feedback).submit(any(Runnable.class));
        FeishuRobotBridge busy = new FeishuRobotBridge(settings, answerer, api,
                rejecting, feedback);
        assertThat(busy.process(third, null, null, null).outcome().reason())
                .isEqualTo("busy");
        verify(api).sendText("cli_app", "app-secret", "oc_1", "ai.bridge.busy");
    }
}
