package com.qqmu.jync.service.openapi;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import java.io.OutputStream;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.List;

import com.sun.net.httpserver.HttpServer;
import org.junit.jupiter.api.Test;

import com.qqmu.jync.model.ApiWebhook;
import com.qqmu.jync.repository.ApiWebhookRepository;
import com.qqmu.jync.util.CryptoUtil;

class OpenApiWebhookDispatcherTest {

    @Test
    void subscriptionsMatchByExactEventOrWildcard() {
        ApiWebhook all = webhook("*");
        ApiWebhook one = webhook("etl.run.finished");
        ApiWebhook other = webhook("project.run.finished");

        assertThat(OpenApiWebhookDispatcher.subscribed(all, "etl.run.finished")).isTrue();
        assertThat(OpenApiWebhookDispatcher.subscribed(one, "etl.run.finished")).isTrue();
        assertThat(OpenApiWebhookDispatcher.subscribed(one, "workflow.run.finished")).isFalse();
        assertThat(OpenApiWebhookDispatcher.subscribed(other, "etl.run.finished")).isFalse();
    }

    @Test
    void theSignatureIsAStableHmacSha256HexOfTheBody() {
        String signature = OpenApiWebhookDispatcher.sign("body", "secret");

        assertThat(signature).isEqualTo(signatureOf("body", "secret"));
        assertThat(signature).isNotEqualTo(signatureOf("body2", "secret"));
    }

    /** 国密套件并行发出的第二个签名头：同长度 hex、随 body 与密钥变化，旧头不受影响。 */
    @Test
    void theSm3SignatureIsStableAndIndependentOfTheSha256One() {
        String sm3 = OpenApiWebhookDispatcher.signSm3("body", "secret");

        assertThat(sm3).hasSize(64).isEqualTo(
                OpenApiWebhookDispatcher.signSm3("body", "secret"));
        assertThat(sm3).isNotEqualTo(OpenApiWebhookDispatcher.signSm3("body2", "secret"));
        assertThat(sm3).isNotEqualTo(OpenApiWebhookDispatcher.sign("body", "secret"));
    }

    @Test
    void aTestDeliveryReachesALocalReceiverWithTheSignatureHeader() throws Exception {
        List<String> signatures = new ArrayList<>();
        List<String> bodies = new ArrayList<>();
        HttpServer server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        server.createContext("/hook", exchange -> {
            signatures.add(exchange.getRequestHeaders()
                    .getFirst(OpenApiWebhookDispatcher.SIGNATURE_HEADER));
            byte[] raw = exchange.getRequestBody().readAllBytes();
            bodies.add(new String(raw, StandardCharsets.UTF_8));
            exchange.sendResponseHeaders(200, -1);
            try (OutputStream out = exchange.getResponseBody()) {
                out.flush();
            }
        });
        server.start();
        try {
            ApiWebhookRepository repository = mock(ApiWebhookRepository.class);
            CryptoUtil crypto = mock(CryptoUtil.class);
            when(crypto.decrypt("enc-secret")).thenReturn("secret");
            when(repository.save(org.mockito.ArgumentMatchers.any()))
                    .thenAnswer(invocation -> invocation.getArgument(0));
            OpenApiWebhookDispatcher dispatcher = new OpenApiWebhookDispatcher(
                    repository, crypto, new tools.jackson.databind.ObjectMapper());
            // The receiver is loopback: the SSRF guard ships on by default, so the test
            // (which deliberately targets 127.0.0.1) has to switch it like production does
            // with alert.webhook.allow-private=true.
            org.springframework.test.util.ReflectionTestUtils.setField(
                    dispatcher, "allowPrivateWebhook", true);
            ApiWebhook webhook = webhook("*");
            webhook.setId(1L);
            webhook.setUrl("http://127.0.0.1:" + server.getAddress().getPort() + "/hook");
            webhook.setSecretEnc("enc-secret");
            when(repository.findById(1L)).thenAnswer(invocation -> java.util.Optional.of(webhook));

            dispatcher.sendTest(webhook);

            assertThat(bodies).singleElement()
                    .satisfies(body -> assertThat(body).contains("\"event\":\"webhook.test\""));
            assertThat(signatures).singleElement()
                    .isEqualTo(signatureOf(bodies.get(0), "secret"));
            assertThat(webhook.getLastStatus()).isEqualTo(200);
        } finally {
            server.stop(0);
        }
    }

    private static ApiWebhook webhook(String events) {
        ApiWebhook webhook = new ApiWebhook();
        webhook.setEvents(events);
        webhook.setEnabled(true);
        return webhook;
    }

    private static String signatureOf(String body, String secret) {
        try {
            javax.crypto.Mac mac = javax.crypto.Mac.getInstance("HmacSHA256");
            mac.init(new javax.crypto.spec.SecretKeySpec(
                    secret.getBytes(StandardCharsets.UTF_8), "HmacSHA256"));
            byte[] raw = mac.doFinal(body.getBytes(StandardCharsets.UTF_8));
            StringBuilder sb = new StringBuilder();
            for (byte b : raw) {
                sb.append(String.format("%02x", b));
            }
            return sb.toString();
        } catch (Exception e) {
            throw new IllegalStateException(e);
        }
    }
}
