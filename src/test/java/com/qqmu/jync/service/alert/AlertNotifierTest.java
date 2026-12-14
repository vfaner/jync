package com.qqmu.jync.service.alert;

import static org.assertj.core.api.Assertions.assertThat;

import java.io.IOException;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.util.concurrent.atomic.AtomicReference;

import org.junit.jupiter.api.Test;

import tools.jackson.databind.JsonNode;
import tools.jackson.databind.ObjectMapper;
import com.qqmu.jync.model.AlertWebhookFormat;
import com.sun.net.httpserver.HttpServer;

/**
 * The webhook's wire format and its failure behavior.
 *
 * <p>Delivery is best-effort by design: a chat server that is down must cost a log line, never
 * a stalled evaluator, and the URL itself never appears in a log because it is the credential.
 */
class AlertNotifierTest {

    private final ObjectMapper json = new ObjectMapper();

    /**
     * A platform's error text is cut to 200 characters before the settings page shows it. The
     * cut index is a UTF-16 offset, so an emoji straddling it would leave an unpaired surrogate
     * — a replacement glyph on the page, and a character some JSON writers refuse to encode.
     */
    @Test
    void aTruncatedPlatformMessageDoesNotSplitASurrogatePair() {
        String message = "a".repeat(199) + "😀" + "tail";

        String truncated = AlertNotifier.truncate(message);

        assertThat(truncated).isEqualTo("a".repeat(199) + "…");
        assertThat(Character.isHighSurrogate(truncated.charAt(truncated.length() - 2))).isFalse();
    }

    @Test
    void theGenericShapeCarriesTheMessageAsJson() throws Exception {
        JsonNode body = json.readTree(AlertNotifier.payload(AlertWebhookFormat.GENERIC, "hello"));

        assertThat(body.path("event").asString()).isEqualTo("jync.alert");
        assertThat(body.path("text").asString()).isEqualTo("hello");
    }

    @Test
    void theWeComAndDingTalkShapesUseTheirTextEnvelope() throws Exception {
        for (AlertWebhookFormat format : new AlertWebhookFormat[]{
                AlertWebhookFormat.WE_COM, AlertWebhookFormat.DING_TALK}) {
            JsonNode body = json.readTree(AlertNotifier.payload(format, "hi"));

            assertThat(body.path("msgtype").asString()).as(format.name()).isEqualTo("text");
            assertThat(body.path("text").path("content").asString()).isEqualTo("hi");
        }
    }

    @Test
    void theFeishuShapeUsesItsOwnEnvelope() throws Exception {
        JsonNode body = json.readTree(AlertNotifier.payload(AlertWebhookFormat.FEISHU, "hi"));

        assertThat(body.path("msg_type").asString()).isEqualTo("text");
        assertThat(body.path("content").path("text").asString()).isEqualTo("hi");
    }

    @Test
    void quotesAndNewlinesSurviveTheJsonEncoding() throws Exception {
        String text = "项目 \"订单\" 失败\n第二行 \\ 结尾";

        JsonNode body = json.readTree(AlertNotifier.payload(AlertWebhookFormat.GENERIC, text));

        assertThat(body.path("text").asString()).isEqualTo(text);
    }

    /**
     * WeCom caps a text message at 2048 bytes and rejects a longer one with HTTP 200 plus a
     * non-zero errcode — the alert would silently disappear. Cutting on a code-point boundary
     * keeps the JSON valid and the platform's limit satisfied.
     */
    @Test
    void aWeComMessageIsTrimmedToThePlatformsByteLimit() throws Exception {
        JsonNode body = json.readTree(
                AlertNotifier.payload(AlertWebhookFormat.WE_COM, "超".repeat(1000)));
        String content = body.path("text").path("content").asString();

        assertThat(content.getBytes(StandardCharsets.UTF_8).length)
                .isLessThanOrEqualTo(AlertNotifier.WE_COM_MAX_CONTENT_BYTES);
        assertThat(content).startsWith("超").endsWith("…").doesNotContain("�");
    }

    @Test
    void aTransientWebhookFailureIsRetriedWithoutBlockingTheCaller() throws Exception {
        java.util.concurrent.atomic.AtomicInteger calls =
                new java.util.concurrent.atomic.AtomicInteger();
        java.util.concurrent.CountDownLatch done = new java.util.concurrent.CountDownLatch(3);
        HttpServer server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        server.createContext("/flaky", exchange -> {
            int call = calls.incrementAndGet();
            exchange.getRequestBody().readAllBytes();
            exchange.sendResponseHeaders(call < 3 ? 500 : 204, -1);
            exchange.close();
            done.countDown();
        });
        server.start();
        AlertNotifier notifier = new AlertNotifier(true, new long[]{0L, 0L});
        try {
            String url = "http://127.0.0.1:" + server.getAddress().getPort() + "/flaky";

            notifier.send(url, AlertWebhookFormat.GENERIC, null, "retry me");

            assertThat(done.await(5, java.util.concurrent.TimeUnit.SECONDS)).isTrue();
            for (int i = 0; i < 100; i++) {
                AlertNotifier.Delivery delivery = notifier.lastDelivery();
                if (delivery != null && delivery.ok()) {
                    break;
                }
                Thread.sleep(10L);
            }
            assertThat(notifier.lastDelivery().ok()).isTrue();
            assertThat(calls.get()).isEqualTo(3);
        } finally {
            notifier.shutdown();
            server.stop(0);
        }
    }

    @Test
    void aPlatformRejectedWebhookIsNotRetried() throws Exception {
        java.util.concurrent.atomic.AtomicInteger calls =
                new java.util.concurrent.atomic.AtomicInteger();
        java.util.concurrent.CountDownLatch done = new java.util.concurrent.CountDownLatch(1);
        HttpServer server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        server.createContext("/reject", exchange -> {
            calls.incrementAndGet();
            exchange.getRequestBody().readAllBytes();
            byte[] body = "{\"errcode\":310000,\"errmsg\":\"keyword not found\"}"
                    .getBytes(StandardCharsets.UTF_8);
            exchange.sendResponseHeaders(200, body.length);
            exchange.getResponseBody().write(body);
            exchange.close();
            done.countDown();
        });
        server.start();
        AlertNotifier notifier = new AlertNotifier(true, new long[]{0L, 0L});
        try {
            String url = "http://127.0.0.1:" + server.getAddress().getPort() + "/reject";

            notifier.send(url, AlertWebhookFormat.DING_TALK, null, "rejected");

            assertThat(done.await(5, java.util.concurrent.TimeUnit.SECONDS)).isTrue();
            Thread.sleep(200L);
            assertThat(notifier.lastDelivery().ok()).isFalse();
            assertThat(calls.get()).isEqualTo(1);
        } finally {
            notifier.shutdown();
            server.stop(0);
        }
    }

    @Test
    void aSuccessfulPostPutsThePayloadOnTheWire() throws Exception {
        AtomicReference<String> received = new AtomicReference<>();
        HttpServer server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        server.createContext("/hook", exchange -> {
            received.set(new String(exchange.getRequestBody().readAllBytes(),
                    StandardCharsets.UTF_8));
            exchange.sendResponseHeaders(204, -1);
            exchange.close();
        });
        server.start();
        try {
            AlertNotifier notifier = new AlertNotifier(true);
            String url = "http://127.0.0.1:" + server.getAddress().getPort() + "/hook";

            boolean sent = notifier.sendNow(url, AlertWebhookFormat.WE_COM, "告警文本");

            assertThat(sent).isTrue();
            JsonNode body = json.readTree(received.get());
            assertThat(body.path("text").path("content").asString()).isEqualTo("告警文本");
        } finally {
            server.stop(0);
        }
    }

    /**
     * The stored URL was validated when it was saved, but alerts fire hours later: the
     * send-time re-check must refuse a target that now resolves to loopback/private space
     * (DNS change or rebinding) instead of posting task names there.
     */
    @Test
    void aPrivateTargetIsRefusedAtSendTimeWhenPrivateWebhooksAreOff() {
        AlertNotifier notifier = new AlertNotifier(false);

        assertThat(notifier.sendNow("http://127.0.0.1:9/hook",
                AlertWebhookFormat.GENERIC, "x")).isFalse();
    }

    @Test
    void anUnreachableEndpointCostsNoException() {
        AlertNotifier notifier = new AlertNotifier(true);

        boolean sent = notifier.sendNow("http://127.0.0.1:1/hook",
                AlertWebhookFormat.GENERIC, "x");

        assertThat(sent).isFalse();
    }

    @Test
    void aMalformedUrlCostsNoExceptionEither() {
        AlertNotifier notifier = new AlertNotifier(true);

        assertThat(notifier.sendNow("not a url", AlertWebhookFormat.GENERIC, "x")).isFalse();
    }

    /**
     * WeCom, DingTalk and Feishu answer a rejected message with HTTP 200 and put the verdict in
     * the body. Reading the status alone made the test button promise success and made a
     * silently dropped production alert look delivered.
     */
    @Test
    void aBusinessRejectionOnHttp200IsReportedAsAFailure() throws Exception {
        AlertNotifier notifier = new AlertNotifier(true);

        withService(200, "{\"errcode\":93000,\"errmsg\":\"invalid webhook url\"}", url -> {
            assertThat(notifier.sendNow(url, AlertWebhookFormat.WE_COM, "告警")).isFalse();

            AlertNotifier.Delivery delivery = notifier.lastDelivery();
            assertThat(delivery).isNotNull();
            assertThat(delivery.ok()).isFalse();
            assertThat(delivery.detail()).contains("93000").contains("invalid webhook url");
        });
    }

    @Test
    void anErrcodeOfZeroIsAnAcceptedMessage() throws Exception {
        AlertNotifier notifier = new AlertNotifier(true);

        withService(200, "{\"errcode\":0,\"errmsg\":\"ok\"}", url -> {
            assertThat(notifier.sendNow(url, AlertWebhookFormat.DING_TALK, "x")).isTrue();
            assertThat(notifier.lastDelivery().ok()).isTrue();
        });
    }

    @Test
    void feishuUsesItsCodeFieldForTheVerdict() throws Exception {
        AlertNotifier notifier = new AlertNotifier(true);

        withService(200, "{\"code\":19001,\"msg\":\"param invalid\"}", url -> {
            assertThat(notifier.sendNow(url, AlertWebhookFormat.FEISHU, "x")).isFalse();
            assertThat(notifier.lastDelivery().detail()).contains("19001");
        });
    }

    @Test
    void feishuAlsoHonoursTheNewerStatusCodeEnvelope() throws Exception {
        AlertNotifier notifier = new AlertNotifier(true);

        withService(200, "{\"StatusCode\":19001,\"StatusMessage\":\"param invalid\"}", url -> {
            assertThat(notifier.sendNow(url, AlertWebhookFormat.FEISHU, "x")).isFalse();
            assertThat(notifier.lastDelivery().detail()).contains("19001")
                    .contains("param invalid");
        });
    }

    @Test
    void aGenericEndpointIsJudgedByStatusAlone() throws Exception {
        AlertNotifier notifier = new AlertNotifier(true);

        withService(200, "{\"errcode\":93000}", url ->
                assertThat(notifier.sendNow(url, AlertWebhookFormat.GENERIC, "x")).isTrue());
    }

    @Test
    void anHttpErrorIsRememberedWithItsStatus() throws Exception {
        AlertNotifier notifier = new AlertNotifier(true);

        withService(500, "boom", url -> {
            assertThat(notifier.sendNow(url, AlertWebhookFormat.GENERIC, "x")).isFalse();
            assertThat(notifier.lastDelivery().detail()).contains("500");
        });
    }

    @Test
    void anUnreachableEndpointIsRememberedAsAFailedDelivery() {
        AlertNotifier notifier = new AlertNotifier(true);

        notifier.sendNow("http://127.0.0.1:1/hook", AlertWebhookFormat.GENERIC, "x");

        assertThat(notifier.lastDelivery()).isNotNull();
        assertThat(notifier.lastDelivery().ok()).isFalse();
        assertThat(notifier.lastDelivery().at()).isNotNull();
    }

    private interface Servlet {
        void run(String url) throws Exception;
    }

    private void withService(int status, String body, Servlet assertion) throws Exception {
        HttpServer server = responding(status, body);
        try {
            assertion.run("http://127.0.0.1:" + server.getAddress().getPort() + "/hook");
        } finally {
            server.stop(0);
        }
    }

    /**
     * DingTalk 加签协议：timestamp（毫秒）+ base64(HMAC-SHA256(secret, timestamp + "\n" +
     * secret))，作为 query 参数 URL 编码后追加。用独立实现复算签名，钉死算法与拼接格式。
     */
    @Test
    void dingTalkSigningAppendsTimestampAndProtocolSignature() throws Exception {
        String url = "https://oapi.dingtalk.com/robot/send?access_token=t";
        String signed = AlertNotifier.signedUrl(AlertWebhookFormat.DING_TALK, url, "SECxyz");

        assertThat(signed).startsWith(url + "&timestamp=");
        String query = signed.substring(signed.indexOf("timestamp=") + "timestamp=".length());
        String timestamp = query.substring(0, query.indexOf('&'));
        String sign = java.net.URLDecoder.decode(
                query.substring(query.indexOf("sign=") + "sign=".length()),
                StandardCharsets.UTF_8);
        assertThat(sign).isEqualTo(independentHmacSha256("SECxyz", timestamp + "\nSECxyz"));
    }

    /** 飞书加签：timestamp（秒）+ sign 字段放在 JSON 体内，envelope 仍是 msg_type/content。 */
    @Test
    void feishuSigningPutsTimestampAndSignatureIntoTheBody() throws Exception {
        String body = AlertNotifier.payload(AlertWebhookFormat.FEISHU, "hello", "FSEC");
        tools.jackson.databind.JsonNode root =
                new tools.jackson.databind.ObjectMapper().readTree(body);
        String timestamp = root.get("timestamp").asString();
        String sign = root.get("sign").asString();
        // Feishu: KEY = timestamp + "\n" + secret, MESSAGE = empty.
        assertThat(sign).isEqualTo(independentHmacSha256(timestamp + "\nFSEC", ""));
        assertThat(root.get("msg_type").asString()).isEqualTo("text");
        assertThat(root.get("content").get("text").asString()).isEqualTo("hello");
        assertThat(Long.parseLong(timestamp)).isLessThan(10_000_000_000L);   // seconds, not ms
    }

    /** 无密钥 / 企微：既不签名也不追加参数（企微协议本身没有加签）。 */
    @Test
    void unsignedFormatsStayUntouchedEvenWhenASecretIsSupplied() throws Exception {
        String url = "https://qyapi.weixin.qq.com/cgi-bin/webhook/send?key=k";
        assertThat(AlertNotifier.signedUrl(AlertWebhookFormat.WE_COM, url, "S")).isEqualTo(url);
        assertThat(AlertNotifier.signedUrl(AlertWebhookFormat.DING_TALK, url, null))
                .isEqualTo(url);
        assertThat(AlertNotifier.payload(AlertWebhookFormat.FEISHU, "x", null))
                .doesNotContain("\"sign\"");
    }

    private static String independentHmacSha256(String secret, String message) throws Exception {
        javax.crypto.Mac mac = javax.crypto.Mac.getInstance("HmacSHA256");
        mac.init(new javax.crypto.spec.SecretKeySpec(
                secret.getBytes(StandardCharsets.UTF_8), "HmacSHA256"));
        return java.util.Base64.getEncoder()
                .encodeToString(mac.doFinal(message.getBytes(StandardCharsets.UTF_8)));
    }

    private static HttpServer responding(int status, String body) throws IOException {
        HttpServer server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        server.createContext("/hook", exchange -> {
            exchange.getRequestBody().readAllBytes();
            byte[] bytes = body.getBytes(StandardCharsets.UTF_8);
            exchange.getResponseHeaders().add("Content-Type", "application/json");
            exchange.sendResponseHeaders(status, bytes.length);
            exchange.getResponseBody().write(bytes);
            exchange.close();
        });
        server.start();
        return server;
    }
}
