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

import java.util.Locale;
import java.util.concurrent.ExecutorService;
import java.util.function.Predicate;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.ArgumentCaptor;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;
import org.springframework.context.MessageSource;

import com.qqmu.jync.model.AlertWebhookFormat;
import com.qqmu.jync.service.ai.support.SupportAssistantService;
import com.qqmu.jync.service.ai.support.SupportChatRequest;
import com.qqmu.jync.service.ai.support.SupportSink;
import com.qqmu.jync.service.alert.AlertNotifier;
import com.qqmu.jync.service.auth.AccessGuard;

/** 钉钉只读问答桥：签名、白名单、去重、限流、只读工具过滤与回发。 */
@ExtendWith(MockitoExtension.class)
class DingTalkRobotBridgeTest {

    @Mock SupportAssistantService assistant;
    @Mock MessageSource messages;
    @Mock AlertNotifier notifier;
    @Mock AiBridgeSettings bridgeSettings;

    private DingTalkRobotBridge bridge;

    @BeforeEach
    void setUp() {
        lenient().when(bridgeSettings.enabled()).thenReturn(true);
        lenient().when(bridgeSettings.appSecret()).thenReturn("sekrit");
        lenient().when(bridgeSettings.allowedConversations()).thenReturn("cid-1");
        lenient().when(bridgeSettings.rateLimitPerMinute()).thenReturn(2);
        ExecutorService direct = mock(ExecutorService.class);
        lenient().doAnswer(invocation -> {
            ((Runnable) invocation.getArgument(0)).run();
            return null;
        }).when(direct).submit(any(Runnable.class));
        bridge = new DingTalkRobotBridge(bridgeSettings, assistant, messages, notifier, direct);
        lenient().when(messages.getMessage(anyString(),
                        org.mockito.ArgumentMatchers.<Object[]>any(), any(Locale.class)))
                .thenAnswer(invocation -> invocation.getArgument(0));
    }

    private static DingTalkRobotBridge.RobotMessage message(String id, String text) {
        return new DingTalkRobotBridge.RobotMessage("cid-1", id, "nick", "staff-1",
                "https://oapi.dingtalk.com/robot/sendBySession?session=x", text);
    }

    @Test
    void theSignatureMustMatchTheSecretAndTheClock() {
        String now = String.valueOf(System.currentTimeMillis());
        assertThat(bridge.verify(now, DingTalkRobotBridge.sign(now, "sekrit"))).isTrue();
        assertThat(bridge.verify(now, DingTalkRobotBridge.sign(now, "other"))).isFalse();
        String stale = String.valueOf(System.currentTimeMillis() - 2 * 3_600_000L);
        assertThat(bridge.verify(stale, DingTalkRobotBridge.sign(stale, "sekrit"))).isFalse();
        assertThat(bridge.verify(null, "x")).isFalse();
    }

    @Test
    void onlyAllowlistedConversationsAreAnswered() {
        DingTalkRobotBridge.Outcome allowed = bridge.handle(message("m1", "现在有异常吗"));
        assertThat(allowed.accepted()).isTrue();
        DingTalkRobotBridge.Outcome denied = bridge.handle(new DingTalkRobotBridge.RobotMessage(
                "cid-2", "m2", "nick", "staff-2", "https://oapi.dingtalk.com/robot/sendBySession?session=y", "hi"));
        assertThat(denied.accepted()).isFalse();
        assertThat(denied.reason()).isEqualTo("not-allowed");
        verify(assistant, org.mockito.Mockito.times(1))
                .askWithToolFilter(any(), anyString(), any(SupportChatRequest.class),
                        any(SupportSink.class), any(), any(Predicate.class));
    }

    @Test
    void aRetriedMessageIdIsIgnored() {
        assertThat(bridge.handle(message("m1", "问")).accepted()).isTrue();
        DingTalkRobotBridge.Outcome again = bridge.handle(message("m1", "问"));
        assertThat(again.reason()).isEqualTo("duplicate");
    }

    @Test
    void thePerConversationRateLimitHolds() {
        assertThat(bridge.handle(message("m1", "一")).accepted()).isTrue();
        assertThat(bridge.handle(message("m2", "二")).accepted()).isTrue();
        DingTalkRobotBridge.Outcome third = bridge.handle(message("m3", "三"));
        assertThat(third.reason()).isEqualTo("rate-limited");
    }

    @Test
    void theAnswerIsReadOnlyAndIsPushedToTheSessionWebhook() {
        @SuppressWarnings("unchecked")
        ArgumentCaptor<Predicate<String>> filter = ArgumentCaptor.forClass(Predicate.class);
        doAnswer(invocation -> {
            SupportSink sink = invocation.getArgument(3);
            sink.delta("今天没有异常。");
            sink.done();
            return null;
        }).when(assistant).askWithToolFilter(any(), anyString(), any(SupportChatRequest.class),
                any(SupportSink.class), any(), any(Predicate.class));

        bridge.handle(message("m1", "今天正常吗"));

        verify(notifier).deliverQuiet(
                eq("https://oapi.dingtalk.com/robot/sendBySession?session=x"),
                eq(AlertWebhookFormat.DING_TALK), eq(null), eq("今天没有异常。"));
        verify(assistant).askWithToolFilter(any(AccessGuard.class), eq("zh"),
                any(SupportChatRequest.class), any(SupportSink.class), any(), filter.capture());
        assertThat(filter.getValue().test("list_projects")).isTrue();
        assertThat(filter.getValue().test("control_project")).isFalse();
        assertThat(filter.getValue().test("draft_project")).isFalse();
        assertThat(filter.getValue().test("update_project_params")).isFalse();
    }

    @Test
    void aWriteAttemptGetsAnExplicitReadOnlyNotice() {
        doAnswer(invocation -> {
            SupportSink sink = invocation.getArgument(3);
            sink.action(null);
            sink.delta("已准备。");
            sink.done();
            return null;
        }).when(assistant).askWithToolFilter(any(), anyString(), any(SupportChatRequest.class),
                any(SupportSink.class), any(), any(Predicate.class));

        bridge.handle(message("m1", "帮我启动一下"));

        ArgumentCaptor<String> text = ArgumentCaptor.forClass(String.class);
        verify(notifier).deliverQuiet(anyString(), any(), any(), text.capture());
        assertThat(text.getValue()).contains("已准备。").contains("ai.bridge.writeBlocked");
    }
}
