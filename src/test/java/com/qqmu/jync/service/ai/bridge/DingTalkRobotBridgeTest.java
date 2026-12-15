package com.qqmu.jync.service.ai.bridge;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.lenient;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import java.util.concurrent.ExecutorService;
import java.util.concurrent.RejectedExecutionException;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;

import com.qqmu.jync.model.AlertWebhookFormat;
import com.qqmu.jync.service.alert.AlertNotifier;

/** 钉钉只读问答桥：签名、白名单、去重、限流、反馈与回发。 */
@ExtendWith(MockitoExtension.class)
class DingTalkRobotBridgeTest {

    @Mock AiBridgeSettings bridgeSettings;
    @Mock ReadOnlyChatAnswerer answerer;
    @Mock AlertNotifier notifier;

    private DingTalkRobotBridge bridge;

    @BeforeEach
    void setUp() {
        lenient().when(bridgeSettings.enabled()).thenReturn(true);
        lenient().when(bridgeSettings.appSecret()).thenReturn("sekrit");
        lenient().when(bridgeSettings.allowedConversations()).thenReturn("cid-1");
        lenient().when(bridgeSettings.rateLimitPerMinute()).thenReturn(2);
        lenient().when(answerer.answer(anyString(), any(), anyString()))
                .thenReturn("今天没有异常。");
        lenient().when(answerer.localize(anyString()))
                .thenAnswer(invocation -> invocation.getArgument(0));
        ExecutorService direct = mock(ExecutorService.class);
        lenient().doAnswer(invocation -> {
            ((Runnable) invocation.getArgument(0)).run();
            return null;
        }).when(direct).submit(any(Runnable.class));
        bridge = new DingTalkRobotBridge(bridgeSettings, answerer, notifier, direct);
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
        verify(answerer, org.mockito.Mockito.times(1))
                .answer(eq("dingtalk"), any(), anyString());
    }

    @Test
    void aRetriedMessageIdIsIgnored() {
        assertThat(bridge.handle(message("m1", "问")).accepted()).isTrue();
        DingTalkRobotBridge.Outcome again = bridge.handle(message("m1", "问"));
        assertThat(again.reason()).isEqualTo("duplicate");
    }

    @Test
    void aRetriedMessageDoesNotConsumeTheRateBudget() {
        when(bridgeSettings.rateLimitPerMinute()).thenReturn(1);

        assertThat(bridge.handle(message("m1", "问")).accepted()).isTrue();
        assertThat(bridge.handle(message("m1", "问")).reason()).isEqualTo("duplicate");
        assertThat(bridge.handle(message("m2", "再问")).reason()).isEqualTo("rate-limited");
    }

    @Test
    void thePerConversationRateLimitHoldsAndSendsANotice() {
        assertThat(bridge.handle(message("m1", "一")).accepted()).isTrue();
        assertThat(bridge.handle(message("m2", "二")).accepted()).isTrue();
        DingTalkRobotBridge.Outcome third = bridge.handle(message("m3", "三"));
        assertThat(third.reason()).isEqualTo("rate-limited");
        verify(notifier).deliverQuiet(
                eq("https://oapi.dingtalk.com/robot/sendBySession?session=x"),
                eq(AlertWebhookFormat.DING_TALK), eq(null), eq("ai.bridge.rateLimited"));
    }

    @Test
    void aFullQueueGetsABusyNoticeWhenTheFeedbackChannelStillWorks() {
        ExecutorService rejecting = mock(ExecutorService.class);
        when(rejecting.submit(any(Runnable.class)))
                .thenThrow(new RejectedExecutionException("full"));
        ExecutorService feedback = mock(ExecutorService.class);
        doAnswerExecutesInline(feedback);
        DingTalkRobotBridge busy = new DingTalkRobotBridge(
                bridgeSettings, answerer, notifier, rejecting, feedback);

        DingTalkRobotBridge.Outcome outcome = busy.handle(message("m1", "问"));

        assertThat(outcome.reason()).isEqualTo("busy");
        verify(notifier).deliverQuiet(
                eq("https://oapi.dingtalk.com/robot/sendBySession?session=x"),
                eq(AlertWebhookFormat.DING_TALK), eq(null), eq("ai.bridge.busy"));
    }

    private static void doAnswerExecutesInline(ExecutorService executor) {
        lenient().doAnswer(invocation -> {
            ((Runnable) invocation.getArgument(0)).run();
            return null;
        }).when(executor).submit(any(Runnable.class));
    }

    @Test
    void theAnswerIsPushedToTheSessionWebhook() {
        bridge.handle(message("m1", "今天正常吗"));

        verify(notifier).deliverQuiet(
                eq("https://oapi.dingtalk.com/robot/sendBySession?session=x"),
                eq(AlertWebhookFormat.DING_TALK), eq(null), eq("今天没有异常。"));
        verify(answerer).answer("dingtalk", "staff-1", "今天正常吗");
    }

    @Test
    void aWriteAttemptGetsAnExplicitReadOnlyNoticeThroughTheAnswerer() {
        when(answerer.answer(anyString(), any(), anyString()))
                .thenReturn("已准备。\nai.bridge.writeBlocked");

        bridge.handle(message("m1", "帮我启动一下"));

        verify(notifier).deliverQuiet(anyString(), any(), any(),
                eq("已准备。\nai.bridge.writeBlocked"));
    }
}
