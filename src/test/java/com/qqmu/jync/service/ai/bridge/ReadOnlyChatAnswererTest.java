package com.qqmu.jync.service.ai.bridge;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import java.util.Locale;
import java.util.function.Predicate;

import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;
import org.springframework.context.MessageSource;

import com.qqmu.jync.service.ai.support.SupportAssistantService;
import com.qqmu.jync.service.ai.support.SupportChatRequest;
import com.qqmu.jync.service.ai.support.SupportSink;
import com.qqmu.jync.service.ai.support.SupportToolRegistry;

class ReadOnlyChatAnswererTest {

    @Test
    void onlyExplicitlyReadOnlyToolsAreExposedAndWriteAttemptsGetNotice() {
        SupportAssistantService assistant = mock(SupportAssistantService.class);
        SupportToolRegistry tools = mock(SupportToolRegistry.class);
        when(tools.isReadOnly("list_projects")).thenReturn(true);
        when(tools.isReadOnly("control_project")).thenReturn(false);
        MessageSource messages = mock(MessageSource.class);
        when(messages.getMessage(anyString(), any(), any(Locale.class)))
                .thenAnswer(invocation -> invocation.getArgument(0));
        doAnswer(invocation -> {
            SupportSink sink = invocation.getArgument(3);
            sink.action(null);
            sink.delta("已准备。");
            sink.done();
            return null;
        }).when(assistant).askWithToolFilter(any(), anyString(), any(SupportChatRequest.class),
                any(SupportSink.class), any(), any(Predicate.class));
        ReadOnlyChatAnswerer answerer = new ReadOnlyChatAnswerer(assistant, tools, messages);

        String reply = answerer.answer("feishu", "ou_1", "帮我启动");

        assertThat(reply).isEqualTo("已准备。\nai.bridge.writeBlocked");
        @SuppressWarnings("unchecked")
        ArgumentCaptor<Predicate<String>> filter = ArgumentCaptor.forClass(Predicate.class);
        verify(assistant).askWithToolFilter(any(), eq("zh"), any(SupportChatRequest.class),
                any(SupportSink.class), any(), filter.capture());
        assertThat(filter.getValue().test("list_projects")).isTrue();
        assertThat(filter.getValue().test("control_project")).isFalse();
        assertThat(filter.getValue().test("anything_else")).isFalse();
    }

    @Test
    void aLongWriteAttemptStillKeepsTheReadOnlyNotice() {
        SupportAssistantService assistant = mock(SupportAssistantService.class);
        SupportToolRegistry tools = mock(SupportToolRegistry.class);
        MessageSource messages = mock(MessageSource.class);
        when(messages.getMessage(anyString(), any(), any(Locale.class)))
                .thenAnswer(invocation -> invocation.getArgument(0));
        doAnswer(invocation -> {
            SupportSink sink = invocation.getArgument(3);
            sink.action(null);
            sink.delta("x".repeat(3_500));
            sink.done();
            return null;
        }).when(assistant).askWithToolFilter(any(), anyString(), any(SupportChatRequest.class),
                any(SupportSink.class), any(), any(Predicate.class));
        ReadOnlyChatAnswerer answerer = new ReadOnlyChatAnswerer(assistant, tools, messages);

        String reply = answerer.answer("feishu", "ou_1", "帮我启动");

        assertThat(reply).endsWith("\nai.bridge.writeBlocked");
        assertThat(reply.length()).isLessThanOrEqualTo(ReadOnlyChatAnswerer.MAX_REPLY_CHARS);
    }

    @Test
    void aLongReadOnlyAnswerIsTruncatedWithinTheReplyLimit() {
        SupportAssistantService assistant = mock(SupportAssistantService.class);
        SupportToolRegistry tools = mock(SupportToolRegistry.class);
        MessageSource messages = mock(MessageSource.class);
        when(messages.getMessage(anyString(), any(), any(Locale.class)))
                .thenAnswer(invocation -> invocation.getArgument(0));
        doAnswer(invocation -> {
            SupportSink sink = invocation.getArgument(3);
            sink.delta("x".repeat(3_500));
            sink.done();
            return null;
        }).when(assistant).askWithToolFilter(any(), anyString(), any(SupportChatRequest.class),
                any(SupportSink.class), any(), any(Predicate.class));
        ReadOnlyChatAnswerer answerer = new ReadOnlyChatAnswerer(assistant, tools, messages);

        String reply = answerer.answer("feishu", "ou_1", "详细说明");

        assertThat(reply.length()).isLessThanOrEqualTo(ReadOnlyChatAnswerer.MAX_REPLY_CHARS);
        assertThat(reply).endsWith("…");
    }
}
