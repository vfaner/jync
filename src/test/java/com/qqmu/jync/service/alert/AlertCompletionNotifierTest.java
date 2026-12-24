package com.qqmu.jync.service.alert;

import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import java.util.Map;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.ArgumentCaptor;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;
import org.springframework.context.MessageSource;

import com.qqmu.jync.model.AlertConfig;
import com.qqmu.jync.model.AlertWebhookFormat;
import com.qqmu.jync.service.openapi.OpenApiEvent;

/** 完成通知：仅成功事件、仅勾选类型、仅启用时发送；失败归告警体系不重复。 */
@ExtendWith(MockitoExtension.class)
class AlertCompletionNotifierTest {

    @Mock AlertConfigService configService;
    @Mock AlertNotifier notifier;
    @Mock AlertEmailNotifier emailNotifier;
    @Mock MessageSource messages;

    private AlertConfig config;
    private AlertCompletionNotifier listener;

    @BeforeEach
    void setUp() {
        config = new AlertConfig();
        config.setEnabled(true);
        config.setFormat(AlertWebhookFormat.DING_TALK);
        config.setCompletionEvents("ETL_RUN_FINISHED");
        AlertConfigService.Snapshot snapshot =
                org.mockito.Mockito.mock(AlertConfigService.Snapshot.class);
        org.mockito.Mockito.lenient().when(configService.snapshot()).thenReturn(snapshot);
        org.mockito.Mockito.lenient().when(snapshot.config()).thenReturn(config);
        org.mockito.Mockito.lenient().when(snapshot.webhookUrlOrNull())
                .thenReturn("https://hook.example/x");
        org.mockito.Mockito.lenient().when(snapshot.webhookSignSecretOrNull()).thenReturn(null);
        org.mockito.Mockito.lenient().when(snapshot.emailSettingsOrNull()).thenReturn(null);
        org.mockito.Mockito.lenient().when(messages.getMessage(anyString(), any(), any()))
                .thenAnswer(invocation -> invocation.getArgument(0));
        listener = new AlertCompletionNotifier(configService, notifier, emailNotifier, messages);
    }

    private static OpenApiEvent etl(boolean success) {
        return new OpenApiEvent(OpenApiEvent.ETL_RUN_FINISHED, "etl-task", 5L, 9L, success,
                Map.of());
    }

    @Test
    void aTickedSuccessfulCompletionReachesTheWebhookChannel() {
        listener.on(etl(true));

        ArgumentCaptor<String> text = ArgumentCaptor.forClass(String.class);
        verify(notifier).send(eq("https://hook.example/x"), eq(AlertWebhookFormat.DING_TALK),
                eq(null), text.capture());
        org.assertj.core.api.Assertions.assertThat(text.getValue())
                .contains("alert.webhook.completion");
    }

    @Test
    void failuresAlertsOwnThemSoCompletionSkipsThem() {
        listener.on(etl(false));
        verify(notifier, never()).send(anyString(), any(), any(), anyString());
    }

    @Test
    void untickedTypesAndDisabledConfigSendNothing() {
        config.setCompletionEvents(null);
        listener.on(etl(true));
        verify(notifier, never()).send(anyString(), any(), any(), anyString());

        config.setCompletionEvents("ETL_RUN_FINISHED");
        config.setEnabled(false);
        listener.on(etl(true));
        verify(notifier, never()).send(anyString(), any(), any(), anyString());
    }

    @Test
    void repeatedEventsForTheSameEntityAreDeduplicatedWithinTheWindow() {
        // A busy polling project publishes PROJECT_RUN_FINISHED every couple of seconds;
        // without the window the shared alert queue would be flooded.
        config.setCompletionEvents("ETL_RUN_FINISHED");
        listener.on(etl(true));
        listener.on(etl(true));
        verify(notifier, org.mockito.Mockito.times(1))
                .send(anyString(), any(), any(), anyString());
    }

    /**
     * A suppressed event must not refresh the window timestamp: with a project publishing
     * every couple of seconds, the old put-before-check made the 5-minute window slide
     * forever and the second notice never went out.
     */
    @Test
    void aSuppressedEventDoesNotSlideTheWindow() throws Exception {
        config.setCompletionEvents("ETL_RUN_FINISHED");
        listener.on(etl(true));

        java.lang.reflect.Field field =
                AlertCompletionNotifier.class.getDeclaredField("lastSent");
        field.setAccessible(true);
        @SuppressWarnings("unchecked")
        Map<String, Long> lastSent = (Map<String, Long>) field.get(listener);
        String key = "etl-task:5:ETL_RUN_FINISHED:9";
        long first = lastSent.get(key);
        org.assertj.core.api.Assertions.assertThat(first).isNotNull();

        Thread.sleep(5);
        listener.on(etl(true));

        org.assertj.core.api.Assertions.assertThat(lastSent.get(key)).isEqualTo(first);
    }

    @Test
    void twoDistinctRunsOfTheSameTaskWithinTheWindowBothNotify() {
        config.setCompletionEvents("ETL_RUN_FINISHED");
        listener.on(etl(true));
        listener.on(new OpenApiEvent(OpenApiEvent.ETL_RUN_FINISHED, "etl-task", 5L, 10L,
                true, Map.of()));

        verify(notifier, org.mockito.Mockito.times(2))
                .send(anyString(), any(), any(), anyString());
    }

    @Test
    void foreignEventTypesAreIgnored() {
        listener.on(new OpenApiEvent("webhook.test", "system", 1L, null, true, Map.of()));
        verify(notifier, never()).send(anyString(), any(), any(), anyString());
    }

    @Test
    void theCustomMessageTemplateIsUsedWhenConfigured() {
        config.setWebhookMessageTemplate("[完成] {kind} {category}");
        listener.on(etl(true));

        ArgumentCaptor<String> text = ArgumentCaptor.forClass(String.class);
        verify(notifier).send(anyString(), any(), any(), text.capture());
        org.assertj.core.api.Assertions.assertThat(text.getValue())
                .startsWith("[完成] alert.kind.completion ");
    }
    @Test
    void batchMemberEtlEventsAreNotSentAsStandaloneEtlNotices() {
        listener.on(new OpenApiEvent(OpenApiEvent.ETL_RUN_FINISHED, "etl-task", 5L, 9L, true,
                Map.of("batchRunId", "batch-1", "trigger", "SCHEDULE")));
        verify(notifier, never()).send(anyString(), any(), any(), anyString());
    }

    @Test
    void workflowNodeEtlEventsAreNotSentAsStandaloneEtlNotices() {
        listener.on(new OpenApiEvent(OpenApiEvent.ETL_RUN_FINISHED, "etl-task", 5L, 9L, true,
                Map.of("trigger", "WORKFLOW")));
        verify(notifier, never()).send(anyString(), any(), any(), anyString());
    }

    @Test
    void aTickedBatchCompletionSendsOneSummaryNotice() {
        config.setCompletionEvents("ETL_BATCH_RUN_FINISHED");
        listener.on(new OpenApiEvent(OpenApiEvent.ETL_BATCH_RUN_FINISHED, "etl-batch", 7L,
                null, true, Map.of(
                        "batchRunId", "batch-run-1",
                        "members", 3, "ok", 3, "failed", 0, "skipped", 0,
                        "rowsRead", 30, "rowsWritten", 30, "trigger", "MANUAL")));

        verify(notifier).send(eq("https://hook.example/x"), eq(AlertWebhookFormat.DING_TALK),
                eq(null), anyString());
        verify(messages).getMessage(eq("alert.completion.batchSummary"), any(),
                eq(java.util.Locale.SIMPLIFIED_CHINESE));
    }

    @Test
    void distinctBatchRunsInsideTheWindowAreBothNotified() {
        config.setCompletionEvents("ETL_BATCH_RUN_FINISHED");
        listener.on(new OpenApiEvent(OpenApiEvent.ETL_BATCH_RUN_FINISHED, "etl-batch", 7L,
                null, true, Map.of("batchRunId", "batch-run-1", "members", 1, "ok", 1,
                "rowsRead", 2, "rowsWritten", 2)));
        listener.on(new OpenApiEvent(OpenApiEvent.ETL_BATCH_RUN_FINISHED, "etl-batch", 7L,
                null, true, Map.of("batchRunId", "batch-run-2", "members", 1, "ok", 1,
                "rowsRead", 2, "rowsWritten", 2)));

        verify(notifier, org.mockito.Mockito.times(2))
                .send(anyString(), any(), any(), anyString());
    }

    @Test
    void theCompletionTextRendersTheBatchSummaryFromEventData() {
        org.springframework.context.support.ResourceBundleMessageSource source =
                new org.springframework.context.support.ResourceBundleMessageSource();
        source.setBasenames("i18n/messages");
        source.setDefaultEncoding("UTF-8");
        source.setFallbackToSystemLocale(false);
        AlertCompletionNotifier real = new AlertCompletionNotifier(configService, notifier,
                emailNotifier, source);
        config.setCompletionEvents("ETL_BATCH_RUN_FINISHED");
        config.setLanguage(AlertConfig.LANGUAGE_ZH_CN);

        real.on(new OpenApiEvent(OpenApiEvent.ETL_BATCH_RUN_FINISHED, "etl-batch", 7L, null,
                true, Map.of("batchRunId", "run-1", "members", 3, "ok", 3,
                "failed", 0, "skipped", 0, "rowsRead", 120, "rowsWritten", 118)));

        ArgumentCaptor<String> text = ArgumentCaptor.forClass(String.class);
        verify(notifier).send(eq("https://hook.example/x"), eq(AlertWebhookFormat.DING_TALK),
                eq(null), text.capture());
        org.assertj.core.api.Assertions.assertThat(text.getValue())
                .contains("ETL 批次完成")
                .contains("3/3 个成员成功")
                .contains("读取 120 行")
                .contains("写入 118 行");
    }

}
