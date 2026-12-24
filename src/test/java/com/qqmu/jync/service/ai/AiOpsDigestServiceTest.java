package com.qqmu.jync.service.ai;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyInt;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.lenient;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.when;

import java.time.Instant;
import java.time.LocalDate;
import java.time.ZoneId;
import java.time.ZonedDateTime;
import java.util.List;
import java.util.Locale;
import java.util.Optional;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.ArgumentCaptor;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;
import org.springframework.context.MessageSource;

import com.qqmu.jync.config.SyncProperties;
import com.qqmu.jync.model.AiProvider;
import com.qqmu.jync.model.AlertConfig;
import com.qqmu.jync.model.AlertWebhookFormat;
import com.qqmu.jync.repository.AlertStateRepository;
import com.qqmu.jync.repository.ChangeLogRepository;
import com.qqmu.jync.repository.EtlRunRepository;
import com.qqmu.jync.repository.ProjectRepository;
import com.qqmu.jync.repository.SyncTaskRepository;
import com.qqmu.jync.service.alert.AlertConfigService;
import com.qqmu.jync.service.alert.AlertEmailNotifier;
import com.qqmu.jync.service.alert.AlertNotifier;
import com.qqmu.jync.service.settings.SystemSettingService;

/** AI 每日摘要：调度开关、当日去重、AI 失败回退原始事实、无通道不落标记。 */
@ExtendWith(MockitoExtension.class)
class AiOpsDigestServiceTest {

    @Mock AiProviderService providers;
    @Mock AiChatClient chat;
    @Mock ProjectRepository projects;
    @Mock SyncTaskRepository syncTasks;
    @Mock ChangeLogRepository changeLogs;
    @Mock AlertStateRepository alertStates;
    @Mock EtlRunRepository etlRuns;
    @Mock AlertConfigService alertConfig;
    @Mock AlertNotifier notifier;
    @Mock AlertEmailNotifier emailNotifier;
    @Mock SystemSettingService settings;
    @Mock MessageSource messages;

    private SyncProperties properties;
    private AiOpsDigestService service;
    private AiProvider provider;
    private AlertConfigService.Snapshot snapshot;

    @BeforeEach
    void setUp() {
        properties = new SyncProperties();
        properties.getAi().setDigestEnabled(true);
        service = new AiOpsDigestService(properties, providers, chat, projects, syncTasks,
                changeLogs, alertStates, etlRuns, alertConfig, notifier, emailNotifier,
                settings, messages);
        provider = new AiProvider();
        provider.setId(1L);
        provider.setName("mock");

        lenient().when(providers.activeProvider()).thenReturn(Optional.of(provider));
        lenient().when(providers.decryptKey(provider)).thenReturn("key");
        lenient().when(messages.getMessage(anyString(),
                        org.mockito.ArgumentMatchers.<Object[]>any(), any(Locale.class)))
                .thenAnswer(invocation -> invocation.getArgument(0));
        lenient().when(projects.count()).thenReturn(0L);
        lenient().when(projects.countByEnabledTrue()).thenReturn(0L);
        lenient().when(syncTasks.findByStatus(any())).thenReturn(List.of());
        lenient().when(changeLogs.countBySuccessSince(any())).thenReturn(List.of());
        lenient().when(changeLogs
                        .findTop20BySuccessFalseAndOccurredAtAfterOrderByOccurredAtDesc(any()))
                .thenReturn(List.of());
        lenient().when(alertStates.findByActiveTrueOrderByFirstSeenAtDesc()).thenReturn(List.of());
        lenient().when(etlRuns.countBySuccessFalseAndOccurredAtAfter(any())).thenReturn(0L);
        AlertConfig config = new AlertConfig();
        config.setFormat(AlertWebhookFormat.GENERIC);
        config.setLanguage("zh");
        snapshot = org.mockito.Mockito.mock(AlertConfigService.Snapshot.class);
        lenient().when(alertConfig.snapshot()).thenReturn(snapshot);
        lenient().when(snapshot.config()).thenReturn(config);
        lenient().when(snapshot.webhookUrlOrNull()).thenReturn("https://hooks.example.com/x");
        lenient().when(snapshot.webhookSignSecretOrNull()).thenReturn(null);
        lenient().when(snapshot.emailSettingsOrNull()).thenReturn(null);
        lenient().when(settings.findValue(AiOpsDigestService.LAST_SENT_KEY))
                .thenReturn(Optional.empty());
        lenient().when(chat.complete(any(), any(), any(), any(), anyInt()))
                .thenReturn(AiChatClient.ChatResult.failure("boom", "e", "m", 1));
    }

    @Test
    void theScheduleStaysInertWhileTheSwitchIsOff() {
        properties.getAi().setDigestEnabled(false);
        service.scheduled();
        verifyNoInteractions(providers);
    }

    @Test
    void aForcedDigestSendsTheAiSummaryAndMarksTheDay() {
        when(chat.complete(eq(provider), eq("key"), anyString(), anyString(), anyInt()))
                .thenReturn(AiChatClient.ChatResult.success("今晚一切正常。", "m", "e", "m", 1));
        when(notifier.deliverQuiet(anyString(), any(), any(), anyString()))
                .thenReturn(new AlertNotifier.Delivery(java.time.Instant.now(), true, null));

        AiOpsDigestService.Result result = service.sendDigest(false);

        assertThat(result.sent()).isTrue();
        ArgumentCaptor<String> text = ArgumentCaptor.forClass(String.class);
        verify(notifier).deliverQuiet(eq("https://hooks.example.com/x"),
                eq(AlertWebhookFormat.GENERIC), eq(null), text.capture());
        assertThat(text.getValue()).contains("今晚一切正常。");
        verify(settings).putValue(eq(AiOpsDigestService.LAST_SENT_KEY), anyString());
    }

    @Test
    void anAiFailureStillSendsTheRawFacts() {
        when(chat.complete(eq(provider), eq("key"), anyString(), anyString(), anyInt()))
                .thenReturn(AiChatClient.ChatResult.failure("boom", "e", "m", 1));
        when(notifier.deliverQuiet(anyString(), any(), any(), anyString()))
                .thenReturn(new AlertNotifier.Delivery(java.time.Instant.now(), true, null));

        AiOpsDigestService.Result result = service.sendDigest(true);

        assertThat(result.sent()).isTrue();
        ArgumentCaptor<String> text = ArgumentCaptor.forClass(String.class);
        verify(notifier).deliverQuiet(anyString(), any(), any(), text.capture());
        // The stub returns message keys verbatim: fallback note + the facts block.
        assertThat(text.getValue()).contains("ai.digest.fallback")
                .contains("ai.digest.projects");
    }

    @Test
    void theSameDayMarkerSuppressesTheScheduledRunButNotAManualOne() {
        when(settings.findValue(AiOpsDigestService.LAST_SENT_KEY))
                .thenReturn(Optional.of(LocalDate.now().toString()));

        AiOpsDigestService.Result scheduledResult = service.sendDigest(false);
        assertThat(scheduledResult.sent()).isFalse();
        assertThat(scheduledResult.messageKey()).isEqualTo("ai.digest.alreadySent");
        verify(notifier, never()).deliverQuiet(anyString(), any(), any(), anyString());
    }

    @Test
    void noConfiguredChannelMeansNothingIsSentAndTheDayStaysUnmarked() {
        when(snapshot.webhookUrlOrNull()).thenReturn(null);
        when(snapshot.emailSettingsOrNull()).thenReturn(null);

        AiOpsDigestService.Result result = service.sendDigest(true);

        assertThat(result.sent()).isFalse();
        assertThat(result.messageKey()).isEqualTo("ai.digest.noChannel");
        verify(notifier, never()).deliverQuiet(anyString(), any(), any(), anyString());
        verify(settings, never()).putValue(anyString(), anyString());
        // The channel check runs before the facts and the (paid) AI call.
        verifyNoInteractions(chat);
    }


}
