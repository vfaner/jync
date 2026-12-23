package com.qqmu.jync.service.ai;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.ArgumentMatchers.nullable;
import static org.mockito.Mockito.lenient;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.when;

import java.time.Instant;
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
import com.qqmu.jync.model.AlertConfig;
import com.qqmu.jync.model.AlertWebhookFormat;
import com.qqmu.jync.model.ScheduledReport;
import com.qqmu.jync.model.SmtpSecurity;
import com.qqmu.jync.repository.AlertStateRepository;
import com.qqmu.jync.repository.ChangeLogRepository;
import com.qqmu.jync.repository.EtlBatchRepository;
import com.qqmu.jync.repository.EtlBatchRunRepository;
import com.qqmu.jync.repository.EtlBatchSummary;
import com.qqmu.jync.repository.EtlRunRepository;
import com.qqmu.jync.repository.EtlRunSummary;
import com.qqmu.jync.repository.EtlTaskRepository;
import com.qqmu.jync.repository.EtlWorkflowRepository;
import com.qqmu.jync.repository.EtlWorkflowRunRepository;
import com.qqmu.jync.repository.ProjectRepository;
import com.qqmu.jync.repository.SyncProgressRepository;
import com.qqmu.jync.repository.SyncTaskRepository;
import com.qqmu.jync.service.alert.AlertConfigService;
import com.qqmu.jync.service.alert.AlertEmailNotifier;
import com.qqmu.jync.service.alert.AlertNotifier;
import com.qqmu.jync.service.alert.SmtpSettings;
import com.qqmu.jync.service.settings.SystemSettingService;

@ExtendWith(MockitoExtension.class)
class ScheduledReportRunnerTest {

    @Mock ScheduledReportService reports;
    @Mock AlertConfigService alertConfig;
    @Mock AlertNotifier notifier;
    @Mock AlertEmailNotifier emailNotifier;
    @Mock AiProviderService providers;
    @Mock AiChatClient chat;
    @Mock SystemSettingService settings;
    @Mock MessageSource messages;
    @Mock ProjectRepository projects;
    @Mock SyncTaskRepository syncTasks;
    @Mock ChangeLogRepository changeLogs;
    @Mock SyncProgressRepository syncProgress;
    @Mock AlertStateRepository alertStates;
    @Mock EtlRunRepository etlRuns;
    @Mock EtlBatchRunRepository batchRuns;
    @Mock EtlWorkflowRunRepository workflowRuns;
    @Mock EtlTaskRepository etlTasks;
    @Mock EtlBatchRepository etlBatches;
    @Mock EtlWorkflowRepository etlWorkflows;

    private ScheduledReportRunner runner;
    private AlertConfig config;

    @BeforeEach
    void setUp() {
        runner = new ScheduledReportRunner(reports, alertConfig, notifier, emailNotifier,
                providers, chat, settings, messages, new SyncProperties(), projects, syncTasks,
                changeLogs, syncProgress, alertStates, etlRuns, batchRuns, workflowRuns,
                etlTasks, etlBatches, etlWorkflows);
        config = new AlertConfig();
        config.setFormat(AlertWebhookFormat.GENERIC);
        config.setLanguage("zh_CN");
        lenient().when(alertConfig.load()).thenReturn(config);
        lenient().when(alertConfig.webhookUrlOrNull()).thenReturn("https://hooks.example.com/x");
        lenient().when(alertConfig.webhookSignSecretOrNull()).thenReturn(null);
        lenient().when(alertConfig.emailSettingsOrNull()).thenReturn(null);
        lenient().when(settings.findValue(anyString())).thenReturn(Optional.empty());
        lenient().when(messages.getMessage(anyString(), nullable(Object[].class),
                        any(Locale.class)))
                .thenAnswer(invocation -> invocation.getArgument(0));
        lenient().when(projects.count()).thenReturn(0L);
        lenient().when(projects.countByEnabledTrue()).thenReturn(0L);
        lenient().when(syncTasks.findByStatus(any())).thenReturn(List.of());
        lenient().when(changeLogs.countBySuccessBetweenScoped(any(), any(), nullable(Long.class)))
                .thenReturn(List.of());
        lenient().when(changeLogs.countDistinctObjectsBetweenScoped(any(), any(),
                nullable(Long.class))).thenReturn(0L);
        lenient().when(changeLogs.sumAffectedRowsBetweenScoped(any(), any(), nullable(Long.class)))
                .thenReturn(0L);
        lenient().when(changeLogs.topFailuresBetweenScoped(any(), any(), nullable(Long.class), any()))
                .thenReturn(List.of());
        lenient().when(syncProgress.sumRowsSyncedScoped(nullable(Long.class))).thenReturn(0L);
        lenient().when(etlRuns.summaryBetween(nullable(Long.class), any(), any()))
                .thenReturn(new EtlRunSummary(0L, 0L, 0L));
        lenient().when(batchRuns.summaryBetween(nullable(Long.class), any(), any()))
                .thenReturn(new EtlBatchSummary(0L, 0L, 0L));
        lenient().when(workflowRuns.countByStatusBetween(nullable(Long.class), any(), any()))
                .thenReturn(List.of());
        lenient().when(alertStates.findByActiveTrueOrderByFirstSeenAtDesc()).thenReturn(List.of());
        lenient().when(projects.findAllById(any())).thenReturn(List.of());
        lenient().when(notifier.deliverQuiet(anyString(), any(), any(), anyString()))
                .thenReturn(new AlertNotifier.Delivery(Instant.now(), true, null));
        lenient().when(emailNotifier.deliverQuiet(any(), anyString(), anyString()))
                .thenReturn(new AlertEmailNotifier.Delivery(Instant.now(), true, null));
    }

    private ScheduledReport report() {
        ScheduledReport r = new ScheduledReport();
        r.setId(7L);
        r.setName("weekly");
        r.setPeriod("WEEKLY");
        r.setSendTime("09:30");
        r.setWeekday(1);
        r.setWebhookEnabled(true);
        r.setEmailEnabled(false);
        return r;
    }

    @Test
    void scheduleAndPeriodTokenMatchTheConfiguredCadence() {
        ZoneId zone = ZoneId.of("Asia/Shanghai");
        ZonedDateTime monday = ZonedDateTime.of(2026, 12, 21, 9, 30, 0, 0, zone);
        ScheduledReport r = report();
        assertThat(ScheduledReportRunner.reportDue(r, monday)).isTrue();
        r.setSendTime("09:31");
        assertThat(ScheduledReportRunner.reportDue(r, monday)).isFalse();
        r.setSendTime("09:30");
        r.setWeekday(2);
        assertThat(ScheduledReportRunner.reportDue(r, monday)).isFalse();
        r.setPeriod("MONTHLY");
        r.setMonthDay(21);
        assertThat(ScheduledReportRunner.reportDue(r, monday)).isTrue();
        assertThat(ScheduledReportRunner.reportToken("WEEKLY", monday, zone)).isEqualTo("2026-W52");
        assertThat(ScheduledReportRunner.reportToken("MONTHLY", monday, zone)).isEqualTo("2026-11");
        assertThat(ScheduledReportRunner.markerKey(7L)).isEqualTo("ai.digest.report.last-sent.7");
    }

    @Test
    void aWebhookReportRendersItsTemplateAndMarksThePeriod() {
        ScheduledReport r = report();
        r.setMessageTemplate("CUSTOM {period} {periodCode} {range}\\n{summary}");

        ScheduledReportRunner.Result result = runner.sendReport(r, false);

        assertThat(result.sent()).isTrue();
        ArgumentCaptor<String> text = ArgumentCaptor.forClass(String.class);
        verify(notifier).deliverQuiet(anyString(), any(), any(), text.capture());
        assertThat(text.getValue()).startsWith("CUSTOM ")
                .contains("WEEKLY").contains("ai.report.sync.summary");
        verify(settings).putValue(eq("ai.digest.report.last-sent.7"), anyString());
        verify(reports).recordResult(7L, "ai.report.sent");
        verify(emailNotifier, never()).deliverQuiet(any(), anyString(), anyString());
    }

    @Test
    void aManualSendDoesNotConsumeTheMarker() {
        ScheduledReportRunner.Result result = runner.sendReport(report(), true);
        assertThat(result.sent()).isTrue();
        verify(settings, never()).putValue(anyString(), anyString());
    }

    @Test
    void anEmailOnlyReportUsesTheSharedMessageTemplateAndHeaderSubject() {
        ScheduledReport r = report();
        r.setWebhookEnabled(false);
        r.setEmailEnabled(true);
        r.setMessageTemplate("SHARED {periodCode} {facts}");
        when(alertConfig.emailSettingsOrNull()).thenReturn(new SmtpSettings(
                "smtp.example.com", 587, SmtpSecurity.STARTTLS, null, null,
                "jync@example.com", List.of("ops@example.com")));

        ScheduledReportRunner.Result result = runner.sendReport(r, true);

        assertThat(result.sent()).isTrue();
        ArgumentCaptor<String> subject = ArgumentCaptor.forClass(String.class);
        ArgumentCaptor<String> body = ArgumentCaptor.forClass(String.class);
        verify(emailNotifier).deliverQuiet(any(), subject.capture(), body.capture());
        assertThat(subject.getValue()).isEqualTo("ai.report.header");
        assertThat(body.getValue()).startsWith("SHARED ");
        verify(notifier, never()).deliverQuiet(anyString(), any(), any(), anyString());
    }

    @Test
    void projectScopeOnlyQueriesThatProjectAndOmitsEtlSections() {
        ScheduledReport r = report();
        r.setScopeType("PROJECT");
        r.setScopeId(42L);
        Instant until = Instant.parse("2026-12-21T02:00:00Z");
        Instant since = until.minusSeconds(86400);

        String facts = runner.reportFacts(r, Locale.SIMPLIFIED_CHINESE, "DAILY", since, until);

        assertThat(facts).contains("ai.report.scope.project", "ai.report.sync.summary")
                .doesNotContain("ai.report.etlTasks.summary");
        verify(changeLogs).countBySuccessBetweenScoped(since, until, 42L);
        verify(syncProgress).sumRowsSyncedScoped(42L);
    }

    @Test
    void allScopeIncludesSyncEtlBatchWorkflowAndAlerts() {
        Instant until = Instant.parse("2026-12-21T02:00:00Z");
        String facts = runner.reportFacts(report(), Locale.SIMPLIFIED_CHINESE, "WEEKLY",
                until.minusSeconds(7 * 86400), until);

        assertThat(facts).contains("ai.report.scope.all", "ai.report.sync.summary",
                "ai.report.etlTasks.summary", "ai.report.etlBatches.summary",
                "ai.report.etlWorkflows.summary", "ai.digest.alerts");
    }

    @Test
    void anAiReportFallsBackToFactsWhenNoProviderIsEnabled() {
        ScheduledReport r = report();
        r.setAiEnabled(true);
        when(providers.activeProvider()).thenReturn(Optional.empty());

        ScheduledReportRunner.Result result = runner.sendReport(r, true);

        assertThat(result.sent()).isTrue();
        verifyNoInteractions(chat);
    }
}
