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
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.ArgumentCaptor;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;
import org.springframework.context.MessageSource;

import com.qqmu.jync.config.SyncProperties;
import com.qqmu.jync.model.AlertConfig;
import com.qqmu.jync.model.AlertState;
import com.qqmu.jync.model.AlertWebhookFormat;
import com.qqmu.jync.model.EtlWorkflowRunStatus;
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
import com.qqmu.jync.service.alert.AlertRecoveryService;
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
    @Mock AlertRecoveryService alertRecoveryService;
    @Mock EtlRunRepository etlRuns;
    @Mock EtlBatchRunRepository batchRuns;
    @Mock EtlWorkflowRunRepository workflowRuns;
    @Mock EtlTaskRepository etlTasks;
    @Mock EtlBatchRepository etlBatches;
    @Mock EtlWorkflowRepository etlWorkflows;

    private ScheduledReportRunner runner;
    private AlertConfig config;
    private AlertConfigService.Snapshot snapshot;

    @BeforeEach
    void setUp() {
        runner = new ScheduledReportRunner(reports, alertConfig, notifier, emailNotifier,
                providers, chat, settings, messages, new SyncProperties(), projects, syncTasks,
                changeLogs, syncProgress, alertStates, etlRuns, batchRuns, workflowRuns,
                etlTasks, etlBatches, etlWorkflows, alertRecoveryService);
        config = new AlertConfig();
        config.setFormat(AlertWebhookFormat.GENERIC);
        config.setLanguage("zh_CN");
        snapshot = org.mockito.Mockito.mock(AlertConfigService.Snapshot.class);
        lenient().when(alertConfig.snapshot()).thenReturn(snapshot);
        lenient().when(snapshot.config()).thenReturn(config);
        lenient().when(snapshot.webhookUrlOrNull()).thenReturn("https://hooks.example.com/x");
        lenient().when(snapshot.webhookSignSecretOrNull()).thenReturn(null);
        lenient().when(snapshot.emailSettingsOrNull()).thenReturn(null);
        lenient().when(settings.findValue(anyString())).thenReturn(Optional.empty());
        lenient().when(settings.findAllValues(any())).thenReturn(Map.of());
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
        lenient().when(alertRecoveryService.countBetween(any(), any(), nullable(Long.class)))
                .thenReturn(0L);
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
        verify(reports).recordOutcome(eq(7L), eq("MANUAL"), eq("WEEKLY"), anyString(),
                any(), eq(true), eq("ai.report.sent"), any(), eq(false),
                org.mockito.ArgumentMatchers.isNull());
        verify(emailNotifier, never()).deliverQuiet(any(), anyString(), anyString());
    }

    @Test
    void partialChannelFailureIsReportedInsteadOfFullSuccess() {
        ScheduledReport r = report();
        r.setEmailEnabled(true);
        when(snapshot.emailSettingsOrNull()).thenReturn(new SmtpSettings(
                "smtp.example.com", 587, SmtpSecurity.STARTTLS, null, null,
                "jync@example.com", List.of("ops@example.com")));
        when(emailNotifier.deliverQuiet(any(), anyString(), anyString()))
                .thenReturn(new AlertEmailNotifier.Delivery(Instant.now(), false, "smtp down"));

        ScheduledReportRunner.Result result = runner.sendReport(r, false);

        assertThat(result.sent()).isTrue();
        assertThat(result.messageKey()).isEqualTo("ai.report.partial");
        assertThat(result.detail()).contains("Email").contains("smtp down");
        assertThat(result.retryPending()).isTrue();
        assertThat(result.retryChannels()).isEqualTo("EMAIL");
        verify(notifier).deliverQuiet(anyString(), any(), any(), anyString());
        verify(settings).putValue(eq("ai.digest.report.last-sent.7"), anyString());
    }

    @Test
    void aMissedMinuteInsideTheGraceWindowIsCaughtUpWithoutCrossingThePeriod() {
        ZoneId zone = ZoneId.of("Asia/Shanghai");
        ScheduledReport daily = new ScheduledReport();
        daily.setPeriod("DAILY");
        daily.setSendTime("23:55");
        ZonedDateTime sameDay = ZonedDateTime.of(2026, 12, 24, 23, 59, 0, 0, zone);
        assertThat(ScheduledReportRunner.reportDue(daily, sameDay)).isFalse();
        assertThat(ScheduledReportRunner.reportDueWithinGrace(daily, sameDay)).isTrue();
        // 00:05 belongs to the next day's token; yesterday's slot must not mark today sent.
        ZonedDateTime afterMidnight = ZonedDateTime.of(2026, 12, 25, 0, 5, 0, 0, zone);
        assertThat(ScheduledReportRunner.reportDueWithinGrace(daily, afterMidnight)).isFalse();
        ZonedDateTime lateToday = ZonedDateTime.of(2026, 12, 25, 1, 0, 0, 0, zone);
        assertThat(ScheduledReportRunner.reportDueWithinGrace(daily, lateToday)).isFalse();
    }

    @Test
    void retryPendingCrossesPeriodButStillHonoursTheAttemptLimit() {
        ZoneId zone = ZoneId.of("Asia/Shanghai");
        ScheduledReport r = report();
        r.setPeriod("DAILY");
        r.setSendTime("23:55");
        r.setNextRetryAt(Instant.parse("2026-12-24T16:05:00Z")); // 00:05 next day Shanghai
        r.setRetryToken("2026-12-24");
        r.setRetryCount(1);
        ZonedDateTime now = ZonedDateTime.of(2026, 12, 25, 0, 10, 0, 0, zone);

        assertThat(ScheduledReportRunner.retryDue(r, now)).isTrue();
        assertThat(ScheduledReportRunner.retryDue(r, "2026-12-25", now)).isFalse();
        assertThat(ScheduledReportRunner.retryDue(r, "2026-12-24", now)).isTrue();
        assertThat(ScheduledReportRunner.reportToken("DAILY",
                ZonedDateTime.of(2026, 12, 24, 23, 55, 0, 0, zone), zone))
                .isEqualTo("2026-12-24");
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
        when(snapshot.emailSettingsOrNull()).thenReturn(new SmtpSettings(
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

    @Test
    void retryIsOnlyDueForTheSamePeriodAndWithinTheAttemptLimit() {
        ZoneId zone = ZoneId.of("Asia/Shanghai");
        ZonedDateTime now = ZonedDateTime.of(2026, 12, 21, 9, 10, 0, 0, zone);
        ScheduledReport r = report();
        r.setNextRetryAt(Instant.parse("2026-12-21T01:05:00Z"));
        r.setRetryToken("2026-W52");
        r.setRetryCount(1);

        assertThat(ScheduledReportRunner.retryDue(r, "2026-W52", now)).isTrue();
        assertThat(ScheduledReportRunner.retryDue(r, "2026-W51", now)).isFalse();
        assertThat(ScheduledReportRunner.retryDue(r, "2026-W52",
                now.minusMinutes(10))).isFalse();
        r.setRetryCount(ScheduledReportService.MAX_RETRIES + 1);
        assertThat(ScheduledReportRunner.retryDue(r, "2026-W52", now)).isFalse();
    }


    @Test
    void previewRendersTheTemplateWithoutSending() {
        ScheduledReport r = report();
        r.setMessageTemplate("PREVIEW {period} {range} {summary}");

        String preview = runner.previewReport(r);

        assertThat(preview).startsWith("PREVIEW ")
                .contains("ai.report.period.weekly").contains("ai.report.sync.summary");
        verify(notifier, never()).deliverQuiet(anyString(), any(), any(), anyString());
        verify(emailNotifier, never()).deliverQuiet(any(), anyString(), anyString());
    }

    @Test
    void sectionSwitchesCanOmitSyncEtlAndAlertSections() {
        ScheduledReport r = report();
        r.setIncludeSync(false);
        r.setIncludeEtl(false);
        r.setIncludeAlerts(false);
        Instant until = Instant.parse("2026-12-21T02:00:00Z");

        String facts = runner.reportFacts(r, Locale.SIMPLIFIED_CHINESE, "WEEKLY",
                until.minusSeconds(7 * 86400), until);

        assertThat(facts).contains("ai.report.scope.all", "ai.digest.projects")
                .doesNotContain("ai.report.sync.summary")
                .doesNotContain("ai.report.etlTasks.summary")
                .doesNotContain("ai.digest.alerts");
    }

    @Test
    void enhancedFactsIncludeComparisonFailedTasksAndRecoveredAlerts() {
        Instant until = Instant.parse("2026-12-21T02:00:00Z");
        Instant since = until.minusSeconds(7 * 86400);
        Instant prevSince = since.minusSeconds(7 * 86400);
        when(etlRuns.summaryBetween(nullable(Long.class), eq(since), eq(until)))
                .thenReturn(new EtlRunSummary(4L, 3L, 100L));
        when(etlRuns.summaryBetween(nullable(Long.class), eq(prevSince), eq(since)))
                .thenReturn(new EtlRunSummary(5L, 2L, 80L));
        when(etlRuns.topFailedTasksBetween(nullable(Long.class), eq(since), eq(until), any()))
                .thenReturn(List.<Object[]>of(new Object[]{9L, 2L}));
        when(etlTasks.findNameOptionsByIdIn(List.of(9L)))
                .thenReturn(List.of(new EtlTaskRepository.NameOption() {
                    @Override public Long getId() { return 9L; }
                    @Override public String getName() { return "orders"; }
                }));
        when(alertRecoveryService.countBetween(since, until, null)).thenReturn(3L);

        String facts = runner.reportFacts(report(), Locale.SIMPLIFIED_CHINESE, "WEEKLY",
                since, until, prevSince, since);

        assertThat(facts).contains("ai.report.sync.compare", "ai.report.etlTasks.compare",
                "ai.report.etlFailedTasks", "ai.report.alerts.recovered");
    }


    @Test
    void defaultPreviewUsesDeterministicConclusionAndCategorizedFacts() {
        String preview = runner.previewReport(report());

        assertThat(preview).contains("ai.report.conclusion.ok")
                .contains("ai.report.section.projects", "ai.report.section.sync",
                        "ai.report.section.etl", "ai.report.section.alerts",
                        "ai.report.sync.summary");
    }

    @Test
    void conclusionCountsEtlBatchAndWorkflowFailures() {
        when(batchRuns.summaryBetween(nullable(Long.class), any(), any()))
                .thenReturn(new EtlBatchSummary(2L, 1L, 10L));

        String preview = runner.previewReport(report());

        assertThat(preview).contains("ai.report.conclusion.issues")
                .doesNotContain("ai.report.conclusion.ok");
    }

    @Test
    void conclusionCountsEtlWorkflowFailures() {
        when(workflowRuns.countByStatusBetween(nullable(Long.class), any(), any()))
                .thenReturn(List.<Object[]>of(new Object[]{EtlWorkflowRunStatus.FAILED, 1L}));

        String preview = runner.previewReport(report());

        assertThat(preview).contains("ai.report.conclusion.issues")
                .doesNotContain("ai.report.conclusion.ok");
    }

    @Test
    void aDueScheduleQueuesBehindAnInFlightManualSend() throws Exception {
        ScheduledReport r = report();
        when(reports.findById(7L)).thenReturn(Optional.of(r));
        CountDownLatch firstEntered = new CountDownLatch(1);
        CountDownLatch release = new CountDownLatch(1);
        CountDownLatch secondEntered = new CountDownLatch(1);
        AtomicInteger calls = new AtomicInteger();
        when(notifier.deliverQuiet(anyString(), any(), any(), anyString())).thenAnswer(inv -> {
            if (calls.incrementAndGet() == 1) {
                firstEntered.countDown();
                release.await(5, TimeUnit.SECONDS);
            } else {
                secondEntered.countDown();
            }
            return new AlertNotifier.Delivery(Instant.now(), true, null);
        });

        assertThat(runner.queueReport(r)).isTrue();
        assertThat(firstEntered.await(5, TimeUnit.SECONDS)).isTrue();
        ZoneId zone = ZoneId.of("UTC");
        ZonedDateTime now = ZonedDateTime.now(zone);
        runner.enqueueScheduled(r, "SCHEDULE", "WEEKLY", "2026-W52", now, zone);
        release.countDown();

        assertThat(secondEntered.await(5, TimeUnit.SECONDS)).isTrue();
    }


    @Test
    void aScheduledPartialRetryBypassesTheMarkerAndSendsOnlyTheFailedChannel() throws Exception {
        ScheduledReport r = report();
        r.setEmailEnabled(true);
        r.setRetryToken("2026-W52");
        r.setRetryCount(1);
        r.setRetryChannels("EMAIL");
        when(reports.findById(7L)).thenReturn(Optional.of(r));
        SmtpSettings email = new SmtpSettings("smtp.example.com", 587, SmtpSecurity.STARTTLS,
                null, null, "jync@example.com", List.of("ops@example.com"));
        when(snapshot.emailSettingsOrNull()).thenReturn(email);
        CountDownLatch sent = new CountDownLatch(1);
        when(emailNotifier.deliverQuiet(any(), anyString(), anyString())).thenAnswer(inv -> {
            sent.countDown();
            return new AlertEmailNotifier.Delivery(Instant.now(), true, null);
        });
        ZoneId zone = ZoneId.of("UTC");
        ZonedDateTime anchor = ZonedDateTime.of(2026, 12, 21, 9, 30, 0, 0, zone);

        runner.enqueueScheduled(r, "RETRY", "WEEKLY", "2026-W52", anchor, zone);

        assertThat(sent.await(5, TimeUnit.SECONDS)).isTrue();
        verify(notifier, never()).deliverQuiet(anyString(), any(), any(), anyString());
        verify(emailNotifier).deliverQuiet(eq(email), anyString(), anyString());
        verify(settings).putValue("ai.digest.report.last-sent.7", "2026-W52");
        verify(reports).recordOutcome(eq(7L), eq("RETRY"), eq("WEEKLY"), eq("2026-W52"),
                any(), eq(true), eq("ai.report.sent"), any(), eq(false),
                org.mockito.ArgumentMatchers.isNull());
    }

    @Test
    void aPeriodClaimLostToAnotherNodeKeepsThisNodeQuiet() throws Exception {
        ScheduledReportClaimStore claims =
                org.mockito.Mockito.mock(ScheduledReportClaimStore.class);
        when(claims.claim(eq(7L), eq("2026-W52"), anyString())).thenReturn(false);
        org.springframework.test.util.ReflectionTestUtils.setField(
                runner, "claimStore", claims);
        when(reports.findById(7L)).thenReturn(Optional.of(report()));

        ZoneId zone = ZoneId.of("UTC");
        ZonedDateTime anchor = ZonedDateTime.of(2026, 12, 21, 9, 30, 0, 0, zone);
        runner.enqueueScheduled(report(), "SCHEDULE", "WEEKLY", "2026-W52", anchor, zone);

        verify(claims, org.mockito.Mockito.timeout(5000)).claim(eq(7L), eq("2026-W52"),
                anyString());
        verifyNoInteractions(notifier, emailNotifier);
        verify(claims, never()).markSent(any(), anyString(), anyString());
    }

    @Test
    void aCompletedScheduledRunLeavesThePeriodClaimMarkedSent() throws Exception {
        ScheduledReportClaimStore claims =
                org.mockito.Mockito.mock(ScheduledReportClaimStore.class);
        when(claims.claim(eq(7L), eq("2026-W52"), anyString())).thenReturn(true);
        org.springframework.test.util.ReflectionTestUtils.setField(
                runner, "claimStore", claims);
        ScheduledReport r = report();
        when(reports.findById(7L)).thenReturn(Optional.of(r));
        CountDownLatch sent = new CountDownLatch(1);
        when(notifier.deliverQuiet(anyString(), any(), any(), anyString())).thenAnswer(inv -> {
            sent.countDown();
            return new AlertNotifier.Delivery(Instant.now(), true, null);
        });
        ZoneId zone = ZoneId.of("UTC");
        ZonedDateTime anchor = ZonedDateTime.of(2026, 12, 21, 9, 30, 0, 0, zone);

        runner.enqueueScheduled(r, "SCHEDULE", "WEEKLY", "2026-W52", anchor, zone);

        assertThat(sent.await(5, TimeUnit.SECONDS)).isTrue();
        verify(claims, org.mockito.Mockito.timeout(5000))
                .markSent(eq(7L), eq("2026-W52"), anyString());
        verify(claims, never()).release(eq(7L), eq("2026-W52"), anyString());
    }

    @Test
    void disabledAlertsAndDeselectedCategoriesAreNotCountedAsOpenAlerts() {
        when(messages.getMessage(eq("ai.digest.alerts"), any(), any(Locale.class)))
                .thenAnswer(invocation -> "ALERTS="
                        + ((Object[]) invocation.getArgument(1))[0]);
        config.setEnabled(false);
        AlertState stale = new AlertState();
        stale.setCategory(com.qqmu.jync.model.AlertCategory.DATA_DRIFT);
        stale.setProjectId(1L);
        stale.setObjectKey("T");
        when(alertStates.findByActiveTrueOrderByFirstSeenAtDesc()).thenReturn(List.of(stale));

        String disabled = runner.reportFacts(report(), Locale.SIMPLIFIED_CHINESE, "WEEKLY",
                Instant.parse("2026-12-21T00:00:00Z"), Instant.parse("2026-12-21T02:00:00Z"));
        assertThat(disabled).contains("ALERTS=0");

        config.setEnabled(true);
        config.setCategories("SYNC_FAILURE");
        String filtered = runner.reportFacts(report(), Locale.SIMPLIFIED_CHINESE, "WEEKLY",
                Instant.parse("2026-12-21T00:00:00Z"), Instant.parse("2026-12-21T02:00:00Z"));
        assertThat(filtered).contains("ALERTS=0");

        config.setCategories("DATA_DRIFT");
        String counted = runner.reportFacts(report(), Locale.SIMPLIFIED_CHINESE, "WEEKLY",
                Instant.parse("2026-12-21T00:00:00Z"), Instant.parse("2026-12-21T02:00:00Z"));
        assertThat(counted).contains("ALERTS=1");
    }

    @Test
    void aCrossPeriodRetryDoesNotOverwriteTheCurrentPeriodMarker() throws Exception {
        ScheduledReport r = report();
        r.setRetryToken("2026-W51");
        when(reports.findById(7L)).thenReturn(Optional.of(r));
        CountDownLatch sent = new CountDownLatch(1);
        when(notifier.deliverQuiet(anyString(), any(), any(), anyString())).thenAnswer(inv -> {
            sent.countDown();
            return new AlertNotifier.Delivery(Instant.now(), true, null);
        });
        ZoneId zone = ZoneId.of("UTC");
        ZonedDateTime anchor = ZonedDateTime.of(2026, 12, 14, 9, 30, 0, 0, zone);

        runner.enqueueScheduled(r, "RETRY", "WEEKLY", "2026-W51", anchor, zone, false);

        assertThat(sent.await(5, TimeUnit.SECONDS)).isTrue();
        verify(settings, never()).putValue(anyString(), anyString());
    }

    @Test
    void theDispatcherStillRunsAPartialRetryWhenThePeriodMarkerMatches()
            throws Exception {
        ScheduledReport r = report();
        r.setId(7L);
        r.setPeriod("DAILY");
        r.setSendTime("00:00");
        r.setEmailEnabled(true);
        r.setRetryChannels("EMAIL");
        r.setRetryCount(1);
        ZoneId zone = ZoneId.of("UTC");
        String token = ScheduledReportRunner.reportToken("DAILY", ZonedDateTime.now(zone), zone);
        r.setRetryToken(token);
        r.setNextRetryAt(Instant.now().minusSeconds(1));
        when(reports.findEnabled()).thenReturn(List.of(r));
        when(reports.findById(7L)).thenReturn(Optional.of(r));
        when(settings.findAllValues(any()))
                .thenReturn(Map.of(ScheduledReportRunner.markerKey(7L), token));
        SmtpSettings email = new SmtpSettings("smtp.example.com", 587, SmtpSecurity.STARTTLS,
                null, null, "jync@example.com", List.of("ops@example.com"));
        when(snapshot.emailSettingsOrNull()).thenReturn(email);
        CountDownLatch sent = new CountDownLatch(1);
        when(emailNotifier.deliverQuiet(any(), anyString(), anyString())).thenAnswer(inv -> {
            sent.countDown();
            return new AlertEmailNotifier.Delivery(Instant.now(), true, null);
        });

        runner.checkScheduledReports();

        assertThat(sent.await(5, TimeUnit.SECONDS)).isTrue();
        verify(notifier, never()).deliverQuiet(anyString(), any(), any(), anyString());
        verify(emailNotifier).deliverQuiet(eq(email), anyString(), anyString());
    }

    @Test
    void configuredButUnavailableChannelIsPartialAndRetried() {
        ScheduledReport r = report();
        r.setEmailEnabled(true);
        when(snapshot.webhookUrlOrNull()).thenReturn(null);
        SmtpSettings email = new SmtpSettings("smtp.example.com", 587, SmtpSecurity.STARTTLS,
                null, null, "jync@example.com", List.of("ops@example.com"));
        when(snapshot.emailSettingsOrNull()).thenReturn(email);

        ScheduledReportRunner.Result result = runner.sendReport(r, false);

        assertThat(result.sent()).isTrue();
        assertThat(result.messageKey()).isEqualTo("ai.report.partial");
        assertThat(result.detail()).contains("Webhook");
        assertThat(result.retryPending()).isTrue();
        assertThat(result.retryChannels()).isEqualTo("WEBHOOK");
        verify(notifier, never()).deliverQuiet(anyString(), any(), any(), anyString());
        verify(emailNotifier).deliverQuiet(eq(email), anyString(), anyString());
    }

    @Test
    void markerWriteFailureAfterDeliveryDoesNotTurnTheSendIntoARetry() {
        ScheduledReport r = report();
        when(settings.putValue(anyString(), anyString()))
                .thenThrow(new RuntimeException("metadata busy"));

        ScheduledReportRunner.Result result = runner.sendReport(r, false);

        assertThat(result.sent()).isTrue();
        assertThat(result.messageKey()).isEqualTo("ai.report.sent");
        verify(reports).recordOutcome(eq(7L), eq("MANUAL"), eq("WEEKLY"), anyString(),
                any(), eq(true), eq("ai.report.sent"), any(), eq(false),
                org.mockito.ArgumentMatchers.isNull());
    }

    @Test
    void aFailedAttemptWaitsForItsPlannedRetryInsteadOfResendingInsideTheGraceWindow()
            throws Exception {
        ZoneId zone = ZoneId.of("UTC");
        ZonedDateTime now = ZonedDateTime.now(zone);
        String token = ScheduledReportRunner.reportToken("DAILY", now, zone);
        ScheduledReport r = report();
        r.setId(7L);
        r.setPeriod("DAILY");
        r.setZone("UTC");
        r.setSendTime(now.format(java.time.format.DateTimeFormatter.ofPattern("HH:mm")));
        r.setRetryToken(token);
        r.setRetryCount(1);
        r.setNextRetryAt(Instant.now().plusSeconds(300));
        when(reports.findEnabled()).thenReturn(List.of(r));

        runner.checkScheduledReports();

        verifyNoInteractions(notifier, emailNotifier);
        verify(reports, never()).findById(any());
    }

    @Test
    void aDeliveredClaimSuppressesAResendWhenTheMarkerIsMissingInsideTheGraceWindow()
            throws Exception {
        ZoneId zone = ZoneId.of("UTC");
        ZonedDateTime now = ZonedDateTime.now(zone);
        String token = ScheduledReportRunner.reportToken("DAILY", now, zone);
        ScheduledReport r = report();
        r.setId(7L);
        r.setPeriod("DAILY");
        r.setZone("UTC");
        r.setSendTime(now.format(java.time.format.DateTimeFormatter.ofPattern("HH:mm")));
        when(reports.findEnabled()).thenReturn(List.of(r));
        ScheduledReportClaimStore claims =
                org.mockito.Mockito.mock(ScheduledReportClaimStore.class);
        when(claims.isSent(7L, token)).thenReturn(true);
        org.springframework.test.util.ReflectionTestUtils.setField(runner, "claimStore", claims);

        runner.checkScheduledReports();

        verify(claims).isSent(7L, token);
        verifyNoInteractions(notifier, emailNotifier);
    }
}
