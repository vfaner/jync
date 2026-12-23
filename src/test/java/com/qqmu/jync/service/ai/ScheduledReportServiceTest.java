package com.qqmu.jync.service.ai;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import java.time.Instant;
import java.util.Optional;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.ArgumentCaptor;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;

import com.qqmu.jync.dto.ScheduledReportForm;
import com.qqmu.jync.model.ScheduledReport;
import com.qqmu.jync.repository.ScheduledReportRepository;
import com.qqmu.jync.repository.ScheduledReportRunRepository;
import com.qqmu.jync.service.settings.SystemSettingService;

@ExtendWith(MockitoExtension.class)
class ScheduledReportServiceTest {

    @Mock ScheduledReportRepository repository;
    @Mock ScheduledReportRunRepository runRepository;
    @Mock SystemSettingService settings;
    private ScheduledReportService service;

    @BeforeEach
    void setUp() {
        service = new ScheduledReportService(repository, runRepository, settings);
        org.mockito.Mockito.lenient().when(settings.findValue(any())).thenReturn(Optional.empty());
        org.mockito.Mockito.lenient().when(repository.save(any(ScheduledReport.class)))
                .thenAnswer(invocation -> invocation.getArgument(0));
    }

    private static ScheduledReportForm form() {
        ScheduledReportForm f = new ScheduledReportForm();
        f.setName("prod daily");
        f.setDescription("desc");
        f.setPeriod("weekly");
        f.setSendTime("08:30");
        f.setWeekday(2);
        f.setMonthDay(15);
        f.setZone("Asia/Tokyo");
        f.setScopeType("PROJECT");
        f.setScopeId(9L);
        f.setWebhookEnabled(true);
        f.setEmailEnabled(true);
        f.setAiEnabled(true);
        f.setMessageTemplate("  tpl  ");
        return f;
    }

    @Test
    void aValidReportIsNormalisedAndSaved() {
        ScheduledReport saved = service.save(form());

        assertThat(saved.getPeriod()).isEqualTo("WEEKLY");
        assertThat(saved.getSendTime()).isEqualTo("08:30");
        assertThat(saved.getScopeType()).isEqualTo("PROJECT");
        assertThat(saved.getScopeId()).isEqualTo(9L);
        assertThat(saved.getMessageTemplate()).isEqualTo("tpl");
        assertThat(saved.getZone()).isEqualTo("Asia/Tokyo");
    }

    @Test
    void invalidScopeChannelTimeAndZoneAreRejected() {
        ScheduledReportForm missingScope = form();
        missingScope.setScopeId(null);
        assertThatThrownBy(() -> service.save(missingScope))
                .hasMessage("error.report.scopeId");

        ScheduledReportForm noChannel = form();
        noChannel.setWebhookEnabled(false);
        noChannel.setEmailEnabled(false);
        assertThatThrownBy(() -> service.save(noChannel))
                .hasMessage("error.report.channel");

        ScheduledReportForm badTime = form();
        badTime.setSendTime("24:00");
        assertThatThrownBy(() -> service.save(badTime))
                .hasMessage("error.alert.report.time");

        ScheduledReportForm badZone = form();
        badZone.setZone("Not/AZone");
        assertThatThrownBy(() -> service.save(badZone))
                .hasMessage("error.alert.report.zone");
    }

    @Test
    void updatingUsesTheExistingRowAndAllScopeClearsTheTarget() {
        ScheduledReport existing = new ScheduledReport();
        existing.setId(5L);
        when(repository.findById(5L)).thenReturn(Optional.of(existing));
        ScheduledReportForm f = form();
        f.setId(5L);
        f.setScopeType("ALL");
        f.setScopeId(99L);

        service.save(f);

        ArgumentCaptor<ScheduledReport> captor = ArgumentCaptor.forClass(ScheduledReport.class);
        verify(repository).save(captor.capture());
        assertThat(captor.getValue()).isSameAs(existing);
        assertThat(existing.getScopeType()).isEqualTo("ALL");
        assertThat(existing.getScopeId()).isNull();
    }

    @Test
    void failedScheduledSendSchedulesBoundedRetriesAndRecordsHistory() {
        ScheduledReport report = new ScheduledReport();
        report.setId(5L);
        report.setName("prod daily");
        when(repository.findById(5L)).thenReturn(Optional.of(report));
        Instant start = Instant.now();

        service.recordOutcome(5L, "SCHEDULE", "DAILY", "2026-12-23", start,
                false, "ai.report.dispatchFailed");

        assertThat(report.retryCountOrDefault()).isEqualTo(1);
        assertThat(report.getNextRetryAt()).isNotNull();
        assertThat(report.getRetryToken()).isEqualTo("2026-12-23");
        ArgumentCaptor<com.qqmu.jync.model.ScheduledReportRun> run =
                ArgumentCaptor.forClass(com.qqmu.jync.model.ScheduledReportRun.class);
        verify(runRepository).save(run.capture());
        assertThat(run.getValue().getTriggerType()).isEqualTo("SCHEDULE");
        assertThat(run.getValue().getSuccess()).isFalse();
        assertThat(run.getValue().getResultKey()).isEqualTo("ai.report.dispatchFailed");

        // Last allowed retry leaves no further automatic attempt.
        report.setRetryCount(ScheduledReportService.MAX_RETRIES);
        service.recordOutcome(5L, "RETRY", "DAILY", "2026-12-23", start,
                false, "ai.report.dispatchFailed");
        assertThat(report.getNextRetryAt()).isNull();

        // A successful send clears pending retry state.
        service.recordOutcome(5L, "RETRY", "DAILY", "2026-12-23", start,
                true, "ai.report.sent");
        assertThat(report.retryCountOrDefault()).isZero();
        assertThat(report.getNextRetryAt()).isNull();
        assertThat(report.getRetryToken()).isNull();

        // A new period gets a fresh retry budget even after an exhausted period.
        report.setRetryCount(ScheduledReportService.MAX_RETRIES);
        report.setRetryToken("2026-12-22");
        service.recordOutcome(5L, "SCHEDULE", "DAILY", "2026-12-23", start,
                false, "ai.report.dispatchFailed");
        assertThat(report.retryCountOrDefault()).isEqualTo(1);
        assertThat(report.getRetryToken()).isEqualTo("2026-12-23");
        assertThat(report.getNextRetryAt()).isNotNull();
    }


    @Test
    void deletingAReportAlsoRemovesItsPeriodMarker() {
        when(repository.existsById(5L)).thenReturn(true);

        service.delete(5L);

        verify(runRepository).deleteByReportId(5L);
        verify(repository).deleteById(5L);
        verify(settings).removeValue("ai.digest.report.last-sent.5");
    }

    @Test
    void historyRetentionPrunesByAgeAndKeepsAtMost100PerReport() {
        when(runRepository.deleteFinishedBefore(any())).thenReturn(3);
        assertThat(service.pruneHistory(Instant.now())).isEqualTo(3);

        ScheduledReport report = new ScheduledReport();
        report.setId(5L);
        report.setName("r");
        when(repository.findById(5L)).thenReturn(Optional.of(report));
        java.util.List<com.qqmu.jync.model.ScheduledReportRun> recent =
                new java.util.ArrayList<>();
        for (long i = 100; i >= 1; i--) {
            com.qqmu.jync.model.ScheduledReportRun run =
                    new com.qqmu.jync.model.ScheduledReportRun();
            run.setId(i);
            recent.add(run);
        }
        when(runRepository.findByReportIdOrderByIdDesc(eq(5L), any())).thenReturn(recent);

        service.recordOutcome(5L, "MANUAL", "DAILY", "2026-12-23", Instant.now(),
                true, "ai.report.sent");

        verify(runRepository).deleteOlderThan(5L, 1L);
    }

}
