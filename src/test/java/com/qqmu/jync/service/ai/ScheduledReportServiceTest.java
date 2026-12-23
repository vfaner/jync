package com.qqmu.jync.service.ai;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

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

@ExtendWith(MockitoExtension.class)
class ScheduledReportServiceTest {

    @Mock ScheduledReportRepository repository;
    private ScheduledReportService service;

    @BeforeEach
    void setUp() {
        service = new ScheduledReportService(repository);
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
}
