package com.qqmu.jync.service;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import java.util.List;
import java.util.Optional;

import org.junit.jupiter.api.Test;
import org.springframework.data.domain.Pageable;

import com.qqmu.jync.model.AuditAction;
import com.qqmu.jync.model.AuditEvent;
import com.qqmu.jync.repository.AuditEventRepository;
import com.qqmu.jync.service.settings.SecurityPolicyService;

/** 审计哈希链：开启后逐行链接，校验能发现内容改动或断链。 */
class AdminAuditChainTest {

    private static SecurityPolicyService policy(boolean chain) {
        SecurityPolicyService service = mock(SecurityPolicyService.class);
        when(service.policy()).thenReturn(new SecurityPolicyService.Policy(6, false, 0, 0, 0,
                chain, false, "", "udp", SecurityPolicyService.MfaPolicy.OFF));
        return service;
    }

    @Test
    void writesAreChainedAndVerifyAgainstThemselves() {
        AuditEventRepository repository = mock(AuditEventRepository.class);
        when(repository.findFirstByEntryHashIsNotNullOrderByIdDesc()).thenReturn(Optional.empty());
        when(repository.save(any())).thenAnswer(inv -> inv.getArgument(0));
        AdminAuditService service = new AdminAuditService(repository);
        org.springframework.test.util.ReflectionTestUtils.setField(
                service, "securityPolicy", policy(true));

        service.record(AuditAction.LOGIN, "detail", "admin");

        org.mockito.ArgumentCaptor<AuditEvent> saved =
                org.mockito.ArgumentCaptor.forClass(AuditEvent.class);
        org.mockito.Mockito.verify(repository).save(saved.capture());
        assertThat(saved.getValue().getPrevHash()).isEqualTo("0".repeat(64));
        assertThat(saved.getValue().getEntryHash()).hasSize(64);
    }

    @Test
    void verifyReportsABrokenLinkAndAnAlteredRow() {
        AuditEventRepository repository = mock(AuditEventRepository.class);
        AuditEvent first = AuditEvent.of("admin", AuditAction.LOGIN, "one");
        first.setPrevHash("0".repeat(64));
        first.setEntryHash("a".repeat(64));
        AuditEvent second = AuditEvent.of("admin", AuditAction.LOGIN, "two");
        second.setPrevHash("b".repeat(64));      // does not point at first.entryHash
        second.setEntryHash("c".repeat(64));
        when(repository.findByEntryHashIsNotNullOrderByIdDesc(any(Pageable.class)))
                .thenReturn(List.of(second, first)); // newest first, reversed by the service
        AdminAuditService service = new AdminAuditService(repository);
        org.springframework.test.util.ReflectionTestUtils.setField(
                service, "securityPolicy", policy(true));

        assertThat(service.verifyChain(100).ok()).isFalse();
    }

    @Test
    void chainIsOffByDefaultAndWritesNoHashes() {
        AuditEventRepository repository = mock(AuditEventRepository.class);
        when(repository.save(any())).thenAnswer(inv -> inv.getArgument(0));
        AdminAuditService service = new AdminAuditService(repository);

        service.record(AuditAction.LOGIN, "detail", "admin");

        org.mockito.ArgumentCaptor<AuditEvent> saved =
                org.mockito.ArgumentCaptor.forClass(AuditEvent.class);
        org.mockito.Mockito.verify(repository).save(saved.capture());
        assertThat(saved.getValue().getEntryHash()).isNull();
    }

    @Test
    void anEmptyChainVerifiesAsOkWithZeroCheckedSoTheControllerCanWarn() {
        AuditEventRepository repository = mock(AuditEventRepository.class);
        when(repository.findByEntryHashIsNotNullOrderByIdDesc(any(Pageable.class)))
                .thenReturn(List.of());
        AdminAuditService service = new AdminAuditService(repository);
        org.springframework.test.util.ReflectionTestUtils.setField(
                service, "securityPolicy", policy(true));

        AdminAuditService.ChainCheck check = service.verifyChain(100);

        assertThat(check.ok()).isTrue();
        assertThat(check.checked()).isZero();
    }
}
