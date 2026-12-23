package com.qqmu.jync.repository;

import static org.assertj.core.api.Assertions.assertThat;

import java.time.Instant;

import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.data.jpa.test.autoconfigure.DataJpaTest;
import org.springframework.data.domain.Page;
import org.springframework.data.domain.PageRequest;
import org.springframework.data.domain.Pageable;

import com.qqmu.jync.model.ChangeLog;
import com.qqmu.jync.model.ChangeType;
import com.qqmu.jync.model.ObjectType;

/**
 * The failure-only view against a real H2 schema: the derived queries must filter on
 * {@code success = false} and keep the newest-first order the page renders.
 */
@DataJpaTest
class ChangeLogFailureFilterDataTest {

    @Autowired
    private ChangeLogRepository repository;

    private ChangeLog entry(long projectId, String name, boolean success, Instant occurredAt) {
        ChangeLog log = new ChangeLog();
        log.setProjectId(projectId);
        log.setObjectType(ObjectType.TABLE);
        log.setObjectName(name);
        log.setChangeType(success ? ChangeType.CREATE : ChangeType.ERROR);
        log.setSuccess(success);
        // Explicit times: relying on Instant.now() ties rows within one microsecond, after
        // which the descending order between them is database-defined.
        log.setOccurredAt(occurredAt);
        repository.save(log);
        return log;
    }

    @Test
    void theFailureQueriesReturnOnlyUnsuccessfulRowsNewestFirst() {
        Instant base = Instant.parse("2026-01-01T00:00:00Z");
        // Two projects interleaved in time, one error and one success each.
        entry(1L, "a-good", true, base.plusSeconds(1));
        entry(1L, "a-bad", false, base.plusSeconds(2));
        entry(2L, "b-bad", false, base.plusSeconds(3));
        entry(2L, "b-good", true, base.plusSeconds(4));

        Pageable pageable = PageRequest.of(0, 20);

        Page<ChangeLog> allFailures =
                repository.findBySuccessFalseOrderByOccurredAtDesc(pageable);
        assertThat(allFailures.getContent())
                .extracting(ChangeLog::getObjectName)
                .containsExactly("b-bad", "a-bad");

        Page<ChangeLog> projectFailures =
                repository.findByProjectIdAndSuccessFalseOrderByOccurredAtDesc(1L, pageable);
        assertThat(projectFailures.getContent())
                .extracting(ChangeLog::getObjectName)
                .containsExactly("a-bad");

        assertThat(repository.countBySuccessFalse()).isEqualTo(2);
        assertThat(repository.countByProjectIdAndSuccessFalse(1L)).isEqualTo(1);
    }

    @Test
    void aCleanHistoryIsAnEmptyFilteredPageNotAnError() {
        entry(1L, "good", true, Instant.parse("2026-01-01T00:00:00Z"));

        Page<ChangeLog> failures =
                repository.findBySuccessFalseOrderByOccurredAtDesc(PageRequest.of(0, 20));

        assertThat(failures.getContent()).isEmpty();
        assertThat(repository.countBySuccessFalse()).isZero();
    }

    @Test
    void scopedReportQueriesCountOnlyTableAndDataRows() {
        Instant from = Instant.parse("2026-02-01T00:00:00Z");
        Instant to = Instant.parse("2026-02-02T00:00:00Z");
        ChangeLog orders = entry(1L, "orders", true, from.plusSeconds(10));
        orders.setAffectedRows(5);
        repository.save(orders);
        ChangeLog ordersData = entry(1L, "orders", true, from.plusSeconds(20));
        ordersData.setObjectType(ObjectType.DATA);
        ordersData.setAffectedRows(3);
        repository.save(ordersData);
        ChangeLog customers = entry(1L, "customers", false, from.plusSeconds(30));
        customers.setAffectedRows(0);
        repository.save(customers);
        ChangeLog projectLog = entry(1L, "project-notes", true, from.plusSeconds(40));
        projectLog.setObjectType(ObjectType.PROJECT);
        projectLog.setAffectedRows(100);
        repository.save(projectLog);
        entry(2L, "other-project", true, from.plusSeconds(50));

        assertThat(repository.countBySuccessBetweenScoped(from, to, 1L))
                .hasSize(2);
        assertThat(repository.countDistinctObjectsBetweenScoped(from, to, 1L)).isEqualTo(2);
        assertThat(repository.sumAffectedRowsBetweenScoped(from, to, 1L)).isEqualTo(8);
        assertThat(repository.topFailuresBetweenScoped(from, to, 1L, PageRequest.of(0, 10)))
                .extracting(ChangeLog::getObjectName)
                .containsExactly("customers");
        // The ALL scope passes no project id; the optional predicate must still work.
        assertThat(repository.countDistinctObjectsBetweenScoped(from, to, null)).isEqualTo(3);
        assertThat(repository.sumAffectedRowsBetweenScoped(from, to, null)).isEqualTo(8);
        assertThat(repository.topFailuresBetweenScoped(from, to, null,
                PageRequest.of(0, 10))).hasSize(1);
    }

}
