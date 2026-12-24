package com.qqmu.jync.service.ai;

import static org.assertj.core.api.Assertions.assertThat;

import java.time.Instant;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.data.jpa.test.autoconfigure.DataJpaTest;
import org.springframework.jdbc.core.JdbcTemplate;

import com.qqmu.jync.model.ScheduledReportClaim;
import com.qqmu.jync.repository.ScheduledReportClaimRepository;

/**
 * Cross-node period claims for scheduled reports: only one owner may hold an unexpired claim,
 * a crashed owner's claim can be taken over after expiry, and a delivered claim survives a
 * failed-marker cleanup so the token is never sent twice.
 */
@DataJpaTest
class ScheduledReportClaimStoreTest {

    @Autowired
    private ScheduledReportClaimRepository repository;

    @Autowired
    private JdbcTemplate jdbc;

    private ScheduledReportClaimStore store;

    @BeforeEach
    void setUp() {
        store = new ScheduledReportClaimStore(repository);
    }

    @Test
    void onlyOneNodeOwnsAnUnexpiredClaimAndReleaseAllowsTheRetry() {
        assertThat(store.claim(1L, "2026-12-24", "node-a")).isTrue();
        assertThat(store.claim(1L, "2026-12-24", "node-b")).isFalse();

        store.release(1L, "2026-12-24", "node-b");
        assertThat(store.claim(1L, "2026-12-24", "node-b")).isFalse();

        store.release(1L, "2026-12-24", "node-a");
        assertThat(store.claim(1L, "2026-12-24", "node-b")).isTrue();
    }

    @Test
    void anExpiredClaimCanBeTakenOverByAnotherNode() {
        ScheduledReportClaim expired = new ScheduledReportClaim();
        expired.setClaimKey(ScheduledReportClaimStore.key(2L, "2026-12-24"));
        expired.setReportId(2L);
        expired.setToken("2026-12-24");
        expired.setOwnerId("dead-node");
        expired.setExpiresAt(Instant.now().minusSeconds(60));
        repository.saveAndFlush(expired);

        assertThat(store.claim(2L, "2026-12-24", "live-node")).isTrue();

        String owner = jdbc.queryForObject(
                "select owner_id from scheduled_report_claim where claim_key = ?",
                String.class,
                ScheduledReportClaimStore.key(2L, "2026-12-24"));
        assertThat(owner).isEqualTo("live-node");
        assertThat(store.claim(2L, "2026-12-24", "other-node")).isFalse();
    }

    @Test
    void aDeliveredClaimIsDurableAndCannotBeReclaimedOrReleased() {
        assertThat(store.claim(3L, "2026-12-24", "node-a")).isTrue();
        store.markSent(3L, "2026-12-24", "node-a");

        assertThat(store.isSent(3L, "2026-12-24")).isTrue();
        // Even a stray release from the owner must not erase the delivered marker.
        store.release(3L, "2026-12-24", "node-a");
        assertThat(store.isSent(3L, "2026-12-24")).isTrue();
        assertThat(store.claim(3L, "2026-12-24", "node-b")).isFalse();
    }

    @Test
    void periodicPruningDropsOldClaimsOnly() {
        ScheduledReportClaim old = new ScheduledReportClaim();
        old.setClaimKey(ScheduledReportClaimStore.key(4L, "old"));
        old.setReportId(4L);
        old.setToken("old");
        old.setOwnerId("node-a");
        old.setExpiresAt(Instant.now().minusSeconds(3600));
        old.setSentAt(Instant.now().minusSeconds(3600));
        repository.saveAndFlush(old);
        assertThat(store.claim(4L, "new", "node-a")).isTrue();

        int removed = store.pruneBefore(Instant.now().minusSeconds(60));

        assertThat(removed).isEqualTo(1);
        assertThat(store.isSent(4L, "old")).isFalse();
        assertThat(store.claim(4L, "new", "node-b")).isFalse();
    }
}
