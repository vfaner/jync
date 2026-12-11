package com.qqmu.jync.service;

import org.springframework.data.domain.Page;
import org.springframework.data.domain.PageRequest;
import org.springframework.data.domain.Sort;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

import com.qqmu.jync.model.AuditAction;
import com.qqmu.jync.model.AuditEvent;
import com.qqmu.jync.repository.AuditEventRepository;
import com.qqmu.jync.util.CurrentActor;

/**
 * Writes to — and reads from — the admin audit trail.
 *
 * <p>Append-only by default: there is no update, and the only delete is the administrator's
 * explicit date-based {@link #purgeBefore}, which keeps today's rows and records itself. See
 * {@link AuditEventRepository}. Mutation callers record inside their own transaction, so an
 * audit row stands or falls with the change it describes: a rolled-back delete leaves no
 * claim that it happened.
 *
 * <p>Actors and details are sanitized on the way in because at least one caller (failed
 * logins) supplies attacker-controlled text: control characters are stripped and both fields
 * are capped at their column lengths.
 */
@Service
public class AdminAuditService {

    /** Column caps mirrored from {@link AuditEvent}; overlong input is truncated, not rejected. */
    static final int MAX_ACTOR = 64;
    static final int MAX_DETAIL = 1024;

    private final AuditEventRepository repository;
    /** Optional so hand-built tests keep the one-arg constructor (falls back to repository). */
    @org.springframework.beans.factory.annotation.Autowired(required = false)
    private com.qqmu.jync.service.audit.AuditEventWriter writer;
    /** Optional so hand-built tests keep the one-arg constructor (absent = chain off). */
    @org.springframework.beans.factory.annotation.Autowired(required = false)
    private com.qqmu.jync.service.settings.SecurityPolicyService securityPolicy;
    /** 可选：安全加固开启日志外送时把审计行副本发往 SIEM。 */
    @org.springframework.beans.factory.annotation.Autowired(required = false)
    private com.qqmu.jync.service.audit.AuditForwarder auditForwarder;

    public AdminAuditService(AuditEventRepository repository) {
        this.repository = repository;
    }

    /** Records an event attributed to the signed-in user (or "system" outside a request). */
    @Transactional
    public void record(AuditAction action, String detail) {
        record(action, detail, currentUsername());
    }

    /**
     * Records an event under an explicit actor. Used by the login handlers, where the security
     * context is not (yet) populated — and for failures the name is whatever was typed into
     * the form, which is why it gets sanitized here.
     */
    public synchronized void record(AuditAction action, String detail, String actor) {
        AuditEvent event = AuditEvent.of(clean(actor, MAX_ACTOR, "system"),
                action, clean(detail, MAX_DETAIL, null));
        appendChain(event);
        // Own transaction (REQUIRES_NEW): the chain tip must be committed while this lock is
        // held, or a concurrent writer reads a stale tip and forks the chain.
        AuditEvent saved = writer != null ? writer.save(event) : repository.save(event);
        if (auditForwarder != null) {
            auditForwarder.forward(saved == null ? event : saved);
        }
    }

    /**
     * 审计哈希链：开启后每行记录前一行摘要与自身摘要，篡改/删除中间行会让后续校验失败。
     *
     * <p>Only meaningful in a single JVM writing the trail; a clustered deployment can interleave
     * two nodes and fork the chain, which the verification endpoint reports as a broken link
     * rather than a tampering verdict. Rows written before the switch are deliberately left
     * unchained.
     */
    private void appendChain(AuditEvent event) {
        if (securityPolicy == null || !securityPolicy.policy().auditChain()) {
            return;
        }
        String previous = repository.findFirstByEntryHashIsNotNullOrderByIdDesc()
                .map(AuditEvent::getEntryHash)
                .orElse(GENESIS);
        event.setPrevHash(previous);
        event.setEntryHash(chainHash(previous, event));
    }

    private static final String GENESIS = "0".repeat(64);

    private static String chainHash(String previous, AuditEvent event) {
        String material = previous + "|" + event.getAction().name() + "|"
                + (event.getDetail() == null ? "" : event.getDetail()) + "|"
                + event.getActor() + "|" + event.getOccurredAt().toEpochMilli();
        try {
            byte[] raw = java.security.MessageDigest.getInstance("SHA-256")
                    .digest(material.getBytes(java.nio.charset.StandardCharsets.UTF_8));
            StringBuilder sb = new StringBuilder(raw.length * 2);
            for (byte b : raw) {
                sb.append(Character.forDigit((b >> 4) & 0xF, 16));
                sb.append(Character.forDigit(b & 0xF, 16));
            }
            return sb.toString();
        } catch (java.security.NoSuchAlgorithmException e) {
            throw new IllegalStateException("SHA-256 is unavailable", e);
        }
    }

    /**
     * Verifies the last {@code limit} chained rows: each entry hash must match its content and
     * each prev hash must point at the row before it. The window's first row is the anchor; a
     * deletion inside the window breaks the link that follows it.
     */
    public record ChainCheck(boolean ok, int checked, Long brokenAt) {
    }

    public ChainCheck verifyChain(int limit) {
        var rows = new java.util.ArrayList<>(repository.findByEntryHashIsNotNullOrderByIdDesc(
                org.springframework.data.domain.PageRequest.of(0, Math.max(1, Math.min(limit, 2000)))));
        java.util.Collections.reverse(rows);
        String previous = null;
        for (AuditEvent row : rows) {
            if (previous != null && !previous.equals(row.getPrevHash())) {
                return new ChainCheck(false, rows.indexOf(row), row.getId());
            }
            if (!chainHash(row.getPrevHash() == null ? GENESIS : row.getPrevHash(), row)
                    .equals(row.getEntryHash())) {
                return new ChainCheck(false, rows.indexOf(row), row.getId());
            }
            previous = row.getEntryHash();
        }
        return new ChainCheck(true, rows.size(), null);
    }

    public long count() {
        return repository.count();
    }

    /** One page of events, newest first; id order because occurredAt ties within a burst. */
    public Page<AuditEvent> page(int page, int size) {
        return repository.findAll(
                PageRequest.of(page, size, Sort.by(Sort.Direction.DESC, "id")));
    }

    /** The page's date filter; a null bound is open-ended. Same ordering as {@link #page}. */
    public long countInRange(java.time.Instant from, java.time.Instant to) {
        return repository.countInRange(from, to);
    }

    public Page<AuditEvent> pageInRange(java.time.Instant from, java.time.Instant to,
                                        int page, int size) {
        return repository.findInRange(from, to,
                PageRequest.of(page, size, Sort.by(Sort.Direction.DESC, "id")));
    }

    /**
     * Removes audit events on or before {@code day} (the whole selected day included) and
     * records the purge itself — actor, cutoff and row count — so the trim is accountable.
     * Today's events always survive; a day of today or later is refused.
     *
     * @return how many events were removed
     * @throws IllegalArgumentException {@code log.purge.date.invalid} for a null/too-new day
     */
    @Transactional
    public int purgeBefore(java.time.LocalDate day) {
        java.time.Instant cutoff = com.qqmu.jync.util.LogPurgeDates.cutoffFor(day);
        int removed = repository.deleteByOccurredAtBefore(cutoff);
        record(AuditAction.AUDIT_PURGE, com.qqmu.jync.service.audit.AuditDetail.of(
                "audit.detail.auditPurge", String.valueOf(removed), day.toString()));
        return removed;
    }

    /** Strips CR/LF and control characters, trims, caps the length; falls back when blank. */
    private static String clean(String value, int max, String fallback) {
        if (value == null) {
            return fallback;
        }
        String cleaned = value.replaceAll("[\\p{Cntrl}]", "").trim();
        if (cleaned.isEmpty()) {
            return fallback;
        }
        return cleaned.length() <= max ? cleaned : cleaned.substring(0, max);
    }

    private static String currentUsername() {
        return CurrentActor.username();
    }
}
