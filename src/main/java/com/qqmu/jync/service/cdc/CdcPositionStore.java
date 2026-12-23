package com.qqmu.jync.service.cdc;

import java.math.BigInteger;
import java.time.Instant;
import java.util.Collection;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.ConcurrentHashMap;
import java.util.function.LongSupplier;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.dao.OptimisticLockingFailureException;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Propagation;
import org.springframework.transaction.annotation.Transactional;
import org.springframework.transaction.support.TransactionSynchronization;
import org.springframework.transaction.support.TransactionSynchronizationManager;

import com.qqmu.jync.model.CdcPosition;
import com.qqmu.jync.repository.CdcPositionRepository;

import lombok.extern.slf4j.Slf4j;

/**
 * Transactional gateway for {@link CdcPosition}, mirroring the SyncLockStore pattern:
 * a separate bean so REQUIRES_NEW actually proxies, letting the CDC consumer persist
 * positions from its own long-running thread without an ambient transaction.
 */
@Service
@Slf4j
public class CdcPositionStore {
    /** Optional: unit-built stores have no context and simply never publish. */
    @org.springframework.beans.factory.annotation.Autowired(required = false)
    private org.springframework.context.ApplicationEventPublisher openApiEvents;


    /**
     * How long a committed transaction's position may wait before it reaches the metadata
     * database. Every source transaction used to buy one SELECT + one UPDATE in its own
     * transaction on the consumer's critical path; a busy stream spent more time writing
     * its own progress than applying changes. Within this window the newest position is
     * kept in memory (and served to readers), then written once.
     *
     * <p>Losing the window to a hard kill only replays up to a second of already committed
     * transactions, which the idempotent target writes absorb; a graceful stop flushes it
     * ({@link #flush}), so an ordinary restart loses nothing.
     */
    static final long ADVANCE_PERSIST_INTERVAL_MS = 1_000L;
    /**
     * Minimum interval between repeated "refusing to rewind" warnings for one project.
     * Replaying old WAL (for example when a rebuilt baseline kept the previous slot) would
     * otherwise print one WARN per source transaction — thousands per second — and bury
     * every other diagnostic in the log.
     */
    static final long REWIND_WARN_INTERVAL_MS = 60_000L;

    private final CdcPositionRepository repository;
    private final long advancePersistIntervalMs;
    /** Test seam for the throttle window. */
    private LongSupplier clock = System::currentTimeMillis;
    /** Newest committed but not yet persisted position per project. */
    private final Map<Long, Pending> pendingByProject = new ConcurrentHashMap<>();

    @Autowired
    public CdcPositionStore(CdcPositionRepository repository) {
        this(repository, ADVANCE_PERSIST_INTERVAL_MS);
    }

    /** Tests pin the window (0 = persist on every advance) and the clock. */
    CdcPositionStore(CdcPositionRepository repository, long advancePersistIntervalMs) {
        this(repository, advancePersistIntervalMs, System::currentTimeMillis);
    }

    CdcPositionStore(CdcPositionRepository repository, long advancePersistIntervalMs,
                     LongSupplier clock) {
        this.repository = repository;
        this.advancePersistIntervalMs = advancePersistIntervalMs;
        this.clock = clock;
    }

    @Transactional(propagation = Propagation.REQUIRES_NEW, readOnly = true)
    public Optional<CdcPosition> find(Long projectId) {
        Optional<CdcPosition> stored = repository.findByProjectId(projectId);
        Pending pending = pendingByProject.get(projectId);
        if (!stored.isPresent() || pending == null) {
            return stored;
        }
        synchronized (pending) {
            return pending.dirty ? Optional.of(pending.overlay(stored.get())) : stored;
        }
    }

    /**
     * Optional transaction manager: with it, the commit happens INSIDE the try below, so a
     * commit-time optimistic-lock failure is caught like any other flush failure instead of
     * escaping through the proxy after the method returns. Unit-built stores fall back to
     * the repository's own transaction.
     */
    @org.springframework.beans.factory.annotation.Autowired(required = false)
    private org.springframework.transaction.PlatformTransactionManager transactionManager;

    /**
     * Writes the position buffered by the throttle, if any. Consumers call this when a
     * cycle ends and when the run stops, so a graceful exit never leaves the newest
     * committed position only in memory.
     */
    public void flush(Long projectId) {
        Pending pending = pendingByProject.get(projectId);
        if (pending == null) {
            return;
        }
        synchronized (pending) {
            if (!pending.dirty) {
                return;
            }
            try {
                persistAndAcknowledge(projectId, pending, clock.getAsLong());
            } catch (RuntimeException e) {
                // The source transaction is already committed on the target and the buffer
                // survives, so a failed flush must not fail the cycle: it retries at the
                // next advance or cycle boundary. Losing it entirely only replays an
                // idempotent window after a restart.
                log.warn("CDC position for project {} could not be flushed ({}); it is"
                        + " retried at the next advance", projectId, e.getMessage());
            }
        }
    }

    /**
     * The persisted per-table layouts, decoded. Empty when the project has no position row
     * or the row predates the column — the precheck reports that as "no layout recorded"
     * rather than treating every table as drifted.
     */
    @Transactional(propagation = Propagation.REQUIRES_NEW, readOnly = true)
    public Map<String, String> layoutSignatures(Long projectId) {
        return find(projectId)
                .map(position -> decodeLayoutSignatures(position.getSchemaSignatures()))
                .orElseGet(java.util.Collections::emptyMap);
    }

    /**
     * One-transaction adoption of an externally seeded baseline: writes the supplied
     * engine-specific position and marks it done in the same REQUIRES_NEW transaction, so
     * a failure cannot leave the project with no anchor row at all.
     */
    @Transactional(propagation = Propagation.REQUIRES_NEW)
    public CdcPosition adoptExternalBaseline(Long projectId, String file, Long pos, String gtid,
                                             Long serverId, String lsn, Long scn) {
        return adoptExternalBaseline(projectId, file, pos, gtid, serverId, lsn, scn, null);
    }

    /**
     * As above, plus the source tables the external dump covered. The detail page uses that
     * scope to report those tables as an external baseline instead of "not started"; a null
     * or empty scope keeps the old behaviour (an external baseline with no table attribution).
     */
    @Transactional(propagation = Propagation.REQUIRES_NEW)
    public CdcPosition adoptExternalBaseline(Long projectId, String file, Long pos, String gtid,
                                             Long serverId, String lsn, Long scn,
                                             java.util.Collection<String> externalTables) {
        discard(projectId);
        CdcPosition position = repository.findByProjectId(projectId).orElseGet(() -> {
            CdcPosition created = new CdcPosition();
            created.setProjectId(projectId);
            return created;
        });
        position.setBinlogFile(file);
        position.setBinlogPos(pos);
        position.setGtidSet(gtid);
        position.setServerId(serverId);
        position.setLsn(lsn);
        position.setScn(scn);
        position.setResumeFloorScn(null);
        // The consumer records the slot/source identity again on its next start; a stale
        // identity from a previous source must not block adopting a new dump.
        position.setPgSlotName(null);
        position.setPgPublicationName(null);
        position.setPgSourceIdentity(null);
        // An external dump has no Jync-side layout history; the first streamed transaction
        // records fresh signatures.
        position.setSchemaSignatures(null);
        position.setBaselineDone(true);
        position.setExternalBaselineTableNames(externalTables);
        // The wildcard sentinel means the old external scope could not be enumerated; it
        // must not become a permanent "all tables including ones selected later" baseline
        // scope. Null keeps the concrete coverage unknown so a later explicit selection is
        // baselined instead of being assumed covered.
        position.setBaselineTableNames(isAllTablesWildcard(externalTables) ? null : externalTables);
        position.setBaselineAnchorMap(null);
        position.setExternalBaselineVerifyStatus(
                com.qqmu.jync.model.CdcPosition.VERIFY_PENDING);
        position.setExternalBaselineVerifiedAt(null);
        position.setExternalBaselineVerifyIssues(null);
        position.setExternalBaselineVerifyDetails(null);
        position.setUpdatedAt(Instant.now());
        return repository.save(position);
    }

    /**
     * Records the result of the external-baseline structural verification. Kept separate
     * from the position advance path: this is diagnostic metadata and must not move the
     * source position or its {@code updated_at} timestamp.
     */
    @Transactional(propagation = Propagation.REQUIRES_NEW)
    public void markExternalBaselineVerification(Long projectId, String status,
                                                 Integer issues, String details,
                                                 Instant verifiedAt) {
        repository.markExternalBaselineVerification(projectId, status, issues, details,
                verifiedAt);
    }

    /**
     * Records the table scope of an external baseline adopted by an older version. Does not
     * touch the source position or {@code baselineDone}; this is a metadata-only repair.
     *
     * @return false when the row is missing, not baseline-done, or already has a scope
     */
    @Transactional(propagation = Propagation.REQUIRES_NEW)
    public boolean backfillExternalBaselineScope(Long projectId, Collection<String> tables) {
        return repository.findByProjectId(projectId).map(position -> {
            if (!Boolean.TRUE.equals(position.isBaselineDone())
                    || position.hasExternalBaseline()) {
                return false;
            }
            position.setExternalBaselineTableNames(tables);
            position.setBaselineTableNames(isAllTablesWildcard(tables) ? null : tables);
            position.setExternalBaselineVerifyStatus(
                    com.qqmu.jync.model.CdcPosition.VERIFY_PENDING);
            position.setExternalBaselineVerifiedAt(null);
            position.setExternalBaselineVerifyIssues(null);
            position.setExternalBaselineVerifyDetails(null);
            repository.save(position);
            return true;
        }).orElse(false);
    }

    /** Upsert the start-of-baseline position; baselineDone resets to false. */
    @Transactional(propagation = Propagation.REQUIRES_NEW)
    public CdcPosition recordBaselineStart(Long projectId, String file, long pos,
                                           String gtidSet, long serverId) {
        discard(projectId); // the baseline replaces whatever was buffered
        CdcPosition position = repository.findByProjectId(projectId).orElseGet(() -> {
            CdcPosition created = new CdcPosition();
            created.setProjectId(projectId);
            return created;
        });
        position.setBinlogFile(file);
        position.setBinlogPos(pos);
        position.setGtidSet(gtidSet);
        position.setServerId(serverId);
        // A baseline re-reads every table: whatever layouts the interrupted run recorded no
        // longer describe the snapshot the next stream will decode.
        position.setSchemaSignatures(null);
        // The projection signature is NOT cleared here. It describes the keys that are in
        // Redis *now*, and an anchored-but-unfinished baseline has not rewritten them yet —
        // dropping it would lose the only record of their type if the load fails or is
        // stopped. A cache baseline replaces it when it completes (markBaselineDone with the
        // contract it actually wrote); a destructive path (rebuild sweep) resets the anchor
        // through resetAnchorKeepingProjectionSignature.
        position.setBaselineDone(false);
        position.clearExternalBaseline();
        position.setBaselineTableNames(null);
        position.setBaselineAnchorMap(null);
        position.setUpdatedAt(Instant.now());
        return repository.save(position);
    }

    /**
     * Marks a database baseline complete. The Redis key-space contract, if any, is left
     * untouched: this baseline wrote to a database and never looked at the cache, so what it
     * says about the keys still in Redis remains true.
     */
    @Transactional(propagation = Propagation.REQUIRES_NEW)
    public void markBaselineDone(Long projectId) {
        repository.findByProjectId(projectId).ifPresent(position -> {
            position.setBaselineDone(true);
            position.clearExternalBaseline();
            position.setUpdatedAt(Instant.now());
            repository.save(position);
            publishBaselineDone(projectId);
        });
    }

    /**
     * Marks a database baseline complete and records which source tables it covered.
     * {@code tables} is the project's explicit selection, or the all-tables sentinel for a
     * legacy all-tables project; it lets a later start baseline only newly selected tables
     * instead of reloading the whole project.
     */
    @Transactional(propagation = Propagation.REQUIRES_NEW)
    public void markBaselineDoneWithTables(Long projectId, Collection<String> tables) {
        repository.findByProjectId(projectId).ifPresent(position -> {
            position.setBaselineDone(true);
            position.clearExternalBaseline();
            position.setBaselineTableNames(tables == null ? null : tables);
            position.setBaselineAnchorMap(null);
            position.setUpdatedAt(Instant.now());
            repository.save(position);
            java.util.Map<String, Object> data = new java.util.LinkedHashMap<>();
            if (tables != null) {
                data.put("tableCount", tables.size());
            }
            publishBaselineDone(projectId, data);
        });
    }

    /**
     * Updates only the baseline table scope of an already-done project, leaving its anchor
     * and per-table replay floors untouched. Used after a targeted baseline or to prune
     * tables removed from the selection.
     */
    @Transactional(propagation = Propagation.REQUIRES_NEW)
    public void updateBaselineTableScope(Long projectId, Collection<String> tables) {
        repository.findByProjectId(projectId).ifPresent(position -> {
            if (!Boolean.TRUE.equals(position.isBaselineDone())) {
                return;
            }
            position.setBaselineTableNames(tables == null ? null : tables);
            if (tables != null) {
                // A removed table's old floor is meaningless; pruning also keeps a later
                // re-add from reusing a stale anchor before its fresh snapshot completes.
                java.util.Set<String> scope = new java.util.TreeSet<>(
                        String.CASE_INSENSITIVE_ORDER);
                for (String table : tables) {
                    if (table != null && !table.isBlank()) {
                        scope.add(table.trim());
                    }
                }
                Map<String, String> kept = new java.util.TreeMap<>(
                        String.CASE_INSENSITIVE_ORDER);
                for (Map.Entry<String, String> e : position.baselineAnchorMap().entrySet()) {
                    if (scope.contains(e.getKey())) {
                        kept.put(e.getKey(), e.getValue());
                    }
                }
                position.setBaselineAnchorMap(kept);
            }
            position.setUpdatedAt(Instant.now());
            repository.save(position);
        });
    }

    /**
     * Adds (or replaces) per-table replay floors for targeted baselines. Each value is the
     * engine-specific position recorded just before that table's baseline snapshot; events
     * at or before it are already covered by the snapshot and are skipped during replay.
     */
    @Transactional(propagation = Propagation.REQUIRES_NEW)
    public void recordTableBaselineAnchors(Long projectId, Map<String, String> anchors) {
        if (anchors == null || anchors.isEmpty()) {
            return;
        }
        repository.findByProjectId(projectId).ifPresent(position -> {
            Map<String, String> merged = new java.util.TreeMap<>(
                    String.CASE_INSENSITIVE_ORDER);
            merged.putAll(position.baselineAnchorMap());
            for (Map.Entry<String, String> e : anchors.entrySet()) {
                if (e.getKey() != null && !e.getKey().isBlank()
                        && e.getValue() != null && !e.getValue().isBlank()) {
                    merged.put(e.getKey().trim(), e.getValue().trim());
                }
            }
            position.setBaselineAnchorMap(merged);
            position.setUpdatedAt(Instant.now());
            repository.save(position);
        });
    }

    /** Per-table replay floors of one project, keyed case-insensitively. */
    @Transactional(propagation = Propagation.REQUIRES_NEW, readOnly = true)
    public Map<String, String> tableBaselineAnchors(Long projectId) {
        return find(projectId)
                .map(position -> {
                    Map<String, String> anchors = new java.util.TreeMap<>(
                            String.CASE_INSENSITIVE_ORDER);
                    anchors.putAll(position.baselineAnchorMap());
                    return (Map<String, String>) anchors;
                })
                .orElseGet(java.util.Collections::emptyMap);
    }

    /**
     * Marks the baseline complete and records the Redis key-space contract the cache was built
     * with (null for database targets). Start and rebuild compare it with the project's current
     * settings: a JSON &lt;-&gt; HASH switch, or a prefix change, would otherwise only surface as
     * a WRONGTYPE on the next write, after the consumer already parked.
     */
    @Transactional(propagation = Propagation.REQUIRES_NEW)
    public void markBaselineDone(Long projectId, String projectionSignature) {
        repository.findByProjectId(projectId).ifPresent(position -> {
            position.setBaselineDone(true);
            position.clearExternalBaseline();
            position.setProjectionSignature(projectionSignature);
            position.setUpdatedAt(Instant.now());
            repository.save(position);
            publishBaselineDone(projectId);
        });
    }

    /**
     * Emits {@code project.baseline.done} after this REQUIRES_NEW transaction commits, and
     * from both overloads: Redis baselines use the projection-signature variant, which used
     * to be silent. Publishing before commit could announce a baseline whose row then rolled
     * back.
     */
    private void publishBaselineDone(Long projectId) {
        publishBaselineDone(projectId, java.util.Map.of());
    }

    private void publishBaselineDone(Long projectId, java.util.Map<String, Object> data) {
        if (openApiEvents == null) {
            return;
        }
        java.util.Map<String, Object> payload = data == null ? java.util.Map.of() : data;
        Runnable publish = () -> openApiEvents.publishEvent(
                new com.qqmu.jync.service.openapi.OpenApiEvent(
                        com.qqmu.jync.service.openapi.OpenApiEvent.BASELINE_DONE,
                        "project", projectId, null, true, payload));
        if (TransactionSynchronizationManager.isSynchronizationActive()) {
            TransactionSynchronizationManager.registerSynchronization(
                    new TransactionSynchronization() {
                        @Override
                        public void afterCommit() {
                            publish.run();
                        }
                    });
        } else {
            publish.run();
        }
    }

    /**
     * Post-commit position advance. Ignored when the row vanished underneath us — the
     * pinned "no exception" semantics stay (the transaction is already committed on the
     * target and replays from whatever position survives) — but no longer SILENTLY (final
     * review FIX 1): a holder advancing against a deleted row is the visible symptom of a
     * cross-node position kill, so it earns a WARN naming the project.
     *
     * <p>P1-3: monotonic. A position that goes backwards is rejected with a WARN — once
     * the source slot/binlog position is confirmed, a rewound row no longer describes the
     * target's real state (replay bug or competing writer). Undecidable input passes
     * through: a wrong rejection stalls position advance (= real data loss), a wrong pass
     * costs at most one idempotent replay.
     *
     * <p>Conflict tolerance: a competing writer (a leaked duplicate stream, a takeover
     * node, a manual reset) can bump {@code opt_version} between this gateway's read and
     * write. That used to escape as an optimistic-locking failure, which the event handler
     * treats as a fatal event and answers by tearing the connection down — a lost position
     * update must never cost the stream. The write is therefore attempted outside an
     * ambient transaction (each repository call commits on its own) and any write failure —
     * a version conflict or a transient metadata-store error — is absorbed with a WARN,
     * exactly like {@link #flush}; the dirty buffer keeps the newest position for the next
     * advance or the cycle-boundary flush, and a skipped advance only replays an idempotent
     * window.
     */
    public void advance(Long projectId, String file, long pos, String gtidSet) {
        advance(projectId, file, pos, gtidSet, null, false);
    }

    /**
     * Post-commit advance that also records the column layouts the committed transaction was
     * decoded with. See {@link CdcPosition#getSchemaSignatures()} for why the position must
     * carry them: a restart builds bindings from the catalog as it is now, and row images are
     * positional.
     *
     * <p>Only tables in this transaction are replaced; another table's entry keeps describing
     * the layout of the last transaction that touched it, which is exactly what a later
     * binding check needs.
     */
    public void advance(Long projectId, String file, long pos, String gtidSet,
                        Map<String, String> layoutSignatures) {
        advance(projectId, file, pos, gtidSet, layoutSignatures, false);
    }

    /**
     * As above, with {@code replaceLayouts} saying whether the persisted per-table entries are
     * still trustworthy. A DDL invalidates every binding at once but the binlog does not say
     * which table it touched, so entries for untouched tables now describe a layout that no
     * longer exists; they are dropped wholesale at the next advance (the next transaction
     * re-records the tables it touches). Merging instead would make a later restart compare
     * the new catalog against those obsolete entries and park a project over a DDL it already
     * streamed past.
     */
    public void advance(Long projectId, String file, long pos, String gtidSet,
                        Map<String, String> layoutSignatures, boolean replaceLayouts) {
        Pending pending = pending(projectId);
        synchronized (pending) {
            seedIfNeeded(projectId, pending);
            if (!pending.seeded) {
                if (pending.seedUnavailable) {
                    log.debug("CDC position for project {} not advanced: the position row"
                            + " could not be read", projectId);
                    return;
                }
                log.warn("CDC position for project {} not advanced to {}:{}: no position row"
                        + " (deleted underneath the consumer?); the transaction replays after"
                        + " the next reconnect", projectId, file, pos);
                return;
            }
            if (pending.file != null && pending.pos != null) {
                int cmp = compareBinlog(pending.file, pending.pos, file, pos);
                if (cmp < 0 && gtidSet == null) {
                    log.warn("CDC position for project {} not advanced to {}:{}: behind the"
                            + " stored position {}:{} — refusing to rewind (replay bug or"
                            + " competing writer?)", projectId, file, pos,
                            pending.file, pending.pos);
                    return;
                }
                if (cmp < 0) {
                    // GTID resume ignores file/pos, and a failover may put the project on a
                    // primary whose binlog numbering restarts lower. Rejecting the advance
                    // would freeze file, pos AND gtid, so the next restart resumes from a
                    // stale GTID set and eventually PARKS as PURGED while the target is
                    // current. The GTID set is the authority here; replay is idempotent.
                    log.info("CDC position for project {} moves to {}:{} although the binlog"
                            + " number is lower than the stored {}:{} — GTID resume is"
                            + " authoritative", projectId, file, pos, pending.file, pending.pos);
                }
                if (cmp == 0) {
                    // Same anchor, but the call may still carry a changed GTID set or a
                    // layout reset from a DDL that landed at this exact position (for
                    // example after a replay of a failed flush). Dropping those here left
                    // stale schema signatures persisted until a later advance.
                    boolean changed = false;
                    if (gtidSet != null && !gtidSet.equals(pending.gtidSet)) {
                        String newest = newerGtidSet(pending.gtidSet, gtidSet);
                        if (!newest.equals(pending.gtidSet)) {
                            pending.gtidSet = newest;
                            changed = true;
                        }
                    }
                    if (replaceLayouts || (layoutSignatures != null
                            && !layoutSignatures.isEmpty())) {
                        pending.recordLayouts(layoutSignatures, replaceLayouts);
                        changed = true;
                    }
                    if (changed) {
                        pending.dirty = true;
                        maybePersist(projectId, pending);
                    }
                    return;
                }
            }
            pending.file = file;
            pending.pos = pos;
            if (gtidSet != null) {
                pending.gtidSet = gtidSet;
            }
            pending.recordLayouts(layoutSignatures, replaceLayouts);
            pending.dirty = true;
            maybePersist(projectId, pending);
        }
    }

    /** Length of one {@link CdcTableBinding#layoutSignature()} in the encoded text. */
    static final int LAYOUT_SIGNATURE_CHARS = 64;

    /**
     * Encodes {@code "database.table" -> signature} so it survives any character a MySQL
     * identifier may contain (including digits, colons and newlines): each entry is
     * {@code <keyLength>:<key><64-char signature>}. Malformed input decodes to what it can —
     * this text lives in the position row, and refusing to read it would stall every
     * advance, not just the corrupted entry.
     */
    static String encodeLayoutSignatures(Map<String, String> signatures) {
        if (signatures == null || signatures.isEmpty()) {
            return null;
        }
        StringBuilder out = new StringBuilder(signatures.size() * 96);
        for (Map.Entry<String, String> entry : signatures.entrySet()) {
            String key = entry.getKey();
            String signature = entry.getValue();
            if (key == null || key.length() > 4096 || signature == null
                    || signature.length() != LAYOUT_SIGNATURE_CHARS) {
                continue;
            }
            out.append(key.length()).append(':').append(key).append(signature);
        }
        return out.length() == 0 ? null : out.toString();
    }

    static Map<String, String> decodeLayoutSignatures(String encoded) {
        Map<String, String> out = new LinkedHashMap<>();
        if (encoded == null || encoded.isEmpty()) {
            return out;
        }
        int i = 0;
        while (i < encoded.length()) {
            int colon = encoded.indexOf(':', i);
            if (colon < 0) {
                break;
            }
            int keyLength;
            try {
                keyLength = Integer.parseInt(encoded.substring(i, colon));
            } catch (NumberFormatException e) {
                break;                                       // corrupt: keep what is readable
            }
            int keyStart = colon + 1;
            // Bound the key before adding it to an offset: a corrupt length near
            // Integer.MAX_VALUE would overflow keyStart + keyLength into a negative index and
            // throw out of every position read instead of decoding the readable prefix.
            if (keyLength < 0
                    || keyLength > encoded.length() - keyStart - LAYOUT_SIGNATURE_CHARS) {
                break;
            }
            int signatureStart = keyStart + keyLength;
            int signatureEnd = signatureStart + LAYOUT_SIGNATURE_CHARS;
            out.put(encoded.substring(keyStart, signatureStart),
                    encoded.substring(signatureStart, signatureEnd));
            i = signatureEnd;
        }
        return out;
    }

    // —— advance throttle (see ADVANCE_PERSIST_INTERVAL_MS) ——

    private Pending pending(Long projectId) {
        return pendingByProject.computeIfAbsent(projectId, id -> new Pending(clock.getAsLong()));
    }

    /** Reads the stored anchor once; later advances compare against the buffered copy. */
    private void seedIfNeeded(Long projectId, Pending pending) {
        if (pending.seeded) {
            return;
        }
        long now = clock.getAsLong();
        if (now < pending.nextSeedAttemptAt) {
            return;
        }
        try {
            repository.findByProjectId(projectId).ifPresent(pending::seedFrom);
            pending.seedUnavailable = false;
            pending.seedWarned = false;
        } catch (RuntimeException e) {
            // A live stream must not die because the app's own metadata store blinked after
            // the target commit. Keep the buffered position; retry the read shortly.
            pending.seedUnavailable = true;
            pending.nextSeedAttemptAt = now + 5_000L;
            if (!pending.seedWarned) {
                pending.seedWarned = true;
                log.warn("Could not read the CDC position of project {} ({}); the stream"
                        + " keeps its buffered position and retries in 5 seconds",
                        projectId, e.getMessage());
            }
        }
    }

    /**
     * Persists the buffered position now, ignoring the normal throttle. Used before telling
     * a source that a position is applied: an acknowledgement must never get ahead of the
     * durable resume point.
     *
     * @return true when the buffer is already durable (nothing pending, or the stored
     *         position has been seeded and matches the buffered one); false when the
     *         position row is missing/unreadable or the write failed
     */
    public boolean flushDurably(Long projectId) {
        Pending pending = pendingByProject.get(projectId);
        if (pending == null) {
            return true;
        }
        synchronized (pending) {
            if (!pending.dirty) {
                // A buffer that never seeded has no proven durable resume point (position
                // row missing or the store could not be read): acknowledging the source
                // now could release WAL past a position the next start cannot resume from.
                return pending.seeded && !pending.discarded;
            }
            try {
                // Same boundary as flush(): persist() is on this bean, so its REQUIRES_NEW
                // annotation never proxies through a self-call. Without the template the
                // writes ride whatever the pool's auto-commit happens to be — fine by
                // default, a silent loss on a deployment that turned auto-commit off.
                persistAndAcknowledge(projectId, pending, clock.getAsLong());
                return pending.seeded && !pending.discarded;
            } catch (RuntimeException e) {
                log.warn("CDC position for project {} could not be persisted before an"
                        + " acknowledgement ({}); the acknowledgement is deferred",
                        projectId, e.getMessage());
                return false;
            }
        }
    }

    private void maybePersist(Long projectId, Pending pending) {
        long now = clock.getAsLong();
        if (pending.dirty && now - pending.persistedAt >= advancePersistIntervalMs) {
            try {
                persistAndAcknowledge(projectId, pending, now);
            } catch (RuntimeException e) {
                // Same policy as flush(): the source transaction is already committed on the
                // target and the buffer keeps the newest position, so the write is retried at
                // the next window (or the cycle-boundary flush). It must never escape — the
                // event handler treats a listener failure as fatal and drops the stream, and a
                // lost position update must never cost the stream. That covers both a
                // competing writer's opt_version win and a transient metadata-store failure
                // (H2 lock timeout, connection hiccup).
                if (e instanceof OptimisticLockingFailureException) {
                    log.warn("CDC position for project {} not advanced to {}: the row changed"
                            + " under the writer (optimistic lock conflict — a competing"
                            + " writer or a takeover node); this write is skipped and retried"
                            + " at the next advance ({})", projectId, pending.describeTarget(),
                            e.getMessage());
                } else {
                    log.warn("CDC position for project {} not advanced to {}: the position"
                            + " write failed ({}); it is retried at the next advance",
                            projectId, pending.describeTarget(), e.getMessage());
                }
            }
        }
    }

    /**
     * Writes the buffered position. The monotonic checks run again here against the row as
     * it is NOW — the buffer only spares the round trips, it never mutes the "a competing
     * writer moved ahead" protection.
     */
    private PersistOutcome persist(Long projectId, Pending pending, long now) {
        if (pending.discarded) {
            return PersistOutcome.DISCARDED; // a reset/baseline/delete superseded this buffer
        }
        Optional<CdcPosition> existing = repository.findByProjectId(projectId);
        if (!existing.isPresent()) {
            log.warn("CDC position for project {} not advanced to {}: no position row"
                    + " (deleted underneath the consumer?); the transaction replays after"
                    + " the next reconnect", projectId, pending.describeTarget());
            return new PersistOutcome(true, null);
        }
        CdcPosition position = existing.get();
        boolean changed = false;
        boolean rewound = false;
        if (pending.file != null && pending.pos != null) {
            if (position.getBinlogFile() == null || position.getBinlogPos() == null) {
                position.setBinlogFile(pending.file);
                position.setBinlogPos(pending.pos);
                if (pending.gtidSet != null) {
                    position.setGtidSet(
                            newerGtidSet(position.getGtidSet(), pending.gtidSet));
                }
                changed = true;
            } else {
                int cmp = compareBinlog(position.getBinlogFile(), position.getBinlogPos(),
                        pending.file, pending.pos);
                boolean gtidMode = pending.gtidSet != null || position.getGtidSet() != null;
                if (cmp < 0 && !gtidMode) {
                    log.warn("CDC position for project {} not advanced to {}:{}: behind the"
                            + " stored position {}:{} — refusing to rewind (replay bug or"
                            + " competing writer?)", projectId, pending.file, pending.pos,
                            position.getBinlogFile(), position.getBinlogPos());
                    rewound = true;
                } else if (cmp != 0) {
                    position.setBinlogFile(pending.file);
                    position.setBinlogPos(pending.pos);
                    if (pending.gtidSet != null) {
                        position.setGtidSet(
                                newerGtidSet(position.getGtidSet(), pending.gtidSet));
                    }
                    changed = true;
                }
            }
        }
        // The same binlog anchor can still carry a newer GTID set (the same-anchor branch
        // in advance() explicitly buffers it). Copy it here independently of the file/pos
        // comparison: cmp == 0 previously skipped this assignment, so afterPersist() reseeded
        // the stale set and a restart resumed from an older GTID set.
        if (!rewound && pending.gtidSet != null
                && !pending.gtidSet.equals(position.getGtidSet())) {
            String newest = newerGtidSet(position.getGtidSet(), pending.gtidSet);
            if (!newest.equals(position.getGtidSet())) {
                position.setGtidSet(newest);
                changed = true;
            }
        }
        if (pending.scn != null) {
            Long stored = position.getScn();
            if (stored != null && pending.scn <= stored) {
                if (pending.scn < stored) {
                    log.warn("CDC position for project {} not advanced to SCN {}: behind the"
                            + " stored SCN {} — refusing to rewind (replay bug or competing"
                            + " writer?)", projectId, pending.scn, stored);
                    rewound = true;
                }
            } else {
                position.setScn(pending.scn);
                changed = true;
            }
        }
        if (pending.lsn != null) {
            String stored = position.getLsn();
            if (stored == null) {
                position.setLsn(pending.lsn);
                changed = true;
            } else {
                int cmp = compareLsn(pending.lsn, stored);
                if (cmp < 0) {
                    warnLsnRewind(projectId, pending, pending.lsn, stored);
                    rewound = true;
                } else if (!(cmp == 0 && stored.equals(pending.lsn))) {
                    if (pending.lsnRewindWarned) {
                        log.info("CDC 位点已追平并恢复推进（项目 {}）：位点从 {} 推进到 {}",
                                projectId, stored, pending.lsn);
                        pending.lsnRewindWarned = false;
                        pending.lsnRewindSuppressed = 0;
                    }
                    position.setLsn(pending.lsn);
                    changed = true;
                }
            }
        }
        // A rejected rewind must not record the layouts of the transactions it describes:
        // the row already points past them, and a competing writer may have changed them.
        if (!rewound) {
            if (pending.replaceLayouts) {
                position.setSchemaSignatures(encodeLayoutSignatures(pending.layouts));
                changed = true;
            } else if (!pending.layouts.isEmpty()) {
                mergeLayoutSignatures(position, pending.layouts);
                changed = true;
            }
        }
        if (changed) {
            position.setUpdatedAt(Instant.now());
            repository.save(position);
        }
        return new PersistOutcome(true, position);
    }

    /** Whether {@link #persist} ran, and the row it wrote values into (null when absent). */
    private record PersistOutcome(boolean applied, CdcPosition position) {
        static final PersistOutcome DISCARDED = new PersistOutcome(false, null);
    }

    /**
     * Runs {@link #persist} and acknowledges the buffer only AFTER the write is committed.
     * With the TransactionTemplate the commit happens after the callback returns, so an
     * optimistic-lock or commit-time failure must leave the buffer dirty for the next retry.
     */
    private void persistAndAcknowledge(Long projectId, Pending pending, long now) {
        PersistOutcome outcome;
        if (transactionManager != null) {
            outcome = new org.springframework.transaction.support.TransactionTemplate(transactionManager)
                    .execute(status -> persist(projectId, pending, now));
        } else {
            outcome = persist(projectId, pending, now);
        }
        if (outcome != null && outcome.applied()) {
            pending.afterPersist(outcome.position(), now);
        }
    }

    private static void mergeLayoutSignatures(CdcPosition position,
                                              Map<String, String> signatures) {
        if (signatures == null || signatures.isEmpty()) {
            return;
        }
        Map<String, String> merged = decodeLayoutSignatures(position.getSchemaSignatures());
        merged.putAll(signatures);
        position.setSchemaSignatures(encodeLayoutSignatures(merged));
    }

    /**
     * Persists the PG slot name and source identity used by this project. Called after
     * the slot exists (or was validated); a missing position row (fresh baseline not yet
     * anchored) is left untouched and reported as false so the caller retries later.
     * Best-effort metadata: never touches position/LSN fields.
     *
     * @return true when a value was written
     */
    @Transactional(propagation = Propagation.REQUIRES_NEW)
    public boolean recordPgSlotIdentity(Long projectId, String slotName, String sourceIdentity) {
        return recordPgSlotIdentity(projectId, slotName, sourceIdentity, null);
    }

    /**
     * As {@link #recordPgSlotIdentity(Long, String, String)}, also recording the
     * publication name the binary output plugin uses (null for test_decoding/legacy rows).
     */
    @Transactional(propagation = Propagation.REQUIRES_NEW)
    public boolean recordPgSlotIdentity(Long projectId, String slotName, String sourceIdentity,
                                        String publicationName) {
        CdcPosition position = repository.findByProjectId(projectId).orElse(null);
        if (position == null) {
            // A fresh baseline writes its anchor row later; the consumer retries this
            // after the baseline finishes (creating a row here would look like a
            // half-started resume anchor with no LSN).
            return false;
        }
        boolean changed = false;
        if (slotName != null && !slotName.isBlank()
                && !slotName.equals(position.getPgSlotName())) {
            position.setPgSlotName(slotName);
            changed = true;
        }
        if (publicationName != null && !publicationName.isBlank()
                && !publicationName.equals(position.getPgPublicationName())) {
            position.setPgPublicationName(publicationName);
            changed = true;
        }
        if (sourceIdentity != null && !sourceIdentity.isBlank()
                && !sourceIdentity.equals(position.getPgSourceIdentity())) {
            position.setPgSourceIdentity(sourceIdentity);
            changed = true;
        }
        if (!changed) {
            return false;
        }
        position.setUpdatedAt(Instant.now());
        repository.save(position);
        return true;
    }

    @Transactional(propagation = Propagation.REQUIRES_NEW)
    public void delete(Long projectId) {
        discard(projectId);
        repository.deleteByProjectId(projectId);
    }

    /**
     * Drops the buffered position. Every anchor-mutating operation calls this: a reset, a
     * baseline start or a delete supersedes whatever the throttle was holding, and a later
     * flush must never resurrect it.
     */
    private void discard(Long projectId) {
        Pending pending = pendingByProject.remove(projectId);
        if (pending != null) {
            // A flush/advance that already checked this buffer out holds its monitor across
            // the whole read+write. Waiting for the monitor serializes against that persist,
            // and the flag makes a buffer still queued on the monitor skip its write — the
            // old watermark can never resurrect. (A flush is REQUIRES_NEW, so its COMMIT can
            // still land after the monitor is released; if it races the reset's own write,
            // @Version turns that into a loud, retryable optimistic-lock conflict, never a
            // silent rewind.) Callers must (and do) discard before taking any row lock, so
            // this wait cannot deadlock against the in-flight persist.
            synchronized (pending) {
                pending.discarded = true;
            }
        }
    }

    /**
     * Drops the anchor and the per-table layouts — they describe a destination this project
     * is no longer writing to — while keeping the Redis key-space contract.
     *
     * <p>The contract is not tied to the anchor: it describes the keys this project wrote
     * into Redis, and neither a target-kind switch nor a rebuild sweep has touched them yet.
     * Deleting it with the row lost the only record of their type, so a value-format change
     * made during a Redis &rarr; database &rarr; Redis round trip reached the baseline
     * unannounced and the first write answered {@code WRONGTYPE}. Because {@code baselineDone}
     * resets, the next start or rebuild still reruns the whole baseline and replaces the
     * contract when it completes.
     */
    @Transactional(propagation = Propagation.REQUIRES_NEW)
    public void resetAnchorKeepingProjectionSignature(Long projectId) {
        discard(projectId);
        repository.findByProjectId(projectId).ifPresent(position -> {
            position.setBinlogFile(null);
            position.setBinlogPos(null);
            position.setGtidSet(null);
            position.setServerId(null);
            position.setScn(null);
            position.setResumeFloorScn(null);
            position.setLsn(null);
            position.setPgSlotName(null);
            position.setPgPublicationName(null);
            position.setPgSourceIdentity(null);
            position.setSchemaSignatures(null);
            position.setBaselineDone(false);
            position.clearExternalBaseline();
            position.setBaselineTableNames(null);
            position.setBaselineAnchorMap(null);
            position.setUpdatedAt(Instant.now());
            repository.save(position);
        });
    }

    /**
     * LogMiner variant of {@link #recordBaselineStart}: captures the current SCN as the
     * baseline anchor (the mining session later resumes from {@code CSCN > this scn}).
     * Mirrors the binlog contract: baselineDone resets to false; other columns left alone.
     */
    @Transactional(propagation = Propagation.REQUIRES_NEW)
    public CdcPosition recordBaselineStartScn(Long projectId, long scn) {
        discard(projectId);
        CdcPosition position = repository.findByProjectId(projectId).orElseGet(() -> {
            CdcPosition created = new CdcPosition();
            created.setProjectId(projectId);
            return created;
        });
        position.setScn(scn);
        position.setResumeFloorScn(null);
        // Same rule as the binlog variant: the signature describes the keys still in Redis
        // and is only replaced by a completed cache baseline.
        position.setBaselineDone(false);
        position.clearExternalBaseline();
        position.setBaselineTableNames(null);
        position.setBaselineAnchorMap(null);
        position.setUpdatedAt(Instant.now());
        return repository.save(position);
    }

    /**
     * LogMiner variant of {@link #advance}: post-commit SCN advance with the same
     * "row vanished → WARN, never throw" semantics (the transaction already committed on
     * the target; the next mining session resumes from whatever survives), including a
     * concurrent writer's optimistic-lock win — see {@link #advance}.
     */
    public void advanceScn(Long projectId, long scn) {
        Pending pending = pending(projectId);
        synchronized (pending) {
            seedIfNeeded(projectId, pending);
            if (!pending.seeded) {
                if (pending.seedUnavailable) {
                    log.debug("CDC position for project {} not advanced: the position row"
                            + " could not be read", projectId);
                    return;
                }
                log.warn("CDC position for project {} not advanced to SCN {}: no position row"
                        + " (deleted underneath the consumer?); the transaction replays after"
                        + " the next reconnect", projectId, scn);
                return;
            }
            // P1-3: monotonic — SCN is a plain number, no format ambiguity.
            if (pending.scn != null && scn <= pending.scn) {
                if (scn < pending.scn) {
                    log.warn("CDC position for project {} not advanced to SCN {}: behind the"
                            + " stored SCN {} — refusing to rewind (replay bug or competing"
                            + " writer?)", projectId, scn, pending.scn);
                }
                return;
            }
            pending.scn = scn;
            pending.dirty = true;
            maybePersist(projectId, pending);
        }
    }

    /**
     * Records a file-discovery floor below the applied SCN. Called while a transaction is
     * still open so a later session still includes the files holding its DML. The value is
     * only lowered, never raised, until the consumer explicitly clears it.
     */
    @Transactional(propagation = Propagation.REQUIRES_NEW)
    public void recordResumeFloorScn(Long projectId, long floorScn) {
        CdcPosition position = repository.findByProjectId(projectId).orElse(null);
        if (position == null) {
            return;
        }
        Long current = position.getResumeFloorScn();
        if (current != null && floorScn >= current) {
            return;
        }
        position.setResumeFloorScn(floorScn);
        position.setUpdatedAt(Instant.now());
        repository.save(position);
    }

    /** Clears the floor once a drained session saw no open transaction that needed it. */
    @Transactional(propagation = Propagation.REQUIRES_NEW)
    public void clearResumeFloorScn(Long projectId) {
        CdcPosition position = repository.findByProjectId(projectId).orElse(null);
        if (position == null || position.getResumeFloorScn() == null) {
            return;
        }
        position.setResumeFloorScn(null);
        position.setUpdatedAt(Instant.now());
        repository.save(position);
    }

    /**
     * LSN variant of {@link #recordBaselineStart}: captures the current source LSN as the
     * baseline anchor. Used by {@code PG_LOGICAL_CDC} (pg_lsn) and {@code SQLSERVER_CDC}
     * (cdc __$start_lsn hex). baselineDone resets to false; other columns left alone.
     */
    @Transactional(propagation = Propagation.REQUIRES_NEW)
    public CdcPosition recordBaselineStartLsn(Long projectId, String lsn) {
        discard(projectId);
        CdcPosition position = repository.findByProjectId(projectId).orElseGet(() -> {
            CdcPosition created = new CdcPosition();
            created.setProjectId(projectId);
            return created;
        });
        position.setLsn(lsn);
        position.setBaselineDone(false);
        position.clearExternalBaseline();
        position.setBaselineTableNames(null);
        position.setBaselineAnchorMap(null);
        position.setUpdatedAt(Instant.now());
        return repository.save(position);
    }

    /**
     * LSN variant of {@link #advance}: post-commit LSN advance with the same
     * "row vanished → WARN, never throw" semantics, including a concurrent writer's
     * optimistic-lock win.
     */
    public void advanceLsn(Long projectId, String lsn) {
        Pending pending = pending(projectId);
        synchronized (pending) {
            seedIfNeeded(projectId, pending);
            if (!pending.seeded) {
                if (pending.seedUnavailable) {
                    log.debug("CDC position for project {} not advanced: the position row"
                            + " could not be read", projectId);
                    return;
                }
                log.warn("CDC position for project {} not advanced to LSN {}: no position row"
                        + " (deleted underneath the consumer?); the transaction replays after"
                        + " the next reconnect", projectId, lsn);
                return;
            }
            // P1-3: monotonic. compareLsn gives no verdict (0) on null/mixed/unparseable
            // formats — a 0 with identical text means "already there", a 0 with different
            // text passes through so an unknown format can never stall the position.
            String stored = pending.lsn;
            if (stored != null && lsn != null) {
                int cmp = compareLsn(lsn, stored);
                if (cmp < 0) {
                    warnLsnRewind(projectId, pending, lsn, stored);
                    return;
                }
                if (pending.lsnRewindWarned) {
                    if (cmp == 0 && stored.equals(lsn)) {
                        log.info("CDC 位点已追平（项目 {}）：当前位点 {} 与已记录位点一致，"
                                + "恢复正常推进", projectId, lsn);
                        pending.lsnRewindWarned = false;
                        pending.lsnRewindSuppressed = 0;
                        return; // already at this exact LSN — nothing to record
                    }
                    log.info("CDC 位点已追平并恢复推进（项目 {}）：位点从 {} 推进到 {}",
                            projectId, stored, lsn);
                    pending.lsnRewindWarned = false;
                    pending.lsnRewindSuppressed = 0;
                }
                if (cmp == 0 && stored.equals(lsn)) {
                    return; // already at this exact LSN — nothing to record
                }
            }
            pending.lsn = lsn;
            pending.dirty = true;
            maybePersist(projectId, pending);
        }
    }

    // —— P1-3 monotonicity helpers (package-private for tests) ——

    /**
     * Throttled, operator-facing explanation of the monotonic guard. The incoming commit is
     * behind the position already recorded for this project. The usual cause in the field
     * is a baseline rebuild that kept the old source slot (so the old WAL before the new
     * anchor is replayed); repeating the warning per transaction floods the log without
     * adding information, so keep the first line and at most one summary per minute.
     */
    private void warnLsnRewind(long projectId, Pending pending, String incoming,
                               String stored) {
        long now = clock.getAsLong();
        if (pending.lsnRewindWarned
                && now - pending.lsnRewindAt < REWIND_WARN_INTERVAL_MS) {
            pending.lsnRewindSuppressed++;
            return;
        }
        long suppressed = pending.lsnRewindWarned ? pending.lsnRewindSuppressed : 0;
        pending.lsnRewindWarned = true;
        pending.lsnRewindAt = now;
        pending.lsnRewindSuppressed = 0;
        String distance = lsnDistanceLabel(incoming, stored);
        log.warn("CDC 位点未推进（项目 {}）：当前提交位点 {} 落后于已记录位点 {}{}，"
                        + "已拒绝把目标位点往回写（防止重放或并发写入覆盖）。"
                        + "常见原因：重建基线时旧复制槽没有释放，消费者正在重放旧 WAL；"
                        + "或另一实例/旧进程仍在写这个任务。数据会幂等重放，但追平前位点不会推进。"
                        + "处理：停止任务 → 在源库释放该项目的复制槽 → 重建基线，或等待重放追平。{}",
                projectId, incoming, stored,
                distance == null ? "" : "（相差约 " + distance + "）",
                suppressed > 0
                        ? "（此前同类告警已合并抑制 " + suppressed + " 条）"
                        : "（同类告警 " + (REWIND_WARN_INTERVAL_MS / 1000) + " 秒内合并输出）");
    }

    /**
     * Human-readable distance between two LSNs for the rewind warning, or null for an
     * unknown format. Understands PG {@code high/low} and SQL Server {@code 0x...} forms.
     */
    static String lsnDistanceLabel(String incoming, String stored) {
        if (incoming == null || stored == null) {
            return null;
        }
        try {
            String x = incoming.trim();
            String y = stored.trim();
            BigInteger a;
            BigInteger b;
            if (x.contains("/") && y.contains("/")) {
                BigInteger[] px = parsePgLsn(x);
                BigInteger[] py = parsePgLsn(y);
                if (px == null || py == null) {
                    return null;
                }
                a = px[0].shiftLeft(32).add(px[1]);
                b = py[0].shiftLeft(32).add(py[1]);
            } else if (isHexLiteral(x) && isHexLiteral(y)) {
                a = new BigInteger(x.substring(2), 16);
                b = new BigInteger(y.substring(2), 16);
            } else {
                return null;
            }
            BigInteger diff = b.subtract(a).abs();
            double bytes = diff.doubleValue();
            if (bytes >= (1L << 30)) {
                return String.format(java.util.Locale.ROOT, "%.1f GiB", bytes / (1L << 30));
            }
            if (bytes >= (1L << 20)) {
                return String.format(java.util.Locale.ROOT, "%.1f MiB", bytes / (1L << 20));
            }
            if (bytes >= 1024) {
                return String.format(java.util.Locale.ROOT, "%.1f KiB", bytes / 1024);
            }
            return diff.toString() + " B";
        } catch (RuntimeException e) {
            return null;
        }
    }

    /**
     * Compares two position strings. Understands PG's {@code high/low} pg_lsn text form
     * and SQL Server's {@code 0x...} binary(10) hex, both by numeric value. Returns 0
     * (no verdict) for nulls, mixed vendors, or unparseable text — see {@link #advanceLsn}
     * for how callers keep that conservative.
     */
    static int compareLsn(String a, String b) {
        if (a == null || b == null) {
            return 0;
        }
        String x = a.trim();
        String y = b.trim();
        if (x.contains("/") || y.contains("/")) {
            int fast = comparePgLsnFast(x, y);
            if (fast != NO_LSN_VERDICT) {
                return fast;
            }
            BigInteger[] px = parsePgLsn(x);
            BigInteger[] py = parsePgLsn(y);
            if (px == null || py == null) {
                return 0;
            }
            int cmp = px[0].compareTo(py[0]);
            return cmp != 0 ? cmp : px[1].compareTo(py[1]);
        }
        if (isHexLiteral(x) && isHexLiteral(y)) {
            return new BigInteger(x.substring(2), 16)
                    .compareTo(new BigInteger(y.substring(2), 16));
        }
        // YStream packs its five-tuple at fixed width in commit order, so text order is
        // commit order; this is the only form where a plain string compare is correct.
        if (YStreamPositionCodec.isPacked(x) && YStreamPositionCodec.isPacked(y)) {
            return x.compareTo(y);
        }
        return 0;
    }

    /**
     * Binlog position order: &lt;0 rewind, 0 identical (same file, same pos), &gt;0
     * forward — or undecidable (unparseable file names), which callers must treat as
     * forward because a wrong rejection stalls the position.
     */
    /**
     * Chooses the newer of two GTID sets. The binlog reader's GTID cache can lag a live
     * {@code getGtidSet()} by up to a second, so a same-anchor or next cycle update may
     * carry a strict subset of what is already buffered/stored; adopting it would make a
     * restart replay transactions that were already anchored. A superset replaces the old
     * value; incomparable sets (failover/new server UUID) keep the incoming set unchanged.
     */
    static String newerGtidSet(String current, String incoming) {
        if (incoming == null) {
            return current;
        }
        if (current == null || current.equals(incoming)) {
            return incoming;
        }
        Map<String, List<long[]>> currentSet = null;
        Map<String, List<long[]>> incomingSet = null;
        try {
            currentSet = MysqlGtidSet.parse(current);
        } catch (IllegalArgumentException ignored) {
            // Non-MySQL or legacy format: fall back to incoming below.
        }
        try {
            incomingSet = MysqlGtidSet.parse(incoming);
        } catch (IllegalArgumentException ignored) {
            // Malformed incoming must not replace a parseable stored set.
        }
        if (currentSet != null && incomingSet == null) {
            return current;
        }
        if (currentSet != null && incomingSet != null) {
            if (MysqlGtidSet.containsAll(currentSet, incomingSet)) {
                return current;
            }
            if (MysqlGtidSet.containsAll(incomingSet, currentSet)) {
                return incoming;
            }
        }
        return incoming;
    }

    static int compareBinlog(String oldFile, long oldPos, String newFile, long newPos) {
        if (oldFile != null && oldFile.equals(newFile)) {
            return Long.compare(newPos, oldPos);
        }
        Long oldNum = trailingNumber(oldFile);
        Long newNum = trailingNumber(newFile);
        if (oldNum == null || newNum == null) {
            return 1; // unparseable names — pass through
        }
        int cmp = Long.compare(newNum, oldNum);
        return cmp != 0 ? cmp : 1; // equal numbers, different names — pass through
    }

    private static final int NO_LSN_VERDICT = Integer.MIN_VALUE;

    /**
     * pg_lsn is two 32-bit hex segments; every committed transaction advances the position
     * through compareLsn. Parsing both sides into four BigIntegers was pure allocation on
     * that per-flush hot path, so the common valid form compares as two primitive longs.
     * Anything non-standard falls back to the BigInteger parser (same verdict semantics).
     */
    private static int comparePgLsnFast(String x, String y) {
        int xSlash = x.indexOf('/');
        int ySlash = y.indexOf('/');
        if (!validPgLsnSlice(x, xSlash) || !validPgLsnSlice(y, ySlash)) {
            return NO_LSN_VERDICT;
        }
        long xHigh = parseHexLsnPart(x, 0, xSlash);
        long xLow = parseHexLsnPart(x, xSlash + 1, x.length());
        long yHigh = parseHexLsnPart(y, 0, ySlash);
        long yLow = parseHexLsnPart(y, ySlash + 1, y.length());
        if (xHigh < 0 || xLow < 0 || yHigh < 0 || yLow < 0) {
            return NO_LSN_VERDICT;
        }
        int cmp = Long.compare(xHigh, yHigh);
        return cmp != 0 ? cmp : Long.compare(xLow, yLow);
    }

    private static boolean validPgLsnSlice(String s, int slash) {
        return slash > 0 && slash < s.length() - 1 && s.indexOf('/', slash + 1) < 0;
    }

    /** Parses one hex segment (PG LSN high/low is uint32); -1 means invalid/too long. */
    private static long parseHexLsnPart(String s, int from, int to) {
        int length = to - from;
        if (length <= 0 || length > 8) {
            return -1L;
        }
        long value = 0L;
        for (int i = from; i < to; i++) {
            char c = s.charAt(i);
            int digit;
            if (c >= '0' && c <= '9') {
                digit = c - '0';
            } else if (c >= 'a' && c <= 'f') {
                digit = c - 'a' + 10;
            } else if (c >= 'A' && c <= 'F') {
                digit = c - 'A' + 10;
            } else {
                return -1L;
            }
            value = (value << 4) | digit;
        }
        return value;
    }

    /** {@code high/low} hex segments → [high, low], or null when the text isn't one. */
    private static BigInteger[] parsePgLsn(String s) {
        int slash = s.indexOf('/');
        if (slash <= 0 || slash == s.length() - 1 || s.indexOf('/', slash + 1) >= 0) {
            return null;
        }
        String high = s.substring(0, slash);
        String low = s.substring(slash + 1);
        if (!isHexDigits(high) || !isHexDigits(low)) {
            return null;
        }
        return new BigInteger[]{new BigInteger(high, 16), new BigInteger(low, 16)};
    }

    private static boolean isHexLiteral(String s) {
        return s.length() > 2 && (s.startsWith("0x") || s.startsWith("0X"))
                && isHexDigits(s.substring(2));
    }

    private static boolean isHexDigits(String s) {
        if (s.isEmpty()) {
            return false;
        }
        for (int i = 0; i < s.length(); i++) {
            char c = s.charAt(i);
            if (!((c >= '0' && c <= '9') || (c >= 'a' && c <= 'f') || (c >= 'A' && c <= 'F'))) {
                return false;
            }
        }
        return true;
    }

    private static final Pattern TRAILING_NUMBER = Pattern.compile("(\\d+)$");

    /** Trailing digit run of a binlog file name ("mysql-bin.000007" → 7), or null. */
    private static Long trailingNumber(String fileName) {
        if (fileName == null) {
            return null;
        }
        Matcher m = TRAILING_NUMBER.matcher(fileName);
        if (!m.find()) {
            return null;
        }
        try {
            return Long.parseLong(m.group(1));
        } catch (NumberFormatException e) {
            return null; // absurdly long digit run — undecidable
        }
    }

    /**
     * The newest committed position of one project that has not reached the database yet.
     * Guarded by its own monitor so a slow write for one project never blocks another.
     */
    private static final class Pending {

        private String file;
        private Long pos;
        private String gtidSet;
        private Long scn;
        private String lsn;
        private final Map<String, String> layouts = new LinkedHashMap<>();
        private boolean replaceLayouts;
        private boolean dirty;
        private boolean seeded;
        private boolean seedUnavailable;
        private boolean seedWarned;
        private long nextSeedAttemptAt;
        private boolean discarded;
        private long persistedAt;
        private boolean lsnRewindWarned;
        private long lsnRewindAt;
        private long lsnRewindSuppressed;

        private Pending(long now) {
            this.persistedAt = now;
        }

        private void seedFrom(CdcPosition row) {
            file = row.getBinlogFile();
            pos = row.getBinlogPos();
            gtidSet = row.getGtidSet();
            scn = row.getScn();
            lsn = row.getLsn();
            seeded = true;
        }

        private void recordLayouts(Map<String, String> signatures, boolean replace) {
            if (replace) {
                replaceLayouts = true;
                layouts.clear();
            }
            if (signatures != null && !signatures.isEmpty()) {
                layouts.putAll(signatures);
            }
        }

        /** The buffered values applied over the stored row; readers see the newest position. */
        private CdcPosition overlay(CdcPosition stored) {
            CdcPosition copy = new CdcPosition();
            copy.setId(stored.getId());
            copy.setProjectId(stored.getProjectId());
            copy.setServerId(stored.getServerId());
            copy.setProjectionSignature(stored.getProjectionSignature());
            copy.setBaselineDone(stored.isBaselineDone());
            copy.setBaselineTables(stored.getBaselineTables());
            copy.setBaselineTableAnchors(stored.getBaselineTableAnchors());
            copy.setExternalBaselineTables(stored.getExternalBaselineTables());
            copy.setExternalBaselineVerifyStatus(stored.getExternalBaselineVerifyStatus());
            copy.setExternalBaselineVerifiedAt(stored.getExternalBaselineVerifiedAt());
            copy.setExternalBaselineVerifyIssues(stored.getExternalBaselineVerifyIssues());
            copy.setExternalBaselineVerifyDetails(stored.getExternalBaselineVerifyDetails());
            copy.setResumeFloorScn(stored.getResumeFloorScn());
            copy.setUpdatedAt(stored.getUpdatedAt());
            copy.setOptVersion(stored.getOptVersion());
            copy.setBinlogFile(file != null ? file : stored.getBinlogFile());
            copy.setBinlogPos(pos != null ? pos : stored.getBinlogPos());
            copy.setGtidSet(gtidSet != null ? gtidSet : stored.getGtidSet());
            copy.setScn(scn != null ? scn : stored.getScn());
            copy.setLsn(lsn != null ? lsn : stored.getLsn());
            copy.setPgSlotName(stored.getPgSlotName());
            copy.setPgPublicationName(stored.getPgPublicationName());
            copy.setPgSourceIdentity(stored.getPgSourceIdentity());
            if (replaceLayouts || !layouts.isEmpty()) {
                Map<String, String> merged = replaceLayouts
                        ? new LinkedHashMap<>()
                        : decodeLayoutSignatures(stored.getSchemaSignatures());
                merged.putAll(layouts);
                copy.setSchemaSignatures(encodeLayoutSignatures(merged));
            } else {
                copy.setSchemaSignatures(stored.getSchemaSignatures());
            }
            return copy;
        }

        /** {@code row} is the entity just written (or read when the row vanished). */
        private void afterPersist(CdcPosition row, long now) {
            dirty = false;
            layouts.clear();
            replaceLayouts = false;
            persistedAt = now;
            if (row == null) {
                seeded = false;         // the next advance re-reads the row
            } else {
                seedFrom(row);
            }
        }

        private String describeTarget() {
            if (file != null) {
                return file + ":" + pos;
            }
            if (scn != null) {
                return "SCN " + scn;
            }
            if (lsn != null) {
                return "LSN " + lsn;
            }
            return "unknown position";
        }
    }

    private static boolean isAllTablesWildcard(java.util.Collection<String> tables) {
        if (tables == null || tables.size() != 1) {
            return false;
        }
        String only = tables.iterator().next();
        return only != null
                && com.qqmu.jync.model.CdcPosition.EXTERNAL_ALL_TABLES.equals(only.trim());
    }
}
