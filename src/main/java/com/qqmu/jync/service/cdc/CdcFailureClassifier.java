package com.qqmu.jync.service.cdc;

import java.util.Locale;

import lombok.extern.slf4j.Slf4j;

/**
 * Classifies CDC stream failures across all four engines (MySQL binlog, Oracle
 * LogMiner, PG logical replication, SQL Server CDC) into "retry makes sense"
 * ({@code TRANSIENT} — back off and reconnect) vs "retry is pointless, a human must
 * act" (everything else — the consumer parks the project in ERROR): {@code PURGED} =
 * re-baseline from a fresh snapshot, {@code SERVER_ID_CONFLICT} = fix the id offset,
 * {@code AUTH_FAILURE} = fix credentials or grants, {@code SCHEMA_CONFLICT} = settle
 * the in-flight DDL (P2-13: previously mislabeled AUTH_FAILURE), {@code XA_ORDERING} =
 * the source interleaves XA branches in a way binlog capture cannot replay safely —
 * switch the project to polling or serialize the source's branches, {@code SCHEMA_DRIFT} =
 * MySQL row images no longer line up with the catalog — re-baseline.
 */
@Slf4j
public final class CdcFailureClassifier {

    public enum Kind {
        PURGED, SERVER_ID_CONFLICT, AUTH_FAILURE, SCHEMA_CONFLICT, XA_ORDERING,
        /**
         * MySQL binlog only: the row images this stream must decode were written with a
         * column layout the consumer no longer has (a DDL ran after the resume position).
         * Reconnecting replays the same images against the same wrong layout, so the project
         * parks; the remedy is the one-click re-baseline.
         */
        SCHEMA_DRIFT,
        TRANSACTION_TOO_LARGE,
        /**
         * YStream only (v1.9.0): a source-side wall — chunked LOB rows, the 32-service
         * budget, missing table-level supplemental logging, a resume position outside the
         * retained log, or a service replaced outside Jync. Reconnecting meets the same
         * wall, so the project is parked for a human.
         */
        YSTREAM_BLOCKED,
        /**
         * The target table a row event must be applied to is gone (dropped while the
         * project ran). Reconnecting replays the same transaction against the same absent
         * table forever, so it must never fall through as TRANSIENT. The consumer recreates
         * that one table and reloads it when targeted repair is enabled; otherwise, or once
         * the attempt cap is reached, the project parks with an actionable message.
         */
        TARGET_TABLE_MISSING,
        TRANSIENT
    }

    private CdcFailureClassifier() { }

    /** True when reconnecting is the correct response and the project must not be parked. */
    public static boolean isTransient(Throwable t) {
        return classify(t) == Kind.TRANSIENT;
    }

    public static Kind classify(Throwable t) {
        // The target-missing sentinel wins over every cause: its underlying SQLException
        // can itself be ORA-00942 ("table or view does not exist"), which is a missing
        // TARGET table to repair, not a source grant problem.
        if (hasTargetTableMissingCause(t)) {
            return Kind.TARGET_TABLE_MISSING;
        }
        // A deterministic oversized packet/row can be wrapped by the driver in a
        // connection-exception type (CommunicationsException / SQLState 08S01). Check it
        // before the connectivity short-circuit or the project hot-loops replay forever.
        if (hasOversizePacketCause(t)) {
            return Kind.TRANSACTION_TOO_LARGE;
        }
        // Transient connection loss / Oracle snapshot-too-old must win over our own wrapper
        // wording: a dropped source connection during ADD_LOGFILE or V$TRANSACTION has a
        // generic "LogMiner cannot ..." wrapper that would otherwise park as PURGED/AUTH.
        if (isTargetConnectivity(t) || hasTransientOracleFailure(t)) {
            return Kind.TRANSIENT;
        }
        // Authentication/permission causes are checked before any outer wrapper. LogMiner's
        // ADD_LOGFILE wrapper says "LogMiner cannot add archive file" for every failure; a
        // missing EXECUTE grant (ORA-01031) would otherwise be parked as an archive purge and
        // the operator told to rebuild a baseline that cannot fix the grant.
        if (hasAuthenticationCause(t)) {
            return Kind.AUTH_FAILURE;
        }
        // ORA-00942 is ambiguous (missing object or missing dictionary-view grant): never
        // classify as a definite credential failure or let an archive wrapper turn it into
        // PURGED; park with SCHEMA_CONFLICT so the raw Oracle error and object/grant check stay.
        if (hasOra00942Cause(t)) {
            return Kind.SCHEMA_CONFLICT;
        }
        for (Throwable c = t; c != null; c = c.getCause() == c ? null : c.getCause()) {
            String message = c.getMessage() == null
                    ? "" : c.getMessage().toLowerCase(Locale.ROOT);
            String typeName = c.getClass().getName().toLowerCase(Locale.ROOT);
            // Checked first: the sentinel is unambiguous, and a "missing table" wording must
            // never be mistaken for a transient disconnect. Matched on the message so a
            // driver wrapping the exception still classifies.
            if (message.contains(CdcTargetTableMissingException.PREFIX.toLowerCase(Locale.ROOT))) {
                return Kind.TARGET_TABLE_MISSING;
            }
            if (message.contains("error.mq.rocketmq.topic.toolong")
                    || message.contains("error.mq.rocketmq.topic.invalid")
                    || message.contains("error.kafka.topic.toolong")
                    || message.contains("error.kafka.topic.invalid")) {
                // A concrete topic that overflows or uses an illegal character only fails at
                // publish time; retrying the same transaction cannot fix the template/table
                // name, so park instead of backing off forever.
                return Kind.SCHEMA_CONFLICT;
            }
            if (message.contains("cdc truncate not supported")) {
                // A TRUNCATE event for a target kind that cannot mirror it (MQ/cache). Every
                // replay carries the same event, so backoff would never converge; park with
                // the actionable message instead.
                return Kind.SCHEMA_CONFLICT;
            }
            if (message.contains("logminer cannot add archive file")
                    // DM START_LOGMNR wrapper: the archived files accepted by ADD_LOGFILE do
                    // not cover the requested SCN chain (purged/missing/gap). DM's own error
                    // is numeric/Chinese, so match our wrapper explicitly instead of relying
                    // on Oracle's ORA-01291 text.
                    || message.contains("dm logminer cannot start mining at scn")
                    || message.contains("archive chain gap between the resume point")) {
                // Our ADD_LOGFILE/START_LOGMNR wrapper names the exact path/SCN; no retry
                // can make a missing archive appear. Park with the source-archive verdict.
                return Kind.PURGED;
            }
            if (message.contains("could not find first log file name in binary log index file")
                    || message.contains("master has purged binary logs")
                    || message.contains("errno: 1236")
                    // MySQL 8.0 GTID-resume wording (ruling R3a): the 8.0.46 server rejects
                    // a replica whose GTID set needs purged logs with "Cannot replicate
                    // because the source purged required binary logs. Replicate the missing
                    // transactions from elsewhere, ..." — neither fragment matched before,
                    // so the fatal purge parked as TRANSIENT and hot-looped the reconnect.
                    || message.contains("purged required binary logs")
                    || message.contains("missing transactions")
                    // MySQL 1236: resumed file/position is beyond the source binlog size
                    // (binlog reset/restored/truncated while stopped), or the source on the
                    // other side of a failover has fewer executed GTIDs than the persisted
                    // set. Neither can be fixed by reconnecting; re-baseline.
                    || message.contains("start replication from position > file size")
                    || message.contains("replica has more gtids than the source has")
                    // #2: SQL Server — the sentinel SqlServerCdcConsumer throws when
                    // error 22054 hits an ESTABLISHED capture instance (start_lsn at or
                    // below the watermark): the CDC cleanup job purged change rows past
                    // it. Same remedy as the binlog purge — re-baseline from snapshot.
                    || message.contains("sqlserver cdc purge")
                    // PG logical decoding — the mirrored sentinel PgLogicalCdcConsumer
                    // throws when the slot is gone but a committed position exists (see
                    // ensureSlot). The WAL in between is unreachable; re-baseline.
                    || message.contains("pg cdc purge")
                    // PG invalidated a slot it still lists (restart_lsn NULL) because
                    // max_slot_wal_keep_size/disk pressure discarded its WAL, or a failover
                    // restored the catalogue without the WAL. The peek error below is the
                    // same dead end; retrying only hot-loops.
                    || message.contains("can no longer get changes from replication slot")
                    || message.contains("has never previously reserved wal, or has been invalidated")) {
                return Kind.PURGED;
            }
            if (message.contains("without a recorded scn anchor")
                    || message.contains("slot-prefix") || message.contains("slot prefix")
                    // PG configuration walls a reconnect cannot repair: an existing slot
                    // fixed to another output plugin, a slot name that exists in another
                    // database (slot names are cluster-wide), or a plugin that the actual
                    // server/product cannot host. Retrying repeats the same failure forever.
                    || message.contains("was created with plugin '")
                    || message.contains("switch the slot plugin")
                    || message.contains("does not belong to the current database")
                    || message.contains("pgoutput cdc is only supported")
                    || message.contains("pgoutput is only available on native postgresql")
                    || message.contains("syslogical_output is only available")
                    || message.contains("syslogical_output requires the pg_lsn")
                    || message.contains("binary logical decoding needs at least one selected table")
                    || message.contains("binary logical decoding needs a publication")
                    // PG/Kingbase logical decoding then the table's replica identity cannot
                    // carry an UPDATE/DELETE's old key: the walsender rejects the transaction
                    // at the same WAL position on every reconnect. Park until a human adds a
                    // primary key or sets REPLICA IDENTITY DEFAULT/FULL.
                    || message.contains("does not have a replica identity and publishes")
                    || (message.contains("replica identity")
                            && (message.contains("cannot update table")
                                || message.contains("cannot delete from table")))
                    // Output plugin library missing on the source (for example test_decoding
                    // is a contrib module): a reconnect cannot install it.
                    || message.contains("could not access file")
                    || message.contains("unknown output plugin")
                    // MySQL GTID mode flipped after the baseline (AUTO_POSITION=1 on a
                    // non-GTID source, or a GTID transaction on a GTID_MODE=OFF source).
                    || message.contains("cannot replicate anonymous transaction when auto_position = 1")
                    || message.contains("cannot replicate gtid-transaction when @@global.gtid_mode = off")
                    // MySQL compressed binlog payloads Jync cannot decode: the event sits
                    // at the same position forever, so reconnecting replays the same wall.
                    // The source must disable binlog_transaction_compression or Jync must
                    // be upgraded; parking names that remedy instead of hot-looping.
                    || message.contains("unsupported binlog transaction compression type")
                    || message.contains("compressed binlog transaction payload")
                    || message.contains("compressed binlog transaction has no end")
                    || message.contains("nested compressed binlog transaction")
                    // The source is configured with MINIMAL/NOBLOB row images; every
                    // UPDATE/DELETE is unapplicable at the same position. Docs promise a
                    // park, not an endless reconnect.
                    || message.contains("binlog_row_image must be full")
                    || message.contains("cdc table-id binding cache evicted")) {
                // Configuration/state that a reconnect cannot repair; park for a human.
                return Kind.SCHEMA_CONFLICT;
            }
            if (message.contains("same server_id") || message.contains("same server_uuid")
                    || message.contains("a slave with the same server")) {
                return Kind.SERVER_ID_CONFLICT;
            }
            if (typeName.contains("authenticationexception") || message.contains("access denied")) {
                return Kind.AUTH_FAILURE;
            }
            // Oracle LogMiner ORA codes (v1.6.0). Scanned after the binlog checks so the
            // MySQL path is byte-for-byte unchanged; an ORA- prefix is unambiguous to Oracle.
            if (message.contains("ora-01291")          // missing logfile
                    || message.contains("ora-00310")    // archived log sequence mismatch
                    || message.contains("ora-00308")    // cannot open archived log
                    || message.contains("ora-01284")    // ADD_LOGFILE: file cannot be opened
                    || message.contains("ora-00313")    // open failed for log member
                    || message.contains("ora-00312")    // companion text of 00313
                    // P2-5: DBMS_LOGMNR.START_LOG_MNR raises ORA-01403 "no data found"
                    // when NO redo covers the requested SCN range — the logs were
                    // recycled. Retry re-asks the same empty range forever; the remedy
                    // is the PURGED one: re-baseline from a fresh snapshot.
                    || message.contains("ora-01403")
                    // LogMinerSession's own wrappers for the same condition, thrown before
                    // START_LOGMNR (so no ORA code is attached): no archived/online redo
                    // covers the resume SCN, or the archive chain no longer covers the
                    // baseline anchor. Retrying repeats the same empty range forever.
                    || message.contains("no archived or online redo logs cover scn")
                    || message.contains("no archived log or current redo covers the")
                    || message.contains("the archive stream was purged while the baseline ran")
                    || message.contains("logminer purge")) {
                return Kind.PURGED;
            }
            if (message.contains("ora-01031")        // insufficient privileges
                    // ORA-01017 (invalid username/password), ORA-28000 (account locked) and
                    // ORA-28001 (password expired): the driver reports these with SQLState
                    // 72000, so the 28* check below never sees them. Left unmatched they
                    // classify as TRANSIENT and the consumer reconnect-backoffs forever
                    // without parking — the same hot loop as MySQL "access denied".
                    || message.contains("ora-01017")
                    || message.contains("ora-28000")
                    || message.contains("ora-28001")
                    // ORA-65040: wrong container — mining session started in CDB$ROOT but
                    // executing against a PDB, or vice versa. Retrying with the same
                    // connection will never succeed; park it for the user to fix the
                    // connection config.
                    || message.contains("ora-65040")) {
                return Kind.AUTH_FAILURE;
            }
            // P2-13: ORA-01466 "unable to read data — table definition has changed" —
            // a DDL is mid-flight against the dictionary the mining session reads, and
            // retrying hot-loops on the same conflict until it settles. It is not an
            // auth problem: parking it under AUTH_FAILURE sent the DBA hunting
            // credentials. It gets its own kind.
            if (message.contains("ora-01466")) {
                return Kind.SCHEMA_CONFLICT;
            }
            // Source-side XA ordering Jync cannot replay safely (only serial two-phase
            // branches are supported): reconnecting replays the same stream and hits the
            // same condition, so backoff would hot-loop forever. Park it for a human —
            // the remedy is switching the project to polling or serializing the source's
            // XA branches, neither of which a retry can do.
            if (message.contains("unsupported xa transaction ordering")) {
                return Kind.XA_ORDERING;
            }
            // Fan-out MySQL capture repeated-handler strike-out: the stream itself (or its
            // target publisher) cannot make progress on replay, so supervision must not
            // restart it forever under a TRANSIENT verdict.
            if (message.contains("deserialization_strike_out")
                    || message.contains("fanout_strike_out")) {
                return Kind.SCHEMA_CONFLICT;
            }
            // A binlog row image whose layout no longer matches the catalog: retrying replays
            // the same positional images into the same wrong columns. A human must re-baseline.
            if (message.contains("cdc schema drift")
                    // Partial JSON row images cannot be merged by this decoder; the next
                    // XID would advance past a change that was never applied.
                    || message.contains("cdc partial json row event")) {
                return Kind.SCHEMA_DRIFT;
            }
            // A transaction that exceeds the configured buffer cap: replaying it would
            // buffer the same rows again (previously until the heap died), so backoff
            // cannot help. Park it with a verdict naming the limits and the remedies.
            if (message.contains("cdc transaction exceeds the configured buffer limit")
                    || message.contains("spill-max-bytes")
                    || message.contains("kafka event cannot encode")
                    || message.contains("max_allowed_packet")
                    || message.contains("packet bigger than")
                    || message.contains("packet for query is too large")
                    || typeName.contains("packettoolargeexception")
                    || typeName.contains("recordtoolargeexception")
                    // RocketMQ words its broker-side ceiling differently (MQClientException
                    // "the message size over max value"); without this the single-target CDC
                    // path would reconnect forever on a row that can never fit. Tightened to
                    // RocketMQ's wording (or its exception type) so an unrelated "size over
                    // max" wording elsewhere never parks a project.
                    || message.contains("message size over max")
                    || (message.contains("size over max")
                            && typeName.contains("mqclientexception"))) {
                // A record Jync cannot encode, or one above the broker/producer message ceiling,
                // fails identically on every retry. Re-baselining forever would only republish
                // the rows before it; park the project with the actionable message.
                return Kind.TRANSACTION_TOO_LARGE;
            }
            // v1.9.0 YStream: the consumer/lifecycle mark every "retrying meets the same
            // wall" condition with YStreamFatalException's fixed prefix. Matched on the
            // message (not the type) so a driver wrapping the exception still classifies.
            if (message.contains("ystream cdc blocked")) {
                return Kind.YSTREAM_BLOCKED;
            }
            // P2-5: ORA-01555 (snapshot too old — the undo backing the consistent read
            // was overwritten under load; a fresh mining session gets a fresh snapshot)
            // and ORA-00060 (deadlock detected) stay on the TRANSIENT fall-through by
            // DESIGN: backoff-retry is the correct remedy for both. Deliberately not
            // matched anywhere here, so nobody "helps" by parking them later.

            // —— PG / SQL Server (P1-2). SQLSTATE first: class 28 is the standard
            // invalid_authorization on BOTH vendors (PG 28P01 password / 28000, SQL
            // Server 18456 login failed); 42501 is PG insufficient_privilege.
            // Deliberately NOT matched: 53300 too_many_connections, 57P03
            // cannot_connect_now — those are resource exhaustion where backoff-retry
            // is exactly right, so they fall through to TRANSIENT.
            if (c instanceof java.sql.SQLException) {
                String state = ((java.sql.SQLException) c).getSQLState();
                if (state != null) {
                    String upperState = state.toUpperCase(Locale.ROOT);
                    if (upperState.startsWith("28") || upperState.equals("42501")) {
                        return Kind.AUTH_FAILURE;
                    }
                }
            }
            if (message.contains("password authentication failed")
                    || message.contains("no pg_hba.conf entry")
                    // SQL Server wording (18456 / 229 / 230) — SQLState survives most
                    // wrappers, but message matching covers the ones that drop it:
                    || message.contains("login failed for user")
                    || message.contains("permission was denied")
                    || message.contains("logminer cannot read open transactions")
                    // PG slot exhaustion: retrying can never succeed; a human must
                    // drop unused slots (P1-9's quota check catches this earlier).
                    || message.contains("maximum number of logical replication slots")
                    || message.contains("number of requested standby slots exceeds")
                    || message.contains("max_replication_slots")) {
                return Kind.AUTH_FAILURE;
            }
        }
        return Kind.TRANSIENT;
    }

    /** Deterministic packet/record too large, even when wrapped in a connection exception. */
    private static boolean hasOversizePacketCause(Throwable t) {
        for (Throwable c = t; c != null; c = c.getCause() == c ? null : c.getCause()) {
            String typeName = c.getClass().getName().toLowerCase(Locale.ROOT);
            if (typeName.contains("packettoolargeexception")
                    || typeName.contains("recordtoolargeexception")) {
                return true;
            }
            if (c instanceof java.sql.SQLException sql) {
                for (java.sql.SQLException link = sql; link != null;
                     link = link.getNextException() == link ? null : link.getNextException()) {
                    if (link.getErrorCode() == 1153) {
                        return true;
                    }
                    String linkMessage = link.getMessage();
                    if (linkMessage != null) {
                        String low = linkMessage.toLowerCase(Locale.ROOT);
                        if (low.contains("packet bigger than")
                                || low.contains("max_allowed_packet")
                                || low.contains("packet for query is too large")
                                || low.contains("message size over max")
                                || (low.contains("size over max")
                                    && typeName.contains("mqclientexception"))) {
                            return true;
                        }
                    }
                }
            }
            String message = c.getMessage();
            if (message != null) {
                String low = message.toLowerCase(Locale.ROOT);
                if (low.contains("packet bigger than")
                        || low.contains("max_allowed_packet")
                        || low.contains("packet for query is too large")
                        || low.contains("message size over max")
                        || (low.contains("size over max")
                            && typeName.contains("mqclientexception"))) {
                    return true;
                }
            }
        }
        return false;
    }

    private static boolean hasOra00942Cause(Throwable t) {
        for (Throwable c = t; c != null; c = c.getCause() == c ? null : c.getCause()) {
            String message = c.getMessage();
            if (message != null && message.toLowerCase(Locale.ROOT).contains("ora-00942")) {
                return true;
            }
        }
        return false;
    }

    /** Oracle codes whose remedy is a reconnect/session retry, never a permanent park. */
    private static boolean hasTransientOracleFailure(Throwable t) {
        for (Throwable c = t; c != null; c = c.getCause() == c ? null : c.getCause()) {
            String message = c.getMessage() == null
                    ? "" : c.getMessage().toLowerCase(Locale.ROOT);
            if (message.contains("ora-01555") || message.contains("ora-00060")
                    || message.contains("ora-01013") || message.contains("ora-03113")
                    || message.contains("ora-03114") || message.contains("ora-03135")
                    || message.contains("ora-12541") || message.contains("ora-12571")
                    || message.contains("ora-12514")) {
                return true;
            }
        }
        return false;
    }

    private static boolean hasTargetTableMissingCause(Throwable t) {
        String marker = CdcTargetTableMissingException.PREFIX.toLowerCase(Locale.ROOT);
        for (Throwable c = t; c != null; c = c.getCause() == c ? null : c.getCause()) {
            String message = c.getMessage() == null
                    ? "" : c.getMessage().toLowerCase(Locale.ROOT);
            if (message.contains(marker)) {
                return true;
            }
        }
        return false;
    }

    /** Definite credential/grant failures anywhere in the cause chain. */
    private static boolean hasAuthenticationCause(Throwable t) {
        for (Throwable c = t; c != null; c = c.getCause() == c ? null : c.getCause()) {
            String message = c.getMessage() == null
                    ? "" : c.getMessage().toLowerCase(Locale.ROOT);
            if (message.contains("ora-01031")
                    || message.contains("ora-01017")
                    || message.contains("ora-28000")
                    || message.contains("ora-28001")
                    || message.contains("ora-65040")
                    || message.contains("access denied")
                    || message.contains("login failed for user")
                    || message.contains("permission was denied")
                    || c.getClass().getName().toLowerCase(Locale.ROOT)
                            .contains("authenticationexception")) {
                return true;
            }
            if (c instanceof java.sql.SQLException sql) {
                String state = sql.getSQLState();
                if (state != null) {
                    String upper = state.toUpperCase(Locale.ROOT);
                    if (upper.startsWith("28") || upper.equals("42501")) {
                        return true;
                    }
                }
            }
        }
        return false;
    }

    /**
     * Adds the numbers a PURGED report needs to be actionable: the SCN the consumer was
     * resuming from, the actual mining floor when an open transaction/resume floor widened
     * it, and the oldest SCN from which the source still has continuous redo. The raw
     * Oracle text ("ORA-01291: missing logfile") names none of them, so an operator cannot
     * tell whether the gap is minutes or days wide, whether retention is too short, or
     * whether a long transaction's start archive is the missing one.
     *
     * <p>Pure formatting: the caller probes the source (best effort) and passes nulls when
     * it could not read a value, so the wording never depends on a live database here.
     */
    public static String withPurgeHint(String detail, Long anchorScn, Long oldestMineableScn) {
        return withPurgeHint(detail, anchorScn, null, oldestMineableScn);
    }

    public static String withPurgeHint(String detail, Long anchorScn, Long miningStartScn,
                                       Long oldestMineableScn) {
        if (anchorScn == null && miningStartScn == null && oldestMineableScn == null) {
            return detail;
        }
        StringBuilder text = new StringBuilder(detail)
                .append(" [resume SCN ").append(anchorScn == null ? "unknown" : anchorScn);
        boolean floorBeforeResume = miningStartScn != null && anchorScn != null
                && miningStartScn < anchorScn;
        if (floorBeforeResume) {
            text.append("; mining start SCN ").append(miningStartScn)
                    .append(" (open transaction/resume floor)");
        }
        if (oldestMineableScn != null) {
            text.append("; oldest continuous redo starts at SCN ")
                    .append(oldestMineableScn);
        }
        if (oldestMineableScn == null) {
            text.append("; the logs covering the resume point are gone, so retrying cannot")
                    .append(" work — rebuild the baseline from a fresh snapshot, and raise the")
                    .append(" source's archive retention first if the full load outlasted it]");
            return text.toString();
        }
        if (anchorScn != null && oldestMineableScn > anchorScn) {
            // The resume SCN itself is older than everything the source can still mine:
            // retention is too short or the needed archives were all removed.
            text.append("; the logs covering the resume point are gone, so retrying cannot")
                    .append(" work — rebuild the baseline from a fresh snapshot, and raise the")
                    .append(" source's archive retention first if the full load outlasted it]");
        } else if (floorBeforeResume && oldestMineableScn > miningStartScn) {
            // The resume SCN may still be covered, but the open transaction/resume floor
            // predates the retained chain: its earlier DML cannot be mined safely.
            text.append("; the redo covering the open-transaction/resume floor is gone, so")
                    .append(" that transaction's earlier DML cannot be mined safely. Check")
                    .append(" RMAN retention and V$ARCHIVED_LOG continuity; retrying cannot")
                    .append(" work — rebuild the baseline from a fresh snapshot after restoring")
                    .append(" the missing logs]");
        } else {
            text.append("; a log file needed between the mining start and now is missing")
                    .append(" (archive gap, a deleted file, another thread, or a resetlogs")
                    .append(" incarnation). Check V$ARCHIVED_LOG continuity and the archive")
                    .append(" destinations; retrying cannot work, so rebuild the baseline")
                    .append(" from a fresh snapshot after restoring the missing logs]");
        }
        return text.toString();
    }

    /**
     * Connectivity loss to an endpoint (process down, refused, link failure): the failure
     * mode a target outage produces. Callers use it to keep outages out of strike-out
     * budgets — a closed door retried with backoff self-heals, while counting it would park
     * the project through the outage and keep it parked after recovery. Matched on the
     * cause chain so a driver wrapping the socket error still counts.
     */
    public static boolean isTargetConnectivity(Throwable failure) {
        for (Throwable c = failure; c != null; c = c.getCause() == c ? null : c.getCause()) {
            if (c instanceof java.net.ConnectException
                    || c instanceof java.sql.SQLTransientConnectionException
                    || c instanceof java.sql.SQLNonTransientConnectionException
                    || c instanceof java.sql.SQLRecoverableException
                    || c.getClass().getName().endsWith("CommunicationsException")) {
                return true;
            }
            if (c instanceof java.sql.SQLException sql) {
                // MySQL 1153 max_allowed_packet arrives with SQLState 08S01 but is a
                // deterministic oversized row/batch error, not a connectivity outage.
                if (sql.getErrorCode() != 1153
                        && !c.getClass().getName().contains("PacketTooBigException")) {
                    // SQLState class 08 is "connection exception" in every JDBC driver
                    // (PostgreSQL 08006, SQL Server 08S01, ...). Drivers report a mid-write
                    // socket drop this way without wrapping it in a connection exception
                    // subclass; letting it count as an apply strike parked the project
                    // through an outage that would have healed on reconnect.
                    String state = sql.getSQLState();
                    if (state != null && state.startsWith("08")) {
                        return true;
                    }
                }
            }
            String message = c.getMessage();
            if (message != null) {
                String low = message.toLowerCase(java.util.Locale.ROOT);
                if (low.contains("connection refused")
                        || low.contains("communications link failure")
                        // The database or pool closed the handle under the consumer (idle
                        // wait_timeout, pool recycling, proxy/network reset). The driver then
                        // reports every later operation on its statements as already closed.
                        // A reconnect gets a fresh connection and replays from the last
                        // committed position, so this is an outage to retry — not a
                        // deterministic apply failure to park.
                        || com.qqmu.jync.util.DatabaseConnectionErrors.matches(message)) {
                    return true;
                }
            }
        }
        return false;
    }

    /**
     * Actionable message, capped for storage in sync_task.last_sync_result and UI display.
     * Keeps an outer wrapper's context (archive path, SCN, YStream remedy) instead of
     * throwing it away in favour of the deepest driver exception; the root text is appended
     * only when the wrapper did not already include it.
     */
    public static String describe(Throwable t) {
        Throwable root = t;
        while (root.getCause() != null && root.getCause() != root) {
            root = root.getCause();
        }
        String rootMessage = root.getMessage() != null ? root.getMessage()
                : root.getClass().getName();
        String outer = t.getMessage();
        String message = rootMessage;
        if (outer != null && !outer.isBlank() && !outer.equals(rootMessage)) {
            message = outer.contains(rootMessage) ? outer : outer + " — " + rootMessage;
        }
        String trimmed = message.length() > 500 ? message.substring(0, 500) + "…" : message;
        // The classifier has no target product to hand; the hint names GaussDB conditionally.
        return trimmed + com.qqmu.jync.util.JdbcErrorAdvice.hintFor(trimmed, null);
    }
}
