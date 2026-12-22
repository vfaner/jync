package com.qqmu.jync.service;

import com.qqmu.jync.util.DatabaseConnectionErrors;
import com.qqmu.jync.util.DbErrorHints;
import com.qqmu.jync.util.ErrorAdviceSuffixes;
import com.qqmu.jync.util.UniqueConflictMessages;

import java.util.Locale;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

import org.springframework.context.MessageSource;
import org.springframework.context.i18n.LocaleContextHolder;
import org.springframework.stereotype.Component;

/**
 * Renders a change-log entry's stored 详情 in the page's language.
 *
 * <p>{@code change_log.details} is the sentence its writer built when the event happened, in
 * English: the column therefore stayed English while every other column followed the UI
 * language toggle. Rewriting the 46 writers to store keys would need a migration for the
 * historical rows and would change the duplicate-failure dedupe key. Matching the known shapes
 * back onto keys at render time leaves the stored data alone: old entries translate too, a
 * language switch applies immediately, and an unrecognized sentence — a driver's own message,
 * for instance — is returned exactly as the database said it, never half-translated.
 *
 * <p>Display only: nothing here feeds a decision, a comparison or the dedupe key.
 */
// The name is explicit because the templates look the bean up as
// {@code @changeLogDetailsLocalizer}: a component-scan slice and a test's @Import name the
// same class differently, and the template must not depend on which one loaded it.
@Component("changeLogDetailsLocalizer")
public class ChangeLogDetailsLocalizer {

    /** Returned by {@link #get} for a key a bundle does not define. */
    private static final String MISSING = "\u0000missing\u0000";

    // DOTALL: the detail is a driver message, which may wrap. Without it a wrapped cause fell
    // through untranslated.
    private static final Pattern CONSUMER_START_FAILED =
            Pattern.compile("^CDC consumer failed to start: (.+)$", Pattern.DOTALL);
    /** A failed sync cycle summary: FAILED: N error(s) — first-reason (tables). */
    private static final Pattern TASK_FAILED_SUMMARY =
            Pattern.compile("^FAILED: (\\d+) error\\(s\\) — (.*)$", Pattern.DOTALL);
    private static final Pattern CONSUMER_STARTED =
            Pattern.compile("^(\\w+) consumer started$");
    private static final Pattern CONSUMER_STOPPED =
            Pattern.compile("^(\\w+) consumer stopped$");
    private static final Pattern CONSUMER_LEASE_LOST =
            Pattern.compile("^(\\w+) (?:consumer|CDC) stopped: lease lost$");
    private static final Pattern CONSUMER_FAILED =
            Pattern.compile("^(\\w+) consumer failed: (.+)$", Pattern.DOTALL);
    private static final Pattern CDC_WINDOW = Pattern.compile(
            "^CDC window: (\\d+) upserts, (\\d+) deletes(?: \\(through (.+)\\))?$");
    private static final Pattern CDC_TARGET_REPAIRED = Pattern.compile(
            "^cdc target table repair: recreated target table (\\S+) and reloaded it from the"
                    + " source \\((\\d+) row\\(s\\) written\\); the CDC position was left"
                    + " untouched, so replay continues from the same point"
                    + "(?:; closed (\\d+) open skipped-DDL task\\(s\\) as completed by the"
                    + " rebuild)?$");
    private static final Pattern CDC_FLUSH_FAILED =
            Pattern.compile("^CDC transaction flush failed: (.+)$", Pattern.DOTALL);
    private static final String CDC_SCHEMA_MISMATCH = "CDC target is missing a column the source"
            + " has; the column is projected away until the target is aligned";
    private static final String SKIPPED_DDL_MARKER =
            "\nSkipped DDL (not applied to the target):\n";
    private static final Pattern OWN_EXCEPTION =
            Pattern.compile("^com\\.qqmu\\.jync\\.[\\w.$]+: (.*)$", Pattern.DOTALL);
    private static final Pattern CDC_TARGET_MISSING = Pattern.compile(
            "^cdc target table missing: source table (.+?) cannot be applied to target (.+?)"
                    + " because that table does not exist(?: \\(the target reported: (.+)\\))?$",
            Pattern.DOTALL);
    /** The verdict label that starts every row a parked consumer leaves behind. */
    private static final Pattern CDC_PARKED = Pattern.compile(
            "^(PURGED|SERVER_ID_CONFLICT|AUTH_FAILURE|SCHEMA_CONFLICT|XA_ORDERING|SCHEMA_DRIFT"
                    + "|TRANSACTION_TOO_LARGE|YSTREAM_BLOCKED|TARGET_TABLE_MISSING"
                    + "|SCHEMA_MISMATCH_STRIKE_OUT|DESERIALIZATION_STRIKE_OUT|APPLY_STRIKE_OUT"
                    + "|PARSE_STRIKE_OUT): (.+)$", Pattern.DOTALL);
    /** The optional suffix appended by CdcFailureClassifier.withPurgeHint to a PURGED cause. */
    private static final Pattern PURGE_HINT_SUFFIX = Pattern.compile(
            "^(.*?) \\[resume SCN (unknown|\\d+)"
                    + "(?:; mining start SCN (\\d+) \\(open transaction/resume floor\\))?"
                    + "(?:; oldest (?:still-available|continuous) redo starts at SCN (\\d+))?"
                    + "(?:;.*?\\]|\\])$", Pattern.DOTALL);
    private static final Pattern SEQUENCE_ALIGN_SUMMARY = Pattern.compile(
            "^序列对齐：检查 (\\d+) 张表，对齐 (\\d+) 个序列，已一致 (\\d+) 个，跳过 (\\d+) 个，"
                    + "失败 (\\d+) 个(?:；(.*))?$", Pattern.DOTALL);
    private static final Pattern CDC_TARGETED_REPAIR = Pattern.compile(
            "^targeted repair (REPAIRED|FAILED|CAP_REACHED|DISABLED|NOT_APPLICABLE): (.+)$",
            Pattern.DOTALL);
    private static final Pattern REPAIR_CAP_REACHED = Pattern.compile(
            "^the target table was missing in (\\d+) consecutive repair cycles \\(limit (\\d+)\\),"
                    + " so the cause is still present; fix it, then restart the project or"
                    + " re-baseline$");
    private static final Pattern REPAIR_STILL_MISSING = Pattern.compile(
            "^the target still lacks (.+) after the repair cycle$", Pattern.DOTALL);
    private static final Pattern REPAIR_ENUMERATE = Pattern.compile(
            "^could not enumerate the target tables: (.+)$", Pattern.DOTALL);
    /** A targeted baseline loaded tables added to a stopped project's selection. */
    private static final Pattern TARGETED_BASELINE = Pattern.compile(
            "^CDC baseline loaded (\\d+) newly selected table\\(s\\): (.+)$", Pattern.DOTALL);
    private static final Pattern EXTERNAL_ADOPTED = Pattern.compile(
            "^external baseline adopted at (.+)$", Pattern.DOTALL);
    private static final Pattern EXTERNAL_BACKFILLED = Pattern.compile(
            "^external baseline table scope backfilled: (\\d+) table\\(s\\)$", Pattern.DOTALL);
    private static final Pattern LEGACY_EXTERNAL_POSITION = Pattern.compile(
            "^(BINLOG_CDC|LOGMINER_CDC|PG_LOGICAL_CDC|SQLSERVER_CDC|YSTREAM_CDC) (.*)$",
            Pattern.DOTALL);
    private static final Pattern NEW_BASELINE_NO_RESULT = Pattern.compile(
            "^new-table baseline produced no result for (.+)$", Pattern.DOTALL);
    private static final Pattern NEW_BASELINE_DEFERRED = Pattern.compile(
            "^new-table CDC baseline for project (\\d+) was deferred: (.+)$", Pattern.DOTALL);
    private static final Pattern NEW_BASELINE_FAILED = Pattern.compile(
            "^CDC baseline of newly selected table\\(s\\) (.+) failed: (.*)$", Pattern.DOTALL);
    private static final Pattern NEW_BASELINE_PREPARE = Pattern.compile(
            "^cannot prepare newly selected table\\(s\\) (.+) for ([A-Z_]+): (.*)$",
            Pattern.DOTALL);
    /** Jync's own IoTDB validation/read errors (driver messages stay raw). */
    private static final Pattern IOTDB_NULL_TAG = Pattern.compile(
            "^Apache IoTDB table \"(.+?)\" has a NULL TAG in key column \"(.+?)\"; "
                    + "TAG columns form the device identity and cannot be stored as a NULL"
                    + " relational primary key\\. Fix the source data or exclude the table\\.$",
            Pattern.DOTALL);
    private static final Pattern IOTDB_LONG_TAG = Pattern.compile(
            "^Apache IoTDB table \"(.+?)\" has a TAG value of (\\d+) characters in key"
                    + " column \"(.+?)\"; Jync maps TAG key columns to at most (\\d+)"
                    + " characters so the composite primary key fits its target index\\. Shorten"
                    + " the TAG value or exclude the table\\.$", Pattern.DOTALL);
    private static final Pattern IOTDB_PRECISION = Pattern.compile(
            "^Apache IoTDB timestamp_precision=(.+?) is not supported by Jync; only millisecond"
                    + " \\(ms\\) precision is supported\\. Set timestamp_precision=ms in the"
                    + " IoTDB server configuration before syncing\\.$", Pattern.DOTALL);
    private static final String IOTDB_VALIDATION_NO_ROW =
            "Apache IoTDB validation query returned no row";
    /** Migration task last-run summary written by MigrationRunStore / recovery. */
    private static final Pattern MIGRATION_SUMMARY = Pattern.compile(
            "^(SUCCESS|FAILED|CANCELLED) indices=(\\d+)/(\\d+) read=(\\d+) written=(\\d+)"
                    + "(?: message=(.*))?$", Pattern.DOTALL);
    private static final String MIGRATION_INTERRUPTED = "INTERRUPTED";
    private static final Pattern SYNC_SUMMARY_ROWS = Pattern.compile(
            "^DDL=(\\d+), rows \\+(\\d+) ~(\\d+) -(\\d+), tables=(\\d+), (.+?)(?:, skipped=(\\d+))?$",
            Pattern.DOTALL);
    private static final Pattern SYNC_SUMMARY_SKIPPED = Pattern.compile(
            "^No changes, skipped (\\d+) table\\(s\\)$");
    private static final Pattern EXTERNAL_VERIFY_CHECKED = Pattern.compile(
            "^checked (\\d+) table\\(s\\), (\\d+) issue\\(s\\)$");
    private static final Pattern EXTERNAL_VERIFY_SOURCE_META = Pattern.compile(
            "^([^:]+): source metadata unavailable \\((.*)\\)$", Pattern.DOTALL);
    private static final Pattern EXTERNAL_VERIFY_TARGET_META = Pattern.compile(
            "^([^:]+): target metadata unavailable \\((.*)\\)$", Pattern.DOTALL);
    private static final Pattern EXTERNAL_VERIFY_MISSING_SOURCE = Pattern.compile(
            "^([^:]+): source table missing or has no readable columns$");
    private static final Pattern EXTERNAL_VERIFY_MISSING_TARGET = Pattern.compile(
            "^([^:]+): target table (.+) is missing$");
    private static final Pattern EXTERNAL_VERIFY_GENERIC = Pattern.compile(
            "^([^:]+): (.+)$", Pattern.DOTALL);
    private static final Pattern EXTERNAL_VERIFY_FAILED = Pattern.compile(
            "^(?:verification failed|cannot read project configuration"
                    + "|cannot resolve the external baseline table list"
                    + "|cannot open the source/target metadata"
                    + "|metadata verification failed): (.*)$", Pattern.DOTALL);
    private static final Pattern BASELINE_FAILED_WRAPPER = Pattern.compile(
            "^CDC baseline of newly selected tables failed: (.*)$", Pattern.DOTALL);
    private static final Pattern BASELINE_FULL_FAILED = Pattern.compile(
            "^CDC baseline full load failed: (.*)$", Pattern.DOTALL);
    private static final Pattern AUTOSYNC_BASELINE_FAILED = Pattern.compile(
            "^auto-sync baseline did not run for (.+): (.*)$", Pattern.DOTALL);
    private static final Pattern AUTOSYNC_PREPARE_FAILED = Pattern.compile(
            "^auto-sync: cannot prepare the new table\\(s\\) (.+) for LogMiner: (.*)$",
            Pattern.DOTALL);
    private static final Pattern FANOUT_BASELINE_FAILED = Pattern.compile(
            "^Fan-out baseline failed: (.*)$", Pattern.DOTALL);
    private static final Pattern RATIONALE_FULL_COMPARE_ROWS = Pattern.compile(
            "^No cursor column; table has ~(-?\\d+) rows so it is fully compared$");
    private static final Pattern RATIONALE_NONE = Pattern.compile(
            "^No timestamp or numeric key column, and the table is too large \\(~(.+?) rows\\)"
                    + " for full comparison\\. Specify a cursor column in the project settings"
                    + " to enable incremental sync\\.$", Pattern.DOTALL);
    private static final Pattern SKIP_CURSOR_NULL = Pattern.compile(
            "^Cursor column (.+) has no non-NULL value yet; the one-time full load seeded the"
                    + " target, and nothing can be delivered until it does$", Pattern.DOTALL);
    private static final Pattern SKIP_KEYLESS_FULL_LOAD = Pattern.compile(
            "^Recurring full load skipped for keyless table (.+): add a primary key to keep"
                    + " it in sync$", Pattern.DOTALL);
    private static final Pattern SKIP_KEYLESS_CDC_BASELINE = Pattern.compile(
            "^CDC baseline skipped keyless table (.+): the target table (.+) (.+) and CDC"
                    + " cannot address rows without a primary key\\. Empty the target or add"
                    + " a primary key to seed it\\.$", Pattern.DOTALL);
    private static final Pattern PROBE_LOG_BIN = Pattern.compile(
            "^log_bin is (.+?) — binary logging is off$");
    private static final Pattern PROBE_BINLOG_FORMAT = Pattern.compile(
            "^binlog_format is (.+?) — row events need ROW$");
    private static final Pattern PROBE_BINLOG_ROW_IMAGE = Pattern.compile(
            "^binlog_row_image is (.+?) — CDC applies full after-images and needs FULL$");
    private static final Pattern PROBE_PARTIAL_JSON = Pattern.compile(
            "^binlog_row_value_options is (.+?) — partial JSON row events cannot be decoded;"
                    + " set it to ''$");
    private static final Pattern PROBE_BINLOG_STATUS = Pattern.compile(
            "^could not read the binary log position \\(is log_bin enabled\\?\\)$");
    private static final Pattern PROBE_SERVER_ID_ZERO = Pattern.compile(
            "^server_id is (.+?) — replication needs a non-zero id$");
    private static final Pattern PROBE_SERVER_ID_COLLISION = Pattern.compile(
            "^source server_id (\\d+) collides with the id Jync would present \\((\\d+)\\)"
                    + " — change sync\\.cdc\\.server-id-offset$");
    private static final Pattern PROBE_MISSING_GRANTS = Pattern.compile(
            "^missing grant\\(s\\): (.+)$", Pattern.DOTALL);
    private static final Pattern PROBE_BINLOG_RETENTION_SHORT = Pattern.compile(
            "^(binlog_expire_logs_seconds|expire_logs_days)=(\\d+) — keep at least (\\d+)s so"
                    + " an outage window cannot purge the position away$");
    private static final Pattern PROBE_BINLOG_RETENTION_UNKNOWN = Pattern.compile(
            "^could not read binlog_expire_logs_seconds / expire_logs_days$");
    private static final Pattern PROBE_VERSION_TOO_OLD = Pattern.compile(
            "^(.+) — MySQL 5\\.7 or newer required$", Pattern.DOTALL);
    private static final Pattern PROBE_EVENT_FORMAT = Pattern.compile(
            "^(.+) — this product's binlog event format cannot be decoded by the MySQL CDC"
                    + " engine$", Pattern.DOTALL);
    private static final Pattern PROBE_STREAM_UNREADABLE = Pattern.compile(
            "^(.+) — the probe could not read the binlog stream$", Pattern.DOTALL);
    private static final String PROBE_POSITION_UNREADABLE =
            "the binlog position is unreadable, so no stream can be opened";
    private static final Pattern DM_LOGIC_REDO_PARTIAL = Pattern.compile(
            "^RLOG_APPEND_LOGIC=1 — partial updates are supported only for direct JDBC"
                    + " targets; fan-out/MQ/Redis require 2; run CALL"
                    + " SP_SET_PARA_VALUE\\(1,'RLOG_APPEND_LOGIC',2\\); then restart the"
                    + " instance(; LOB: .*)?$");
    private static final Pattern DM_LOGIC_REDO_MUST_TWO = Pattern.compile(
            "^RLOG_APPEND_LOGIC=(.*?) — must be 2; UPDATE redo omits unchanged columns;"
                    + " run CALL SP_SET_PARA_VALUE\\(1,'RLOG_APPEND_LOGIC',2\\); then restart"
                    + " the instance(; LOB: .*)?$");
    private static final Pattern DM_LOB_ADVICE_OK = Pattern.compile(
            "^; LOB: LOGMNR_PARSE_LOB=1, LOB_MAX_INROW_LEN=(\\d+) \\(LOB values up to 8KB"
                    + " are mineable; larger/out-of-row values remain OUT_CLOB/OUT_BLOB\\)$");
    private static final Pattern DM_LOB_ADVICE = Pattern.compile(
            "^; LOB: LOGMNR_PARSE_LOB=(.*?), LOB_MAX_INROW_LEN=(.*?) — CLOB/BLOB arrive as"
                    + " OUT_CLOB/OUT_BLOB; set CALL SP_SET_PARA_VALUE\\(1,'LOGMNR_PARSE_LOB',1\\)"
                    + " and SP_SET_PARA_VALUE\\(1,'LOB_MAX_INROW_LEN',8000\\), then restart the"
                    + " instance \\(values above 8KB or out-of-row are still not in redo\\)$");
    /** One localized probe-detail shape: full match, groups map to message arguments. */
    private record ProbeRule(Pattern pattern, String key) {
    }

    private static ProbeRule probeRule(String regex, String key) {
        return new ProbeRule(Pattern.compile(regex, Pattern.DOTALL), key);
    }

    private static final java.util.List<ProbeRule> OTHER_PROBE_RULES = java.util.List.of(
            // PostgreSQL family
            probeRule("^the server did not report a product name — the PostgreSQL-family"
                    + " gate cannot be decided; check the JDBC URL and driver$",
                    "log.detail.probe.pgNoProduct"),
            probeRule("^wal_level=(.+?) — set wal_level='logical' in postgresql\\.conf and"
                    + " restart the server$", "log.detail.probe.pgWalLevel"),
            probeRule("^(rolreplication=.+?) — grant with: (ALTER ROLE <user> REPLICATION"
                    + " LOGIN;)$", "log.detail.probe.pgReplicationRole"),
            probeRule("^could not read the replication slot quota$",
                    "log.detail.probe.pgSlotQuotaUnknown"),
            probeRule("^no free replication slot \\((.+?) used\\) — raise"
                    + " max_replication_slots in postgresql\\.conf and restart the server, or"
                    + " drop unused slots: SELECT pg_drop_replication_slot\\('<name>'\\)$",
                    "log.detail.probe.pgNoSlot"),
            probeRule("^pgoutput failed \\((.+)\\); test_decoding fallback failed"
                    + " \\((.+)\\)$", "log.detail.probe.pgOutputFailed"),
            probeRule("^KingbaseES: syslogical_output failed \\((.+)\\); test_decoding"
                    + " fallback failed \\((.+)\\)$", "log.detail.probe.kingbaseOutputFailed"),
            probeRule("^(.+) — pgoutput is built into PostgreSQL 10\\+; if this PostgreSQL-"
                    + "family kernel lacks it or the account cannot create publications, Jync"
                    + " falls back to test_decoding$", "log.detail.probe.pgOutputSuffix"),
            probeRule("^(.+) — KingbaseES syslogical_output was not usable on this server;"
                    + " Jync will fall back to test_decoding$",
                    "log.detail.probe.kingbaseOutputSuffix"),
            probeRule("^(.+) — test_decoding is shipped with vanilla PG ≥ 9\\.4; if it was"
                    + " disabled, ensure shared_preload_libraries includes 'test_decoding' or"
                    + " use a custom output plugin$", "log.detail.probe.pgTextDecodingSuffix"),
            probeRule("^no primary key on: (.+?) — Jync applies UPDATE/DELETE by primary key;"
                    + " REPLICA IDENTITY FULL does not give the consumer one, so these tables"
                    + " cannot be applied\\. Add a primary key or exclude them from the"
                    + " selection$", "log.detail.probe.pgReplicaNoPk"),
            probeRule("^REPLICA IDENTITY is NOTHING on: (.+?) — fix with:"
                    + " (ALTER TABLE .+? REPLICA IDENTITY DEFAULT;)$",
                    "log.detail.probe.pgReplicaNothing"),
            probeRule("^not found in the source catalog: (.+?) — the table may have been renamed"
                    + " or dropped, or the selection uses another schema \\(an exact name is"
                    + " tried first, then its lower-case folding\\)$",
                    "log.detail.probe.pgReplicaNotFound"),
            // SQL Server
            probeRule("^product=(.*?) — SQL Server CDC requires literal Microsoft SQL"
                    + " Server$", "log.detail.probe.mssqlProduct"),
            probeRule("^is_cdc_enabled=0 — enable with: (EXEC sys\\.sp_cdc_enable_db;)$",
                    "log.detail.probe.mssqlCdcDisabled"),
            probeRule("^EngineEdition=5 — Azure SQL Database does not support SQL Server CDC"
                    + " \\(no SQL Server Agent to run the capture jobs\\); use Azure SQL"
                    + " Managed Instance, or switch this project to the polling strategy$",
                    "log.detail.probe.mssqlAzure"),
            probeRule("^SQL Server Agent service not found — install/start it \\(capture and"
                    + " cleanup jobs require the Agent\\)$",
                    "log.detail.probe.mssqlAgentMissing"),
            probeRule("^Agent status=(.*?) — start the SQL Server Agent service$",
                    "log.detail.probe.mssqlAgentStopped"),
            probeRule("^(cdc_Admin=.*?) — add the login to the capture instance's @role_name"
                    + " \\(whatever role the instance was created with\\), or make it a"
                    + " db_owner/sysadmin; @role_name NULL requires db_owner or sysadmin\\.$",
                    "log.detail.probe.mssqlRole"),
            probeRule("^missing CDC capture instance on: (.*?) — enable with:"
                    + " (EXEC sys\\.sp_cdc_enable_table.*?;)$",
                    "log.detail.probe.mssqlMissingCi"),
            probeRule("^capture instance name is empty or contains NUL — it cannot be quoted as"
                    + " an identifier, so its changes can never be synced; recreate it with"
                    + " sys\\.sp_cdc_enable_table @capture_instance=N'<schema>_<table>'$",
                    "log.detail.probe.mssqlBadCiName"),
            probeRule("^capture instance (.*?) exists but is not readable: (.*?) — check"
                    + " @role_name on sp_cdc_enable_table$",
                    "log.detail.probe.mssqlCiUnreadable"),
            // YStream
            probeRule("^product=(.*?) — YStream exists only on YashanDB; use polling or full"
                    + " comparison for this source$", "log.detail.probe.ystreamProduct"),
            probeRule("^cannot read V\\$YSTREAM_SERVER \\((.+?)\\) — the capture account"
                    + " needs SELECT ANY DICTIONARY, or YStream's admin views look like they do"
                    + " not exist even though the client still connects$",
                    "log.detail.probe.ystreamView"),
            probeRule("^LOG_MODE=(.*?) — switch the database to ARCHIVELOG \\(needs a"
                    + " restart\\) before creating a YStream service$",
                    "log.detail.probe.ystreamArchive"),
            probeRule("^DATABASE_ROLE=(.*?) — a YStream service can only be created on the"
                    + " primary; capture this replica from its primary or use polling$",
                    "log.detail.probe.ystreamPrimary"),
            probeRule("^cannot read the privilege catalogue \\((.+?)\\) — YashanDB has no"
                    + " SESSION_PRIVS/SESSION_ROLES; the probe needs USER_SYS_PRIVS,"
                    + " ROLE_SYS_PRIVS and USER_ROLE_PRIVS$",
                    "log.detail.probe.ystreamPrivCatalog"),
            probeRule("^missing (.+?) — GRANT (.+?) TO <user>; CREATE SESSION and SELECT ANY"
                    + " TABLE are required too$", "log.detail.probe.ystreamMissingPriv"),
            probeRule("^(.+?) — without table-level supplemental logging their DML never enters"
                    + " the stream \\(the service still reports RUNNING\\)\\. Have a DBA run:"
                    + "\\n(ALTER TABLE[\\s\\S]*)$",
                    "log.detail.probe.ystreamTableLogging"),
            probeRule("^(.+?) — a DELETE/UPDATE row carries no unique identity without a"
                    + " primary key, so it cannot be applied; add one or exclude the table from"
                    + " the selection$", "log.detail.probe.ystreamNoPk"),
            probeRule("^(.+?) — no slot left for this project\\. Release one by deleting"
                    + " another YStream project, or by switching it to polling$",
                    "log.detail.probe.ystreamNoSlot"),
            probeRule("^V\\$DATABASE returned no row$", "log.detail.probe.ystreamDbNoRow"),
            // Oracle / DM LogMiner
            probeRule("^product=(.*?) — answered the DM redo probe \\(V\\$RLOGFILE\\) but"
                    + " is not a product whose redo has been measured for mining; verified"
                    + " sources: Oracle and DM8$", "log.detail.probe.oracleUnsupportedProductDm"),
            probeRule("^product=(.*?) — answered the Oracle redo probe, but only Oracle and"
                    + " DM8.*$", "log.detail.probe.oracleUnsupportedProductOracle"),
            probeRule("^ARCH_MODE=(.*?) — enable archiving: add an ARCH_TYPE=LOCAL,"
                    + " ARCH_DEST=<path> stanza to dmarch\\.ini, set ARCH_INI=1 in dm\\.ini,"
                    + " restart the instance, then run ALTER SYSTEM SWITCH LOGFILE;$",
                    "log.detail.probe.dmArchMode"),
            probeRule("^no archived redo yet — DM can only mine archived files, so nothing is"
                    + " mineable until a redo file is switched and archived; run ALTER SYSTEM"
                    + " SWITCH LOGFILE \\(or schedule a job that does\\)$",
                    "log.detail.probe.dmNoArchive"),
            probeRule("^missing EXECUTE ON SYS\\.DBMS_LOGMNR — GRANT EXECUTE ON"
                    + " SYS\\.DBMS_LOGMNR TO <user>;$", "log.detail.probe.oracleMissingLogmnrGrant"),
            probeRule("^cannot read the redo catalogue \\((.+?)\\) — the mining account needs"
                    + " SELECT on V\\$ARCHIVED_LOG / V\\$LOGMNR_CONTENTS and EXECUTE ON"
                    + " SYS\\.DBMS_LOGMNR$", "log.detail.probe.oracleRedoCatalogue"),
            probeRule("^CDB \\(CON_ID (.*?)\\) — DBMS_LOGMNR may only run in CDB\\$ROOT,"
                    + " so the first mine raises ORA-65040; configure the miner"
                    + " username/password \\(a C## common user\\) on this connection$",
                    "log.detail.probe.oracleCdbPdb"),
            probeRule("^(major=.*?) — Oracle 11\\.2 or newer required$",
                    "log.detail.probe.oracleVersion"),
            probeRule("^could not read product major version$",
                    "log.detail.probe.oracleVersionUnknown"),
            probeRule("^LOG_MODE=(.*?) — enable with: (SHUTDOWN IMMEDIATE; STARTUP MOUNT;"
                    + " ALTER DATABASE ARCHIVELOG; ALTER DATABASE OPEN;)$",
                    "log.detail.probe.oracleArchivelog"),
            probeRule("^SUPPLEMENTAL_LOG_DATA_MIN=(.*?) — enable with: (ALTER DATABASE ADD"
                    + " SUPPLEMENTAL LOG DATA;)$", "log.detail.probe.oracleSuppDb"),
            probeRule("^missing ALL COLUMN LOGGING on: (.*?) — add with: (ALTER TABLE .*? ADD"
                    + " SUPPLEMENTAL LOG DATA \\(ALL\\) COLUMNS;)$",
                    "log.detail.probe.oracleSuppTables"),
            probeRule("^could not open the CDB\\$ROOT mining session as '(.*?)'"
                    + " \\((.+?)\\); check the mining username/password$",
                    "log.detail.probe.oracleMiningSession"),
            probeRule("^mining account '(.*?)': (.*)$", "log.detail.probe.oracleMiningAccount")
    );
    private static final Pattern MIGRATION_INVALID_OPTIONS = Pattern.compile(
            "^invalid options: (.*)$", Pattern.DOTALL);
    private static final Pattern MIGRATION_DISCOVERY_FAILED = Pattern.compile(
            "^(index|collection) discovery failed: (.*)$", Pattern.DOTALL);
    private static final Pattern MIGRATION_WARN_NO_MATCH = Pattern.compile(
            "^WARN: no (indices|collections) matched (.*)$", Pattern.DOTALL);
    private static final Pattern MIGRATION_WARN_TRUNCATED = Pattern.compile(
            "^WARN: (\\d+) (indices|collections) matched, only the first (\\d+) will be"
                    + " migrated$", Pattern.DOTALL);
    private static final Pattern MIGRATION_WARN_SAMPLE = Pattern.compile(
            "^WARN: (\\d+) sampled documents differ between source and target$");
    private static final Pattern MIGRATION_WARN_ALIAS = Pattern.compile(
            "^WARN: alias (.+?): (.*)$", Pattern.DOTALL);
    private static final Pattern MIGRATION_WARN_DUPLICATES = Pattern.compile(
            "^WARN: (\\d+) documents already existed and were not overwritten$");
    private static final Pattern MIGRATION_WARN_MISSING_IDS = Pattern.compile(
            "^WARN: (\\d+) sampled _id values are missing from the target$");

    private static final Pattern DATA_ROWS = Pattern.compile(
            "^(Initial load|Incremental sync|CDC baseline full load"
                    + "|CDC baseline catch-up): (\\d+) row\\(s\\) (inserted|updated)"
                    + "( \\(\\d+ scanned(?:, \\d+ already up to date)?\\))?"
                    + " via (\\w+) strategy(?: on (\\S+))?(.*)$");
    private static final Pattern DATA_SCANNED =
            Pattern.compile(" \\((\\d+) scanned(?:, (\\d+) already up to date)?\\)");
    /** Stable suffix appended by SyncEngine for an initial/full load's actual write path. */
    private static final Pattern WRITE_PATH_SUFFIX = Pattern.compile(
            "\\s*\\[write-path=([\\w-]+);writer=([\\w-]*);fallback=([01])(?:;reason=([A-Z_]+))?\\]$");
    private static final Pattern DATA_DELETED =
            Pattern.compile("^(\\d+) row\\(s\\) removed to match source$");
    private static final Pattern DATA_DELETION_SKIPPED = Pattern.compile(
            "^Deletion sync for (\\S+) is skipped: (.*?)\\. Rows deleted at the source stay on"
                    + " the target\\.(.*)$");
    private static final Pattern DELETE_SKIP_NO_PK =
            Pattern.compile("^it has no primary key, so rows cannot be matched$");
    private static final Pattern DELETE_SKIP_UNKNOWN_ROWS =
            Pattern.compile("^its row count could not be estimated$");
    private static final Pattern DELETE_SKIP_KEY_REWRITE = Pattern.compile(
            "^it has about (\\d+) rows, over sync\\.full-compare-max-rows=(\\d+)"
                    + " \\(a column rule rewrites its primary key, so keys can only be compared"
                    + " in memory\\)$");
    private static final Pattern DELETE_SKIP_FULL_COMPARE = Pattern.compile(
            "^it has about (\\d+) rows, over sync\\.full-compare-max-rows=(\\d+)$");
    private static final Pattern DELETE_SKIP_DELETE_COMPARE = Pattern.compile(
            "^it has about (\\d+) rows, over sync\\.delete-compare-max-rows=(\\d+)$");

    private static final Pattern AUDIT_RELOAD = Pattern.compile(
            "^Row count audit: target is missing (\\d+) row\\(s\\) already marked as synced"
                    + " \\((.*)\\)\\. Cursor cleared; the table will be fully reloaded\\.$");
    private static final Pattern AUDIT_BY_KEY = Pattern.compile(
            "^Row count audit: target was missing (\\d+) row\\(s\\) already marked as synced"
                    + " \\((.*)\\)\\. (\\d+) row\\(s\\) re-copied by key; the cursor was kept and"
                    + " no reload was needed\\.$");
    private static final Pattern AUDIT_SURPLUS = Pattern.compile(
            "^Row count audit: target has (\\d+) row\\(s\\) more than the source \\((.*)\\)\\."
                    + " Timestamp / identity polling cannot see physical deletes, so these rows"
                    + " stay on the target until deletion sync or log-based CDC removes them\\.$");
    private static final Pattern AUDIT_COUNTS = Pattern.compile(
            "^source (\\d+) vs target (\\d+) at or below cursor (.*)$");
    private static final Pattern AUDIT_CAUSE_RELOAD = Pattern.compile(
            "^ — row count audit: target was missing (\\d+) row\\(s\\) already marked as synced"
                    + " \\((.*)\\); cursor cleared and the table reloaded$");
    private static final Pattern AUDIT_CAUSE_BY_KEY = Pattern.compile(
            "^ — row count audit: target was missing (\\d+) row\\(s\\) already marked as synced"
                    + " \\((.*)\\); (\\d+) row\\(s\\) re-copied by key, cursor kept$");

    private static final Pattern DROPPED_TABLE = Pattern.compile("^Dropped table (\\S+)$");
    private static final Pattern ADDED_COLUMN =
            Pattern.compile("^Added column (\\S+) to (\\S+)$");
    private static final Pattern MODIFIED_COLUMN =
            Pattern.compile("^Modified column (\\S+) on (\\S+)$");
    private static final Pattern DROPPED_COLUMN =
            Pattern.compile("^Dropped column (\\S+) from (\\S+)$");
    private static final Pattern ADDED_MISSING_COLUMNS =
            Pattern.compile("^Added missing column\\(s\\) (.+) to (\\S+)$");
    private static final Pattern DROPPED_INDEX = Pattern.compile("^Dropped index (.+)$");
    private static final Pattern RECOVERED_INDEX =
            Pattern.compile("^Created previously-failed index (\\S+) on (\\S+)$");
    private static final Pattern CREATED_INDEX =
            Pattern.compile("^Created index (\\S+) on (\\S+)$");
    private static final Pattern RECREATED_INDEX =
            Pattern.compile("^Recreated index (\\S+) on (\\S+)$");
    private static final Pattern DROPPED_VIEW = Pattern.compile("^Dropped view (.+)$");
    private static final Pattern CREATED_VIEW = Pattern.compile("^Created view (.+)$");
    private static final Pattern REPLACED_VIEW = Pattern.compile("^Replaced view (.+)$");
    private static final Pattern ROUTINE =
            Pattern.compile("^(Created|Replaced|Dropped) (PROCEDURE|FUNCTION) (\\S+)$");
    private static final Pattern INDEX_NOT_CREATABLE = Pattern.compile(
            "^Index (.+) cannot be created on the target; data sync takes priority$");
    private static final Pattern UNSUPPORTED_COLUMN_CHANGE =
            Pattern.compile("^Unsupported column change (.+)$");
    private static final Pattern UNSUPPORTED_OBJECT_TYPE =
            Pattern.compile("^Unsupported object type (.+)$");

    private static final Pattern NEW_TABLE =
            Pattern.compile("^New table with (\\d+) column\\(s\\)$");
    private static final Pattern NEW_COLUMN = Pattern.compile("^New column (\\S+) (.*)$");
    private static final Pattern COLUMN_CHANGED =
            Pattern.compile("^Column (\\S+) changed: (.*) -> (.*)$");
    private static final Pattern COLUMN_COMMENT =
            Pattern.compile("^Column (\\S+) comment changed$");
    private static final Pattern COLUMN_REMOVED =
            Pattern.compile("^Column (\\S+) removed from source$");
    private static final Pattern NEW_INDEX = Pattern.compile("^New index (.+)$");
    private static final Pattern INDEX_REDEFINED = Pattern.compile("^Index (\\S+) redefined$");
    private static final Pattern INDEX_REMOVED = Pattern.compile("^Index (\\S+) removed$");
    private static final Pattern NEW_ROUTINE =
            Pattern.compile("^New (procedure|function)$");
    private static final Pattern ROUTINE_BODY_CHANGED =
            Pattern.compile("^(PROCEDURE|FUNCTION) body changed$");

    // Display-only sentences whose storage stays English on purpose: the content-audit row is
    // parsed by DefaultAlertSignalCollector, so it must not change shape in the database.
    private static final Pattern CONTENT_AUDIT = Pattern.compile(
            "^Content audit: table (.+?): (\\d+) sampled, (\\d+) row\\(s\\) differ"
                    + "(?:, (\\d+) missing on target)?(?: \\(columns: (.+)\\))?$");
    private static final Pattern REDIS_BASELINE =
            Pattern.compile("^Redis baseline projected (\\d+) row\\(s\\) into the cache$");
    private static final Pattern SKIPPED_INDEX =
            Pattern.compile("Index (.+?) skipped: (.+)");
    private static final Pattern CREATE_FAILED =
            Pattern.compile("^Failed to create target table (\\S+): (.*)$", Pattern.DOTALL);
    private static final Pattern TRUNCATE_FAILED =
            Pattern.compile("^Truncate before initial load failed: (.*)$", Pattern.DOTALL);
    private static final Pattern VERIFY_MISSING_COLUMN = Pattern.compile(
            "^target table (\\S+) is missing column (\\S+) \\(a table with this name exists but"
                    + " its shape does not match the source\\)\\. Turn structure sync on so Jync"
                    + " adds the missing column, or add it yourself\\.$", Pattern.DOTALL);
    private static final Pattern VERIFY_INCOMPATIBLE = Pattern.compile(
            "^target table (\\S+) column (\\S+) has an incompatible type \\(source JDBC type"
                    + " (-?\\d+) vs target (-?\\d+)\\)\\. Align the column types\\.$",
            Pattern.DOTALL);
    private static final Pattern VERIFY_IDENTITY_ALWAYS = Pattern.compile(
            "^target table (\\S+) column (\\S+) is GENERATED ALWAYS AS IDENTITY and rejects"
                    + " inserted id values \\(ORA-32795\\), but this sync writes the source id"
                    + " explicitly\\. Recreate the target column as GENERATED BY DEFAULT ON NULL"
                    + " AS IDENTITY, or drop the table so structure sync recreates it\\.$",
            Pattern.DOTALL);
    private static final Pattern FORCE_UNLOCK = Pattern.compile(
            "^Sync lock force-released by (.*?) \\(previous holder (.*?), lease until (.*)\\)$",
            Pattern.DOTALL);

    private static final Pattern LEADING_ERROR_KEY = Pattern.compile(
            "^(error\\.[A-Za-z0-9_.-]+)(?::\\s*(.*))?$", Pattern.DOTALL);


    private final MessageSource messageSource;

    public ChangeLogDetailsLocalizer(MessageSource messageSource) {
        this.messageSource = messageSource;
    }

    /**
     * The detail in the current request's language, or the stored text when the shape is
     * unknown. Null and blank come back untouched: a log row without details renders nothing.
     */
    public String localize(String details) {
        return localize(details, LocaleContextHolder.getLocale());
    }

    /** Same contract as {@link #localize(String)}, with the locale given explicitly. */
    public String localize(String details, Locale locale) {
        if (details == null || details.isBlank()) {
            return details;
        }
        Locale effective = locale == null ? Locale.getDefault() : locale;
        String localized = match(details, effective);
        if (localized != null) {
            return localized;
        }
        return localizeCauseText(details, effective);
    }

    /**
     * The localized sentence, or {@code null} when no rule recognizes the text (or when a
     * bundle value is missing — a bundle gap degrades to the stored English, never to
     * {@code ??log.detail...??} on a user's screen).
     */
    private String match(String details, Locale locale) {
        String text;
        if ((text = consumer(details, locale)) != null) {
            return text;
        }
        if ("baseline rebuilt".equals(details)) {
            return get(locale, "log.detail.baseline.rebuilt");
        }
        if ("baseline reset (task disabled)".equals(details)) {
            return get(locale, "log.detail.baseline.reset");
        }
        if ((text = structureTable(details, locale)) != null) {
            return text;
        }
        if ((text = structure(details, locale)) != null) {
            return text;
        }
        if ((text = data(details, locale)) != null) {
            return text;
        }
        if ((text = notices(details, locale)) != null) {
            return text;
        }
        Matcher sm = SEQUENCE_ALIGN_SUMMARY.matcher(details);
        if (sm.matches()) {
            String summary = get(locale, "log.detail.sequenceAlign.summary",
                    sm.group(1), sm.group(2), sm.group(3), sm.group(4), sm.group(5));
            if (summary != null) {
                return sm.group(6) == null ? summary
                        : summary + "; " + sm.group(6);
            }
        }
        if ((text = iotdbError(details, locale)) != null) {
            return text;
        }
        if ((text = migration(details, locale)) != null) {
            return text;
        }
        if ((text = migrationEngineMessage(details, locale)) != null) {
            return text;
        }
        if ((text = targetedBaselineFailure(details, locale)) != null) {
            return text;
        }
        if ((text = syncSummary(details, locale)) != null) {
            return text;
        }
        if ((text = externalVerification(details, locale)) != null) {
            return text;
        }
        if ((text = strategyRationale(details, locale)) != null) {
            return text;
        }
        if ((text = skipReason(details, locale)) != null) {
            return text;
        }
        if ((text = probeDetail(details, locale)) != null) {
            return text;
        }
        if ((text = leadingErrorKey(details, locale)) != null) {
            return text;
        }
        return detector(details, locale);
    }

    /** Localizes a stored Jync error key with optional trailing detail (recursively for nested keys). */
    private String leadingErrorKey(String details, Locale locale) {
        Matcher m = LEADING_ERROR_KEY.matcher(details);
        if (!m.matches()) {
            return null;
        }
        String localized = get(locale, m.group(1));
        if (localized == null) {
            return null;
        }
        String rest = m.group(2);
        if (rest == null || rest.isBlank()) {
            return localized;
        }
        String nested = leadingErrorKey(rest, locale);
        return localized + " " + (nested != null ? nested
                : localizeCauseText(rest, locale));
    }

    /** CDC/LogMiner/PG/SQLServer/YStream consumer lifecycle lines. */
    private String consumer(String details, Locale locale) {
        Matcher m = TASK_FAILED_SUMMARY.matcher(details);
        if (m.matches()) {
            String text = get(locale, "log.detail.task.failed", m.group(1), m.group(2));
            if (text != null) {
                return text;
            }
        }
        if ("FAILED: no error detail".equals(details)) {
            String text = get(locale, "log.detail.task.failedNoDetail");
            if (text != null) {
                return text;
            }
        }
        m = CONSUMER_START_FAILED.matcher(details);
        if (m.matches()) {
            return get(locale, "log.detail.consumer.startFailed", m.group(1));
        }
        m = CONSUMER_STARTED.matcher(details);
        if (m.matches()) {
            return get(locale, "log.detail.consumer.started", m.group(1));
        }
        m = CONSUMER_LEASE_LOST.matcher(details);
        if (m.matches()) {
            return get(locale, "log.detail.consumer.leaseLost", m.group(1));
        }
        m = CONSUMER_STOPPED.matcher(details);
        if (m.matches()) {
            return get(locale, "log.detail.consumer.stopped", m.group(1));
        }
        m = CONSUMER_FAILED.matcher(details);
        if (m.matches()) {
            return get(locale, "log.detail.consumer.failed", m.group(1), m.group(2));
        }
        m = CDC_WINDOW.matcher(details);
        if (m.matches()) {
            return m.group(3) == null
                    ? get(locale, "log.detail.cdc.window", m.group(1), m.group(2))
                    : get(locale, "log.detail.cdc.windowThrough", m.group(1), m.group(2),
                            m.group(3));
        }
        m = CDC_TARGET_REPAIRED.matcher(details);
        if (m.matches()) {
            String text = get(locale, "log.detail.cdc.targetRepaired", m.group(1), m.group(2));
            if (text != null && m.group(3) != null) {
                String closed = get(locale, "log.detail.cdc.targetRepairedClosed", m.group(3));
                if (closed != null) {
                    text += closed;
                }
            }
            return text;
        }
        m = CDC_FLUSH_FAILED.matcher(details);
        if (m.matches()) {
            return flushFailure(m.group(1), locale);
        }
        if (details.startsWith(CDC_SCHEMA_MISMATCH)) {
            String text = schemaMismatch(details.substring(CDC_SCHEMA_MISMATCH.length()), locale);
            if (text != null) {
                return text;
            }
        }
        m = CDC_PARKED.matcher(details);
        if (m.matches()) {
            return parked(m.group(1), m.group(2), locale);
        }
        if ("baseline reset; consumer restart failed".equals(details)) {
            return get(locale, "log.detail.cdc.baselineRestartFailed");
        }
        return null;
    }

    /** "CDC transaction flush failed: <cause>" plus the optional skipped-DDL tail. */
    private String flushFailure(String tail, Locale locale) {
        int ddlAt = tail.indexOf(SKIPPED_DDL_MARKER);
        String cause = failureCause(ddlAt < 0 ? tail : tail.substring(0, ddlAt), locale);
        String ddl = ddlAt < 0 ? ""
                : skippedDdl(tail.substring(ddlAt + SKIPPED_DDL_MARKER.length()), locale);
        String text = get(locale, "log.detail.cdc.flushFailed", cause);
        return text == null ? null : text + ddl;
    }

    /** The fixed schema-mismatch sentence, with the skipped DDL kept verbatim when present. */
    private String schemaMismatch(String tail, Locale locale) {
        String ddl;
        if (tail.isEmpty()) {
            ddl = "";
        } else if (tail.startsWith(SKIPPED_DDL_MARKER)) {
            ddl = skippedDdl(tail.substring(SKIPPED_DDL_MARKER.length()), locale);
        } else {
            return null;
        }
        String text = get(locale, "log.detail.cdc.schemaMismatch");
        return text == null ? null : text + ddl;
    }

    private String skippedDdl(String sql, Locale locale) {
        String text = get(locale, "log.detail.cdc.skippedDdl", sql);
        return text == null ? SKIPPED_DDL_MARKER + sql : text;
    }

    /**
     * The cause of a flush failure: our own exception wrapper and sentence are ours to
     * translate, everything after them is the driver's text and stays exactly as reported.
     */
    private String failureCause(String raw, Locale locale) {
        String text = stripOwnExceptionPrefix(raw);
        String translated = targetMissing(text, locale);
        if (translated == null) {
            translated = iotdbError(text, locale);
        }
        return translated == null ? text : translated;
    }

    /** Peels {@code com.qqmu.jync.…Exception: } wrappers the storage format keeps. */
    private static String stripOwnExceptionPrefix(String text) {
        String current = text;
        for (int i = 0; i < 4; i++) {
            Matcher m = OWN_EXCEPTION.matcher(current);
            if (!m.matches()) {
                break;
            }
            current = m.group(1);
        }
        return current;
    }

    /**
     * Jync's own IoTDB messages carry a fixed English shape; translate them for the page.
     * Unrecognized text (including the JDBC driver's own wording) returns null and is left raw.
     */
    private String iotdbError(String details, Locale locale) {
        String text = stripOwnExceptionPrefix(details == null ? "" : details.trim());
        Matcher m = IOTDB_NULL_TAG.matcher(text);
        if (m.matches()) {
            return get(locale, "log.detail.iotdb.nullTag", m.group(1), m.group(2));
        }
        m = IOTDB_LONG_TAG.matcher(text);
        if (m.matches()) {
            return get(locale, "log.detail.iotdb.tagTooLong", m.group(1), m.group(2),
                    m.group(3), m.group(4));
        }
        m = IOTDB_PRECISION.matcher(text);
        if (m.matches()) {
            return get(locale, "log.detail.iotdb.precision", m.group(1));
        }
        if (IOTDB_VALIDATION_NO_ROW.equals(text)) {
            return get(locale, "log.detail.iotdb.validationNoRow");
        }
        return null;
    }

    /** Engine-generated migration warnings/errors, including ";"-joined warning lists. */
    private String migrationEngineMessage(String details, Locale locale) {
        if (details == null || details.isBlank()) {
            return null;
        }
        String text = details.trim();
        String direct = migrationEngineSegment(text, locale);
        if (direct != null) {
            return direct;
        }
        if (!text.contains("; ")) {
            return null;
        }
        String[] parts = text.split("; ");
        boolean changed = false;
        for (int i = 0; i < parts.length; i++) {
            String translated = migrationEngineSegment(parts[i], locale);
            if (translated != null) {
                parts[i] = translated;
                changed = true;
            }
        }
        return changed ? String.join("; ", parts) : null;
    }

    private String migrationEngineSegment(String text, Locale locale) {
        Matcher m = MIGRATION_INVALID_OPTIONS.matcher(text);
        if (m.matches()) {
            return get(locale, "log.detail.migration.invalidOptions",
                    resolveNested(detailsForNested(m.group(1)), locale));
        }
        m = MIGRATION_DISCOVERY_FAILED.matcher(text);
        if (m.matches()) {
            String kind = get(locale, "log.detail.migration.kind." + m.group(1));
            return get(locale, "log.detail.migration.discoveryFailed",
                    kind == null ? m.group(1) : kind,
                    resolveNested(m.group(2), locale));
        }
        m = MIGRATION_WARN_NO_MATCH.matcher(text);
        if (m.matches()) {
            String kind = get(locale, "log.detail.migration.kind." + m.group(1));
            return get(locale, "log.detail.migration.warnNoMatch",
                    kind == null ? m.group(1) : kind, m.group(2));
        }
        m = MIGRATION_WARN_TRUNCATED.matcher(text);
        if (m.matches()) {
            String kind = get(locale, "log.detail.migration.kind." + m.group(2));
            return get(locale, "log.detail.migration.warnTruncated", m.group(1),
                    kind == null ? m.group(2) : kind, m.group(3));
        }
        m = MIGRATION_WARN_SAMPLE.matcher(text);
        if (m.matches()) {
            return get(locale, "log.detail.migration.warnSample", m.group(1));
        }
        m = MIGRATION_WARN_ALIAS.matcher(text);
        if (m.matches()) {
            return get(locale, "log.detail.migration.warnAlias", m.group(1),
                    resolveNested(m.group(2), locale));
        }
        m = MIGRATION_WARN_DUPLICATES.matcher(text);
        if (m.matches()) {
            return get(locale, "log.detail.migration.warnDuplicates", m.group(1));
        }
        m = MIGRATION_WARN_MISSING_IDS.matcher(text);
        if (m.matches()) {
            return get(locale, "log.detail.migration.warnMissingIds", m.group(1));
        }
        switch (text) {
            case "document count mismatch: source and target differ" -> {
                return get(locale, "log.detail.migration.documentCountMismatch");
            }
            case "row count mismatch: source and target differ" -> {
                return get(locale, "log.detail.migration.rowCountMismatch");
            }
            case "target collection name is already used by another source collection" -> {
                return get(locale, "log.detail.migration.duplicateTargetName");
            }
            default -> {
            }
        }
        return null;
    }

    private static String detailsForNested(String value) {
        return value == null ? "" : value.trim();
    }

    private String resolveNested(String text, Locale locale) {
        String resolved = get(locale, text);
        return resolved == null ? text : resolved;
    }

    /** Program messages from a targeted baseline (they reach lastError / change logs). */
    private String targetedBaselineFailure(String details, Locale locale) {
        String text = stripOwnExceptionPrefix(details == null ? "" : details.trim());
        Matcher m = NEW_BASELINE_NO_RESULT.matcher(text);
        if (m.matches()) {
            return get(locale, "log.detail.cdc.newBaselineNoResult", m.group(1));
        }
        m = NEW_BASELINE_DEFERRED.matcher(text);
        if (m.matches()) {
            return get(locale, "log.detail.cdc.newBaselineDeferred", m.group(1), m.group(2));
        }
        m = NEW_BASELINE_FAILED.matcher(text);
        if (m.matches()) {
            return get(locale, "log.detail.cdc.newBaselineFailed", m.group(1), m.group(2));
        }
        m = NEW_BASELINE_PREPARE.matcher(text);
        if (m.matches()) {
            String label = get(locale, "audit.strategy." + m.group(2));
            return get(locale, "log.detail.cdc.newBaselinePrepare", m.group(1),
                    label == null ? m.group(2) : label, m.group(3));
        }
        m = BASELINE_FAILED_WRAPPER.matcher(text);
        if (m.matches()) {
            return get(locale, "log.detail.cdc.newBaselineWrapperFailed", m.group(1));
        }
        m = BASELINE_FULL_FAILED.matcher(text);
        if (m.matches()) {
            return get(locale, "log.detail.cdc.baselineFullFailed", m.group(1));
        }
        m = AUTOSYNC_BASELINE_FAILED.matcher(text);
        if (m.matches()) {
            return get(locale, "log.detail.cdc.autoSyncBaselineFailed", m.group(1), m.group(2));
        }
        m = AUTOSYNC_PREPARE_FAILED.matcher(text);
        if (m.matches()) {
            return get(locale, "log.detail.cdc.autoSyncPrepareFailed", m.group(1), m.group(2));
        }
        m = FANOUT_BASELINE_FAILED.matcher(text);
        if (m.matches()) {
            return get(locale, "log.detail.cdc.fanoutBaselineFailed", m.group(1));
        }
        return null;
    }

    /** Translate a migration task's stored last-run summary for the badge. */
    private String migration(String details, Locale locale) {
        String text = details == null ? "" : details.trim();
        if (MIGRATION_INTERRUPTED.equals(text)) {
            return get(locale, "migration.run.status.INTERRUPTED");
        }
        Matcher m = MIGRATION_SUMMARY.matcher(text);
        if (!m.matches()) {
            return null;
        }
        // Keep the stored English summary's uppercase token in the English UI (existing
        // pages/tests showed "FAILED indices=..."); Chinese and other locales use the
        // translated status label.
        String status = m.group(1);
        if (!Locale.ENGLISH.getLanguage().equals(locale.getLanguage())) {
            status = get(locale, "migration.run.status." + m.group(1));
            if (status == null) {
                return null;
            }
        }
        String formatted = get(locale, "log.detail.migration.result", status, m.group(2),
                m.group(3), m.group(4), m.group(5));
        if (formatted == null) {
            return null;
        }
        if (m.group(6) != null && !m.group(6).isEmpty()) {
            String rawMessage = m.group(6);
            String resolved = get(locale, rawMessage);
            if (resolved != null) {
                rawMessage = resolved;
            } else {
                String engine = migrationEngineMessage(rawMessage, locale);
                if (engine != null) {
                    rawMessage = engine;
                }
            }
            String message = get(locale, "log.detail.migration.message", rawMessage);
            if (message == null) {
                return null;
            }
            formatted += message;
        }
        return formatted;
    }

    /** Polling sync summaries stored in sync_task.last_sync_result and returned by sync-now. */
    private String syncSummary(String details, Locale locale) {
        String text = details == null ? "" : details.trim();
        switch (text) {
            case "Stopped before finishing" -> {
                return get(locale, "log.detail.sync.stoppedBeforeFinishing");
            }
            case "Deferred: connection is at its concurrency limit, will retry" -> {
                return get(locale, "log.detail.sync.deferred");
            }
            case "No changes" -> {
                return get(locale, "log.detail.sync.noChanges");
            }
            default -> {
            }
        }
        Matcher m = SYNC_SUMMARY_SKIPPED.matcher(text);
        if (m.matches()) {
            return get(locale, "log.detail.sync.noChangesSkipped", m.group(1));
        }
        m = SYNC_SUMMARY_ROWS.matcher(text);
        if (m.matches()) {
            String base = get(locale, "log.detail.sync.rows", m.group(1), m.group(2),
                    m.group(3), m.group(4), m.group(5), m.group(6));
            if (base == null) {
                return null;
            }
            if (m.group(7) != null) {
                String skipped = get(locale, "log.detail.sync.rowsSkipped", m.group(7));
                return skipped == null ? null : base + skipped;
            }
            return base;
        }
        return null;
    }

    /** External-baseline structure verification summary and issue lines. */
    private String externalVerification(String details, Locale locale) {
        if (details == null || details.isBlank()) {
            return null;
        }
        Matcher m = EXTERNAL_VERIFY_CHECKED.matcher(details.trim());
        if (m.matches()) {
            return get(locale, "log.detail.cdc.externalVerify.checked", m.group(1), m.group(2));
        }
        if (details.contains("\n")) {
            String[] lines = details.split("\n", -1);
            // Only touch a multiline block whose header is our verification summary; an
            // unrelated driver error with colons must stay verbatim.
            if (lines.length == 0 || !EXTERNAL_VERIFY_CHECKED.matcher(lines[0].trim()).matches()) {
                return null;
            }
            boolean changed = false;
            for (int i = 0; i < lines.length; i++) {
                String localized = externalVerificationLine(lines[i], locale, true);
                if (localized != null) {
                    lines[i] = localized;
                    changed = true;
                }
            }
            return changed ? String.join("\n", lines) : null;
        }
        return externalVerificationLine(details, locale, false);
    }

    private String externalVerificationLine(String line, Locale locale, boolean allowGeneric) {
        String text = line == null ? "" : line.trim();
        Matcher m = EXTERNAL_VERIFY_CHECKED.matcher(text);
        if (m.matches()) {
            return get(locale, "log.detail.cdc.externalVerify.checked", m.group(1), m.group(2));
        }
        if ("the external baseline has no table scope".equals(text)) {
            return get(locale, "log.detail.cdc.externalVerify.noTableScope");
        }
        m = EXTERNAL_VERIFY_FAILED.matcher(text);
        if (m.matches()) {
            String prefix = text.substring(0, text.indexOf(':') + 1);
            String tail = m.group(1);
            String translated = get(locale, "log.detail.cdc.externalVerify.failed", prefix, tail);
            if (translated != null) {
                return translated;
            }
        }
        m = EXTERNAL_VERIFY_SOURCE_META.matcher(text);
        if (m.matches()) {
            return get(locale, "log.detail.cdc.externalVerify.sourceMetadataUnavailable",
                    m.group(1), m.group(2));
        }
        m = EXTERNAL_VERIFY_TARGET_META.matcher(text);
        if (m.matches()) {
            return get(locale, "log.detail.cdc.externalVerify.targetMetadataUnavailable",
                    m.group(1), m.group(2));
        }
        m = EXTERNAL_VERIFY_MISSING_SOURCE.matcher(text);
        if (m.matches()) {
            return get(locale, "log.detail.cdc.externalVerify.sourceMissing", m.group(1));
        }
        m = EXTERNAL_VERIFY_MISSING_TARGET.matcher(text);
        if (m.matches()) {
            return get(locale, "log.detail.cdc.externalVerify.targetMissing", m.group(1),
                    m.group(2));
        }
        if (allowGeneric) {
            m = EXTERNAL_VERIFY_GENERIC.matcher(text);
            if (m.matches()) {
                return get(locale, "log.detail.cdc.externalVerify.issue", m.group(1), m.group(2));
            }
        }
        return null;
    }

    /** Cursor-strategy rationale strings shown in precheck details and skipped tables. */
    private String strategyRationale(String details, Locale locale) {
        String text = details == null ? "" : details.trim();
        String key = switch (text) {
            case "user-selected capture strategy: full-table compare" -> "userFullCompare";
            case "Configured by user" -> "userConfigured";
            case "Configured by user (SQL Server rowversion: bumps on every update)" ->
                    "userRowversion";
            case "Configured by user (numeric: inserts only)" -> "userNumeric";
            case "Configured by project cursor priority" -> "priority";
            case "Configured by project cursor priority (SQL Server rowversion: bumps on every update)" ->
                    "priorityRowversion";
            case "Configured by project cursor priority (numeric: inserts only)" ->
                    "priorityNumeric";
            case "Auto-detected last-modified column" -> "autoModified";
            case "Oracle row-level ORA_ROWSCN (table created WITH ROWDEPENDENCIES): detects"
                    + " inserts and updates, not deletes" -> "rowScn";
            case "Auto-detected creation timestamp (updates to existing rows are not detected)" ->
                    "autoCreated";
            case "Single numeric primary key (updates to existing rows are not detected)" ->
                    "numericPk";
            default -> null;
        };
        if (key != null) {
            return get(locale, "log.detail.cursor.rationale." + key);
        }
        Matcher m = RATIONALE_FULL_COMPARE_ROWS.matcher(text);
        if (m.matches()) {
            return get(locale, "log.detail.cursor.rationale.fullCompareRows", m.group(1));
        }
        m = RATIONALE_NONE.matcher(text);
        if (m.matches()) {
            return get(locale, "log.detail.cursor.rationale.none", m.group(1));
        }
        return null;
    }

    /** ETL skipped-run reasons stored as compact strings plus table skip reasons. */
    private String skipReason(String details, Locale locale) {
        String text = details == null ? "" : details.trim();
        if ("already running".equals(text)) {
            return get(locale, "log.detail.etl.skip.alreadyRunning");
        }
        if ("queue full".equals(text)) {
            return get(locale, "log.detail.etl.skip.queueFull");
        }
        if (("Table has no primary key and its cursor column holds no value; empty the target"
                + " and reset the cursor to reload it").equals(text)) {
            return get(locale, "log.detail.sync.skipNoKeyOrCursor");
        }
        Matcher m = SKIP_CURSOR_NULL.matcher(text);
        if (m.matches()) {
            return get(locale, "log.detail.sync.skipCursorNull", m.group(1));
        }
        m = SKIP_KEYLESS_FULL_LOAD.matcher(text);
        if (m.matches()) {
            return get(locale, "log.detail.sync.skipKeylessFullLoad", m.group(1));
        }
        m = SKIP_KEYLESS_CDC_BASELINE.matcher(text);
        if (m.matches()) {
            return get(locale, "log.detail.sync.skipKeylessCdcBaseline", m.group(1),
                    m.group(2), m.group(3));
        }
        return null;
    }

    /** CDC capability-probe failure details shown under the strategy card. */
    private String probeDetail(String details, Locale locale) {
        String dm = dmLogicRedo(details, locale);
        if (dm != null) {
            return dm;
        }
        Matcher m = PROBE_LOG_BIN.matcher(details);
        if (m.matches()) {
            return get(locale, "log.detail.probe.logBin", m.group(1));
        }
        m = PROBE_BINLOG_FORMAT.matcher(details);
        if (m.matches()) {
            return get(locale, "log.detail.probe.binlogFormat", m.group(1));
        }
        m = PROBE_BINLOG_ROW_IMAGE.matcher(details);
        if (m.matches()) {
            return get(locale, "log.detail.probe.binlogRowImage", m.group(1));
        }
        m = PROBE_PARTIAL_JSON.matcher(details);
        if (m.matches()) {
            return get(locale, "log.detail.probe.partialJson", m.group(1));
        }
        if (PROBE_BINLOG_STATUS.matcher(details).matches()) {
            return get(locale, "log.detail.probe.binlogStatus");
        }
        m = PROBE_SERVER_ID_ZERO.matcher(details);
        if (m.matches()) {
            return get(locale, "log.detail.probe.serverIdZero", m.group(1));
        }
        m = PROBE_SERVER_ID_COLLISION.matcher(details);
        if (m.matches()) {
            return get(locale, "log.detail.probe.serverIdCollision", m.group(1), m.group(2));
        }
        m = PROBE_MISSING_GRANTS.matcher(details);
        if (m.matches()) {
            return get(locale, "log.detail.probe.missingGrants", m.group(1));
        }
        m = PROBE_BINLOG_RETENTION_SHORT.matcher(details);
        if (m.matches()) {
            return get(locale, "log.detail.probe.retentionShort",
                    m.group(1), m.group(2), m.group(3));
        }
        if (PROBE_BINLOG_RETENTION_UNKNOWN.matcher(details).matches()) {
            return get(locale, "log.detail.probe.retentionUnknown");
        }
        m = PROBE_VERSION_TOO_OLD.matcher(details);
        if (m.matches()) {
            return get(locale, "log.detail.probe.versionTooOld", m.group(1));
        }
        m = PROBE_EVENT_FORMAT.matcher(details);
        if (m.matches()) {
            return get(locale, "log.detail.probe.eventFormat", m.group(1));
        }
        m = PROBE_STREAM_UNREADABLE.matcher(details);
        if (m.matches()) {
            return get(locale, "log.detail.probe.streamUnreadable", m.group(1));
        }
        if (PROBE_POSITION_UNREADABLE.equals(details)) {
            return get(locale, "log.detail.probe.positionUnreadable");
        }
        for (ProbeRule rule : OTHER_PROBE_RULES) {
            Matcher ruleMatcher = rule.pattern().matcher(details);
            if (ruleMatcher.matches()) {
                Object[] args = new Object[ruleMatcher.groupCount()];
                for (int i = 0; i < args.length; i++) {
                    args[i] = ruleMatcher.group(i + 1);
                }
                String text = get(locale, rule.key(), args);
                if (text != null) {
                    return text;
                }
            }
        }
        return null;
    }

    private String dmLogicRedo(String details, Locale locale) {
        Matcher partial = DM_LOGIC_REDO_PARTIAL.matcher(details);
        if (partial.matches()) {
            String base = get(locale, "log.detail.probe.dmLogicRedoPartial");
            return base == null ? null : base + localizedDmLobSuffix(partial.group(1), locale);
        }
        Matcher mustTwo = DM_LOGIC_REDO_MUST_TWO.matcher(details);
        if (mustTwo.matches()) {
            String base = get(locale, "log.detail.probe.dmLogicRedo", mustTwo.group(1));
            return base == null ? null
                    : base + localizedDmLobSuffix(mustTwo.group(2), locale);
        }
        return null;
    }

    private String localizedDmLobSuffix(String suffix, Locale locale) {
        if (suffix == null || suffix.isEmpty()) {
            return "";
        }
        Matcher lobOk = DM_LOB_ADVICE_OK.matcher(suffix);
        if (lobOk.matches()) {
            String loc = get(locale, "log.detail.probe.dmLobAdviceOk", lobOk.group(1));
            return loc == null ? suffix : loc;
        }
        Matcher lob = DM_LOB_ADVICE.matcher(suffix);
        if (lob.matches()) {
            String loc = get(locale, "log.detail.probe.dmLobAdvice", lob.group(1), lob.group(2));
            return loc == null ? suffix : loc;
        }
        return suffix;
    }

    private String targetMissing(String text, Locale locale) {
        Matcher m = CDC_TARGET_MISSING.matcher(text);
        if (!m.matches()) {
            return null;
        }
        return m.group(3) == null
                ? get(locale, "log.detail.cdc.targetMissing", m.group(1), m.group(2))
                : get(locale, "log.detail.cdc.targetMissingCause", m.group(1), m.group(2),
                        m.group(3));
    }

    /** "&lt;VERDICT&gt;: &lt;cause&gt;" — the row a parked consumer leaves in the change log. */
    private String parked(String label, String cause, Locale locale) {
        String labelText = get(locale, "log.detail.cdc.label." + labelKey(label));
        if (labelText == null) {
            return null;
        }
        String causeText = parkedCause(cause, locale);
        if ("APPLY_STRIKE_OUT".equals(label) && DbErrorHints.isSpaceExhaustionText(cause)) {
            String hint = get(locale, "log.detail.cdc.spaceHint");
            if (hint != null && !causeText.contains(hint)) {
                causeText = causeText + " " + hint;
            }
        }
        if ("APPLY_STRIKE_OUT".equals(label) && DatabaseConnectionErrors.matches(cause)) {
            // The driver only says "statement closed"; name the likely cause and the remedy.
            String hint = get(locale, "log.detail.cdc.connectionClosedHint");
            if (hint != null && !causeText.contains(hint)) {
                causeText = causeText + " " + hint;
            }
        }
        if ("APPLY_STRIKE_OUT".equals(label) && isUniqueConstraintText(cause)
                && !causeText.contains("主键或唯一约束")
                && !causeText.contains("primary key or unique constraint")
                && !causeText.contains("unique-constraint conflict")) {
            // 目标表的主键之外还有唯一约束时，ON CONFLICT (主键) 管不到它。
            // 这不是程序能安全自动处理的冲突（更新哪一行业务上并不确定），
            // 但至少要把排查方向直接写在用户看得到的地方。
            String hint = get(locale, "log.detail.cdc.uniqueConstraintHint");
            if (hint != null) {
                causeText = causeText + " " + hint;
            }
        }
        return get(locale, "log.detail.cdc.parked", labelText, causeText);
    }

    /** Raw driver text for a unique violation (PG 23505, MySQL/SQL Server/Oracle 23000). */
    static boolean isUniqueConstraintText(String cause) {
        if (cause == null) {
            return false;
        }
        String lower = cause.toLowerCase(java.util.Locale.ROOT);
        return lower.contains("duplicate key")
                || lower.contains("duplicate entry")
                || lower.contains("unique constraint")
                || lower.contains("ora-00001")
                || lower.contains("sqlstate 23505")
                || lower.contains("sqlstate 23000")
                || cause.contains("唯一约束");
    }

    /** Stable reason text for a skipped index; unknown driver text is kept verbatim. */
    private String skippedIndexReason(String reason, Locale locale) {
        String lower = reason.toLowerCase(Locale.ROOT);
        String key = lower.contains("not visible")
                ? "log.detail.structure.indexSkip.hidden"
                : lower.contains("expression")
                        ? "log.detail.structure.indexSkip.expression"
                        : lower.contains("partial")
                                ? "log.detail.structure.indexSkip.partial"
                                : "log.detail.structure.indexSkip.other";
        String text = get(locale, key);
        return text == null ? reason : text;
    }

    private String parkedCause(String cause, Locale locale) {
        Matcher pm = PURGE_HINT_SUFFIX.matcher(cause);
        if (pm.matches()) {
            String anchor = pm.group(2);
            String miningStart = pm.group(3);
            String oldest = pm.group(4);
            String key; Object[] args;
            boolean floorBeforeResume = miningStart != null && !anchor.equals("unknown")
                    && Long.parseLong(miningStart) < Long.parseLong(anchor);
            if (oldest != null && !anchor.equals("unknown")
                    && Long.parseLong(oldest) > Long.parseLong(anchor)) {
                key = "log.detail.cdc.purgeHint";
                args = new Object[]{anchor, oldest};
            } else if (oldest != null && floorBeforeResume
                    && Long.parseLong(oldest) > Long.parseLong(miningStart)) {
                key = "log.detail.cdc.purgeHintFloor";
                args = new Object[]{anchor, miningStart, oldest};
            } else if (oldest != null) {
                key = "log.detail.cdc.purgeHintGap";
                args = new Object[]{anchor, oldest};
            } else if (floorBeforeResume) {
                key = "log.detail.cdc.purgeHintFloorNoFloor";
                args = new Object[]{anchor, miningStart};
            } else {
                key = "log.detail.cdc.purgeHintNoFloor";
                args = new Object[]{anchor};
            }
            String hint = get(locale, key, args);
            if (hint != null) {
                cause = pm.group(1) + hint;
            }
        }
        if (cause.startsWith("repeated PG failures: ")) {
            String detail = cause.substring("repeated PG failures: ".length());
            String sentence = get(locale, "log.detail.cdc.sentence.repeatedPg");
            if (sentence != null) {
                return sentence + (detail.isEmpty() ? "" : "：" + detail);
            }
        }
        Matcher m = CDC_TARGETED_REPAIR.matcher(cause);
        if (m.matches()) {
            String status = get(locale,
                    "log.detail.cdc.repairStatus." + repairStatusKey(m.group(1)));
            if (status == null) {
                return cause;
            }
            String reason = repairReason(m.group(2), locale);
            String text = get(locale, "log.detail.cdc.repair", status,
                    reason == null ? m.group(2) : reason);
            return text == null ? cause : text;
        }
        String sentence = sentence(cause, locale);
        if (sentence == null) {
            String iotdb = iotdbError(cause, locale);
            return localizeCauseText(iotdb == null ? cause : iotdb, locale);
        }
        return sentence;
    }

    private String repairReason(String reason, Locale locale) {
        Matcher m = REPAIR_CAP_REACHED.matcher(reason);
        if (m.matches()) {
            return get(locale, "log.detail.cdc.repairCapReached", m.group(1), m.group(2));
        }
        m = REPAIR_STILL_MISSING.matcher(reason);
        if (m.matches()) {
            return get(locale, "log.detail.cdc.repairStillMissing", m.group(1));
        }
        m = REPAIR_ENUMERATE.matcher(reason);
        if (m.matches()) {
            return get(locale, "log.detail.cdc.repairEnumerate", m.group(1));
        }
        return sentence(reason, locale);
    }

    /** Fixed sentences the CDC writers park with; {@code null} for an unknown shape. */
    private String sentence(String text, Locale locale) {
        String key = switch (text) {
            case "repeated binlog deserialization failures" -> "repeatedDeserialization";
            case "repeated PG failures" -> "repeatedPg";
            case "repeated LogMiner failures" -> "repeatedLogMiner";
            case "repeated SQLServer CDC failures" -> "repeatedSqlServer";
            case "repeated YStream failures" -> "repeatedYStream";
            case "the target kept rejecting rows for a column the source has" ->
                    "targetRejectsColumn";
            case "the target kept refusing to apply transactions" -> "targetRefusesTransaction";
            case "not a missing-target-table fault" -> "repairNotMissing";
            case "no project context" -> "repairNoContext";
            case "targeted repair only applies to relational targets" -> "repairRelationalOnly";
            case "data sync is off, so a reload could not restore any rows" -> "repairDataSyncOff";
            case "targeted repair is disabled (sync.cdc.target-table-repair-enabled=false)" ->
                    "repairDisabled";
            case "the source no longer has the table named by the fault" -> "repairSourceGone";
            case "no selected source table is missing its target right now" ->
                    "repairNothingMissing";
            case "the repair cycle did not succeed" -> "repairCycleFailed";
            case "targeted repair is not wired on this engine" -> "repairNotWired";
            default -> null;
        };
        return key == null ? null : get(locale, "log.detail.cdc.sentence." + key);
    }

    private static String labelKey(String label) {
        return switch (label) {
            case "PURGED" -> "purged";
            case "SERVER_ID_CONFLICT" -> "serverIdConflict";
            case "AUTH_FAILURE" -> "authFailure";
            case "SCHEMA_CONFLICT" -> "schemaConflict";
            case "XA_ORDERING" -> "xaOrdering";
            case "SCHEMA_DRIFT" -> "schemaDrift";
            case "TRANSACTION_TOO_LARGE" -> "transactionTooLarge";
            case "YSTREAM_BLOCKED" -> "ystreamBlocked";
            case "TARGET_TABLE_MISSING" -> "targetTableMissing";
            case "SCHEMA_MISMATCH_STRIKE_OUT" -> "schemaMismatchStrikeOut";
            case "DESERIALIZATION_STRIKE_OUT" -> "deserializationStrikeOut";
            case "APPLY_STRIKE_OUT" -> "applyStrikeOut";
            default -> "parseStrikeOut";
        };
    }

    private static String repairStatusKey(String status) {
        return switch (status) {
            case "REPAIRED" -> "repaired";
            case "CAP_REACHED" -> "capReached";
            case "DISABLED" -> "disabled";
            case "NOT_APPLICABLE" -> "notApplicable";
            default -> "failed";
        };
    }

    /**
     * "Created table X" / "Table already present: X" plus the three optional phrases the
     * writer appends. Parsed from the end because the phrases are fixed strings and the table
     * name is not.
     */
    private String structureTable(String details, Locale locale) {
        String key;
        String rest;
        if (details.startsWith("Created table ")) {
            key = "log.detail.structure.created";
            rest = details.substring("Created table ".length());
        } else if (details.startsWith("Table already present: ")) {
            key = "log.detail.structure.present";
            rest = details.substring("Table already present: ".length());
        } else {
            return null;
        }

        String deferred = null;
        String deferredSuffix = " secondary index(es) deferred until the initial load completes";
        if (rest.endsWith(deferredSuffix)) {
            int headEnd = rest.length() - deferredSuffix.length();
            int mark = rest.lastIndexOf(", ", headEnd - 1);
            if (mark < 0) {
                return null;
            }
            deferred = rest.substring(mark + 2, headEnd);
            rest = rest.substring(0, mark);
        }

        String indexes = null;
        String indexSuffix = " index(es)";
        if (rest.endsWith(indexSuffix)) {
            int headEnd = rest.length() - indexSuffix.length();
            int mark = rest.lastIndexOf(" with ", headEnd - 1);
            if (mark < 0) {
                return null;
            }
            indexes = rest.substring(mark + " with ".length(), headEnd);
            rest = rest.substring(0, mark);
        }

        String added = null;
        String addedMarker = ", added column(s) ";
        int addedAt = rest.indexOf(addedMarker);
        if (addedAt >= 0) {
            added = rest.substring(addedAt + addedMarker.length());
            rest = rest.substring(0, addedAt);
        }

        if (rest.isBlank()) {
            return null;
        }
        String head = get(locale, key, rest);
        String addedText = added == null ? "" : get(locale, "log.detail.structure.addedColumns", added);
        String indexText = indexes == null
                ? "" : get(locale, "log.detail.structure.indexCount", indexes);
        String deferredText = deferred == null
                ? "" : get(locale, "log.detail.structure.deferredIndexes", deferred);
        if (head == null || addedText == null || indexText == null || deferredText == null) {
            return null;
        }
        return head + addedText + indexText + deferredText;
    }

    /** Structure changes with a single fixed sentence around their arguments. */
    private String structure(String details, Locale locale) {
        Matcher m = DROPPED_TABLE.matcher(details);
        if (m.matches()) {
            return get(locale, "log.detail.structure.droppedTable", m.group(1));
        }
        m = ADDED_MISSING_COLUMNS.matcher(details);
        if (m.matches()) {
            return get(locale, "log.detail.structure.addedMissingColumns", m.group(1), m.group(2));
        }
        m = ADDED_COLUMN.matcher(details);
        if (m.matches()) {
            return get(locale, "log.detail.structure.addedColumn", m.group(1), m.group(2));
        }
        m = MODIFIED_COLUMN.matcher(details);
        if (m.matches()) {
            return get(locale, "log.detail.structure.modifiedColumn", m.group(1), m.group(2));
        }
        m = DROPPED_COLUMN.matcher(details);
        if (m.matches()) {
            return get(locale, "log.detail.structure.droppedColumn", m.group(1), m.group(2));
        }
        m = RECOVERED_INDEX.matcher(details);
        if (m.matches()) {
            return get(locale, "log.detail.structure.recoveredIndex", m.group(1), m.group(2));
        }
        m = CREATED_INDEX.matcher(details);
        if (m.matches()) {
            return get(locale, "log.detail.structure.createdIndex", m.group(1), m.group(2));
        }
        m = RECREATED_INDEX.matcher(details);
        if (m.matches()) {
            return get(locale, "log.detail.structure.recreatedIndex", m.group(1), m.group(2));
        }
        m = DROPPED_INDEX.matcher(details);
        if (m.matches()) {
            return get(locale, "log.detail.structure.droppedIndex", m.group(1));
        }
        m = DROPPED_VIEW.matcher(details);
        if (m.matches()) {
            return get(locale, "log.detail.structure.droppedView", m.group(1));
        }
        m = CREATED_VIEW.matcher(details);
        if (m.matches()) {
            return get(locale, "log.detail.structure.createdView", m.group(1));
        }
        m = REPLACED_VIEW.matcher(details);
        if (m.matches()) {
            return get(locale, "log.detail.structure.replacedView", m.group(1));
        }
        m = ROUTINE.matcher(details);
        if (m.matches()) {
            String action = switch (m.group(1)) {
                case "Created" -> "createdRoutine";
                case "Replaced" -> "replacedRoutine";
                default -> "droppedRoutine";
            };
            return get(locale, "log.detail.structure." + action, m.group(2), m.group(3));
        }
        return switch (details) {
            case "DROP not permitted by project settings" ->
                    get(locale, "log.detail.structure.dropDenied");
            case "Column DROP not permitted by project settings" ->
                    get(locale, "log.detail.structure.dropDeniedColumn");
            case "Index DROP not permitted by project settings" ->
                    get(locale, "log.detail.structure.dropDeniedIndex");
            case "View DROP not permitted by project settings" ->
                    get(locale, "log.detail.structure.dropDeniedView");
            case "Routine DROP not permitted by project settings" ->
                    get(locale, "log.detail.structure.dropDeniedRoutine");
            case "Target dialect cannot alter column types in place" ->
                    get(locale, "log.detail.structure.alterUnsupported");
            case "No view definition available to apply" ->
                    get(locale, "log.detail.structure.noViewDefinition");
            case "No routine body available to apply" ->
                    get(locale, "log.detail.structure.noRoutineBody");
            default -> {
                Matcher u = UNSUPPORTED_COLUMN_CHANGE.matcher(details);
                if (u.matches()) {
                    yield get(locale, "log.detail.structure.unsupportedColumnChange", u.group(1));
                }
                u = UNSUPPORTED_OBJECT_TYPE.matcher(details);
                if (u.matches()) {
                    yield get(locale, "log.detail.structure.unsupportedObjectType", u.group(1));
                }
                u = INDEX_NOT_CREATABLE.matcher(details);
                yield u.matches()
                        ? get(locale, "log.detail.structure.indexCannotCreate", u.group(1))
                        : null;
            }
        };
    }

    /** Row-sync counts, deletions, the deletion-skip note and the row-count audit. */
    private String data(String details, Locale locale) {
        Matcher m = DATA_ROWS.matcher(details);
        if (m.matches()) {
            return dataRows(m, locale);
        }
        m = DATA_DELETED.matcher(details);
        if (m.matches()) {
            return get(locale, "log.detail.data.deleted", m.group(1));
        }
        m = DATA_DELETION_SKIPPED.matcher(details);
        if (m.matches()) {
            String key = m.group(3).isEmpty()
                    ? "log.detail.data.deleteSkipped" : "log.detail.data.deleteSkippedAdvice";
            String reason = deleteSkipReason(m.group(2).trim(), locale);
            return reason == null ? null : get(locale, key, m.group(1), reason);
        }
        m = AUDIT_RELOAD.matcher(details);
        if (m.matches()) {
            String counts = auditCounts(m.group(2), locale);
            return counts == null ? null
                    : get(locale, "log.detail.data.auditReload", m.group(1), counts);
        }
        m = AUDIT_BY_KEY.matcher(details);
        if (m.matches()) {
            String counts = auditCounts(m.group(2), locale);
            return counts == null ? null
                    : get(locale, "log.detail.data.auditByKey", m.group(1), counts, m.group(3));
        }
        m = AUDIT_SURPLUS.matcher(details);
        if (m.matches()) {
            String counts = auditCounts(m.group(2), locale);
            return counts == null ? null
                    : get(locale, "log.detail.data.auditSurplus", m.group(1), counts);
        }
        return null;
    }

    /**
     * One "N row(s) inserted (…) via X strategy on col" line. The parts are joined rather
     * than formatted in one key because each optional part is its own sentence fragment, with
     * the punctuation each language needs around it.
     */
    private String dataRows(Matcher m, Locale locale) {
        String phaseKey = switch (m.group(1)) {
            case "Initial load" -> "log.detail.data.phase.initial";
            case "Incremental sync" -> "log.detail.data.phase.incremental";
            case "CDC baseline full load" -> "log.detail.data.phase.cdcBaselineFull";
            case "CDC baseline catch-up" -> "log.detail.data.phase.cdcBaselineCatchUp";
            default -> null;
        };
        String phase = phaseKey == null ? null : get(locale, phaseKey);
        String verb = get(locale, "inserted".equals(m.group(3))
                ? "log.detail.data.verb.inserted" : "log.detail.data.verb.updated");
        if (phase == null || verb == null) {
            return null;
        }
        String rowCount = get(locale, "log.detail.data.rowCount", m.group(2), verb);
        String head = rowCount == null ? null : get(locale, "log.detail.data.line", phase, rowCount);

        String scanned = "";
        if (m.group(4) != null) {
            Matcher s = DATA_SCANNED.matcher(m.group(4));
            scanned = s.matches()
                    ? (s.group(2) == null
                            ? get(locale, "log.detail.data.scanned", s.group(1))
                            : get(locale, "log.detail.data.scannedUpToDate", s.group(1),
                                    s.group(2)))
                    : m.group(4);
        }
        String strategy = get(locale, "log.detail.data.strategy", m.group(5));
        String column = m.group(6) == null
                ? "" : get(locale, "log.detail.data.onColumn", m.group(6));
        String extra = m.group(7);
        String writePath = "";
        Matcher wp = WRITE_PATH_SUFFIX.matcher(extra);
        if (wp.find()) {
            String writer = wp.group(2) == null || wp.group(2).isBlank()
                    ? "jdbc-batch" : wp.group(2);
            String writerLabel = get(locale, "log.detail.data.writer." + writer);
            if (writerLabel == null) {
                writerLabel = get(locale, "log.detail.data.path." + wp.group(1));
            }
            if (writerLabel == null) {
                writerLabel = writer;
            }
            String text = get(locale, "log.detail.data.writePath", writerLabel);
            if (text != null && "1".equals(wp.group(3))) {
                String switched = get(locale, "log.detail.data.writeSwitch");
                if (switched != null) {
                    text += switched;
                }
            } else if (text != null && wp.group(4) != null
                    && !"STANDARD_PATH".equals(wp.group(4))) {
                String reasonLabel = get(locale,
                        "fullload.path.reason." + wp.group(4));
                if (reasonLabel != null) {
                    String notFast = get(locale, "log.detail.data.notUsingFastPath",
                            reasonLabel);
                    if (notFast != null) {
                        text += notFast;
                    }
                }
            }
            writePath = text == null ? "" : text;
            extra = extra.substring(0, wp.start());
        }
        String cause = extra.isEmpty() ? "" : auditCause(extra, locale);
        if (head == null || scanned == null || strategy == null || column == null
                || cause == null) {
            return null;
        }
        return head + scanned + strategy + column + cause + writePath;
    }

    /**
     * Localizes the "it has about N rows, over …" reason inside the deletion-skip note.
     * Returns the raw reason when it is a shape this class does not know.
     */
    private String deleteSkipReason(String reason, Locale locale) {
        Matcher m = DELETE_SKIP_NO_PK.matcher(reason);
        if (m.matches()) {
            return get(locale, "log.detail.data.skipNoPrimaryKey");
        }
        m = DELETE_SKIP_UNKNOWN_ROWS.matcher(reason);
        if (m.matches()) {
            return get(locale, "log.detail.data.skipUnknownRows");
        }
        m = DELETE_SKIP_KEY_REWRITE.matcher(reason);
        if (m.matches()) {
            return get(locale, "log.detail.data.skipOverFullCompareKeyRewrite", m.group(1),
                    m.group(2));
        }
        m = DELETE_SKIP_FULL_COMPARE.matcher(reason);
        if (m.matches()) {
            return get(locale, "log.detail.data.skipOverFullCompare", m.group(1), m.group(2));
        }
        m = DELETE_SKIP_DELETE_COMPARE.matcher(reason);
        if (m.matches()) {
            return get(locale, "log.detail.data.skipOverDeleteCompare", m.group(1), m.group(2));
        }
        return reason;
    }

    /** "source N vs target M at or below cursor C", or the raw text when it is another shape. */
    private String auditCounts(String raw, Locale locale) {
        Matcher m = AUDIT_COUNTS.matcher(raw);
        return m.matches()
                ? get(locale, "log.detail.data.auditCounts", m.group(1), m.group(2), m.group(3))
                : raw;
    }

    /** The audit note appended to a data entry as its cause. */
    private String auditCause(String raw, Locale locale) {
        Matcher m = AUDIT_CAUSE_BY_KEY.matcher(raw);
        if (m.matches()) {
            String counts = auditCounts(m.group(2), locale);
            return counts == null ? raw
                    : get(locale, "log.detail.data.auditCauseByKey", m.group(1), counts,
                            m.group(3));
        }
        m = AUDIT_CAUSE_RELOAD.matcher(raw);
        if (m.matches()) {
            String counts = auditCounts(m.group(2), locale);
            return counts == null ? raw
                    : get(locale, "log.detail.data.auditCauseReload", m.group(1), counts);
        }
        return raw;
    }

    /**
     * Fixed notices outside the data/structure families: the content-audit line, the Redis
     * baseline count, target auto-creation and truncation failures, the shape verifier's
     * explanations, and the force-unlock trail. Their stored text is English by design (the
     * content-audit row is parsed by the alert collector); only the rendered page changes.
     */
    private String notices(String details, Locale locale) {
        Matcher m = TARGETED_BASELINE.matcher(details);
        if (m.matches()) {
            return get(locale, "log.detail.cdc.targetedBaseline", m.group(1), m.group(2));
        }
        m = EXTERNAL_ADOPTED.matcher(details);
        if (m.matches()) {
            String position = m.group(1);
            Matcher legacy = LEGACY_EXTERNAL_POSITION.matcher(position);
            if (legacy.matches()) {
                String label = get(locale, "audit.strategy." + legacy.group(1));
                if (label != null) {
                    position = label + " " + legacy.group(2);
                }
            }
            return get(locale, "log.detail.cdc.externalAdopted", position);
        }
        m = EXTERNAL_BACKFILLED.matcher(details);
        if (m.matches()) {
            return get(locale, "log.detail.cdc.externalScopeBackfilled", m.group(1));
        }
        m = CONTENT_AUDIT.matcher(details);
        if (m.matches()) {
            String text = get(locale, "log.detail.data.contentAudit",
                    m.group(1), m.group(2), m.group(3));
            if (text == null) {
                return null;
            }
            if (m.group(4) != null) {
                String missing = get(locale, "log.detail.data.contentAuditMissing", m.group(4));
                if (missing == null) {
                    return null;
                }
                text += missing;
            }
            if (m.group(5) != null) {
                String columns = get(locale, "log.detail.data.contentAuditColumns", m.group(5));
                if (columns == null) {
                    return null;
                }
                text += columns;
            }
            return text;
        }
        m = REDIS_BASELINE.matcher(details);
        if (m.matches()) {
            return get(locale, "log.detail.redis.baselineProjected", m.group(1));
        }
        m = SKIPPED_INDEX.matcher(details);
        if (m.matches()) {
            return get(locale, "log.detail.structure.indexSkipped", m.group(1),
                    skippedIndexReason(m.group(2), locale));
        }
        m = CREATE_FAILED.matcher(details);
        if (m.matches()) {
            return get(locale, "log.detail.structure.createFailed", m.group(1),
                    stripOwnExceptionPrefix(m.group(2)));
        }
        m = TRUNCATE_FAILED.matcher(details);
        if (m.matches()) {
            return get(locale, "log.detail.data.truncateFailed",
                    stripOwnExceptionPrefix(m.group(1)));
        }
        m = VERIFY_MISSING_COLUMN.matcher(details);
        if (m.matches()) {
            return get(locale, "log.detail.structure.missingColumn", m.group(1), m.group(2));
        }
        m = VERIFY_INCOMPATIBLE.matcher(details);
        if (m.matches()) {
            return get(locale, "log.detail.structure.incompatibleColumn",
                    m.group(1), m.group(2), m.group(3), m.group(4));
        }
        m = VERIFY_IDENTITY_ALWAYS.matcher(details);
        if (m.matches()) {
            return get(locale, "log.detail.structure.identityAlways", m.group(1), m.group(2));
        }
        m = FORCE_UNLOCK.matcher(details);
        if (m.matches()) {
            String expiry = "unknown".equals(m.group(3))
                    ? get(locale, "log.detail.project.unknownExpiry") : m.group(3);
            return expiry == null ? null
                    : get(locale, "log.detail.project.lockForceReleased",
                            m.group(1), m.group(2), expiry);
        }
        return null;
    }

    /** Schema-monitor descriptions, shown on the same page and in the dashboard feed. */
    private String detector(String details, Locale locale) {
        Matcher m = NEW_TABLE.matcher(details);
        if (m.matches()) {
            return get(locale, "log.detail.detect.newTable", m.group(1));
        }
        m = COLUMN_CHANGED.matcher(details);
        if (m.matches()) {
            return get(locale, "log.detail.detect.columnChanged", m.group(1), m.group(2),
                    m.group(3));
        }
        m = COLUMN_COMMENT.matcher(details);
        if (m.matches()) {
            return get(locale, "log.detail.detect.columnComment", m.group(1));
        }
        m = COLUMN_REMOVED.matcher(details);
        if (m.matches()) {
            return get(locale, "log.detail.detect.columnRemoved", m.group(1));
        }
        m = NEW_COLUMN.matcher(details);
        if (m.matches()) {
            return get(locale, "log.detail.detect.newColumn", m.group(1), m.group(2));
        }
        m = NEW_INDEX.matcher(details);
        if (m.matches()) {
            return get(locale, "log.detail.detect.newIndex", m.group(1));
        }
        m = INDEX_REDEFINED.matcher(details);
        if (m.matches()) {
            return get(locale, "log.detail.detect.indexRedefined", m.group(1));
        }
        m = INDEX_REMOVED.matcher(details);
        if (m.matches()) {
            return get(locale, "log.detail.detect.indexRemoved", m.group(1));
        }
        m = NEW_ROUTINE.matcher(details);
        if (m.matches()) {
            return get(locale, "procedure".equals(m.group(1))
                    ? "log.detail.detect.newProcedure" : "log.detail.detect.newFunction");
        }
        m = ROUTINE_BODY_CHANGED.matcher(details);
        if (m.matches()) {
            return get(locale, "PROCEDURE".equals(m.group(1))
                    ? "log.detail.detect.procedureBody" : "log.detail.detect.functionBody");
        }
        return switch (details) {
            case "Table comment changed" -> get(locale, "log.detail.detect.tableComment");
            case "Table no longer exists in source" -> get(locale, "log.detail.detect.tableGone");
            case "View definition changed" -> get(locale, "log.detail.detect.viewChanged");
            case "View no longer exists in source" -> get(locale, "log.detail.detect.viewGone");
            case "Routine no longer exists in source" ->
                    get(locale, "log.detail.detect.routineGone");
            default -> null;
        };
    }

    /** Rewrites a recognizable raw unique-conflict error, then translates fixed remedies. */
    private String localizeCauseText(String text, Locale locale) {
        String unique = UniqueConflictMessages.rewrite(text, locale,
                (key, loc, args) -> get(loc, key, args));
        if (unique != null) {
            return unique;
        }
        return localizeAdviceSuffixes(text, locale);
    }

    /** Translates fixed remedy suffixes appended to raw driver messages. */
    private String localizeAdviceSuffixes(String text, Locale locale) {
        return ErrorAdviceSuffixes.localize(text, locale,
                (key, loc) -> get(loc, key));
    }

    /** One bundle lookup; {@code null} when the bundle does not define the key. */
    private String get(Locale locale, String key, Object... args) {
        if (args != null && args.length > 0) {
            Object[] localized = null;
            for (int i = 0; i < args.length; i++) {
                if (args[i] instanceof String value) {
                    String translated = localizeCauseText(value, locale);
                    if (!translated.equals(value)) {
                        if (localized == null) {
                            localized = args.clone();
                        }
                        localized[i] = translated;
                    }
                }
            }
            if (localized != null) {
                args = localized;
            }
        }
        String text = messageSource.getMessage(key, args, MISSING, locale);
        return MISSING.equals(text) ? null : text;
    }
}
