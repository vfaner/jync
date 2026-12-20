package com.qqmu.jync.model;

import java.time.Instant;
import java.util.Collection;
import java.util.LinkedHashSet;
import java.util.Locale;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;
import java.util.TreeSet;

import jakarta.persistence.Column;
import jakarta.persistence.Entity;
import jakarta.persistence.GeneratedValue;
import jakarta.persistence.GenerationType;
import jakarta.persistence.Id;
import jakarta.persistence.Table;
import jakarta.persistence.UniqueConstraint;
import jakarta.persistence.Version;

import org.hibernate.annotations.JdbcType;

import lombok.AccessLevel;
import lombok.Getter;
import lombok.NoArgsConstructor;
import lombok.Setter;

import com.qqmu.jync.model.type.LongTextJdbcType;

/**
 * The persisted binlog position of a CDC project (task book B3). One row per project.
 *
 * <p>Written only after the target database committed the corresponding transaction —
 * data first, position second, the same contract the polling cursors follow. On restart
 * the consumer resumes from here (GTID set preferred, file+pos as the fallback).
 *
 * <p>{@code baselineDone} distinguishes "position recorded, chunked full load still in
 * flight" from "streaming": a crash mid-baseline must redo the whole baseline, never
 * resume half-way (Review Focus #4).
 */
@Entity
@Table(name = "cdc_position",
        uniqueConstraints = @UniqueConstraint(name = "uk_cdc_position_project",
                columnNames = "project_id"))
@Getter
@Setter
@NoArgsConstructor
public class CdcPosition {

    @Id
    @GeneratedValue(strategy = GenerationType.IDENTITY)
    private Long id;

    @Column(name = "project_id", nullable = false)
    private Long projectId;

    @Column(name = "binlog_file", length = 512)
    private String binlogFile;

    @Column(name = "binlog_pos")
    private Long binlogPos;

    /** Executed GTID set to resume from; null when the source runs without GTIDs. */
    @JdbcType(LongTextJdbcType.class)
    @Column(name = "gtid_set", length = Integer.MAX_VALUE)
    private String gtidSet;

    /** The fake replica id this project presented when the position was taken. */
    @Column(name = "server_id")
    private Long serverId;

    /**
     * Oracle LogMiner resume watermark (SCN &lt;= 2^48, safely fits a long). Populated only
     * for {@code LOGMINER_CDC} projects; null for binlog / polling. The binlog columns
     * above are left untouched when this is set — both strategies carry their own columns
     * in the same row, never mixed.
     */
    @Column(name = "scn")
    private Long scn;

    /**
     * LogMiner file-discovery floor: the start SCN of a transaction that was still open when
     * the position was last advanced. It is kept separate from {@link #scn} (the last applied
     * commit) so the next session can include the files holding that transaction's DML
     * without re-applying every commit between the floor and the applied position. Null when
     * no transaction needed a floor.
     */
    @Column(name = "resume_floor_scn")
    private Long resumeFloorScn;

    /**
     * Generic LSN resume watermark. Populated only for {@code PG_LOGICAL_CDC} and
     * {@code SQLSERVER_CDC} projects; null otherwise. Stored as a canonical string:
     * <ul>
     *   <li>PostgreSQL: {@code pg_lsn} text form, e.g. {@code "0/167D3F8"}.</li>
     *   <li>SQL Server: {@code __$start_lsn} as a 20-char hex string without prefix
     *       (e.g. {@code "0000002a43d7e1a50030"}).</li>
     * </ul>
     * Both share one column because they never coexist on the same row; the binlog / SCN
     * columns above remain untouched when this is set.
     */
    @Column(name = "lsn", length = 64)
    private String lsn;

    /**
     * PostgreSQL logical slot name the baseline was actually created with. Recorded so a
     * later global {@code sync.cdc.pg.slot-prefix} change does not make Jync look for a
     * different slot and wrongly report the baseline's slot as missing; null for rows that
     * predate this column or for non-PG strategies.
     */
    @Column(name = "pg_slot_name", length = 128)
    private String pgSlotName;

    /**
     * PostgreSQL/KingbaseES publication name the baseline was created with. Recorded so a
     * later {@code sync.cdc.pg.publication-prefix} change keeps using the existing
     * publication (KingbaseES syslogical_output binds a slot to the publication it saw at
     * creation and cannot resolve a different one) instead of breaking the live stream;
     * null for non-binary plugins or rows that predate this column.
     */
    @Column(name = "pg_publication_name", length = 191)
    private String pgPublicationName;

    /**
     * Best-effort source identity captured when the PG baseline/slot was created
     * ({@code sys=<system_identifier>;db=<current_database>}). When the same slot name is
     * missing and the current source identity differs, the project points at a different
     * source instance/database (restored metadata or switched connection) — report that
     * instead of blaming a deleted slot.
     */
    @Column(name = "pg_source_identity", length = 191)
    private String pgSourceIdentity;

    /**
     * Per-table column layouts as of the last applied MySQL binlog transaction, encoded by
     * {@code CdcPositionStore}: {@code <keyLength>:<database>.<table><sha256-hex>} repeated.
     *
     * <p>Binlog row images are positional. On restart the consumer reads the catalog as it is
     * NOW, which is not necessarily the schema those images were written with; without this
     * record a DDL that ran while the consumer was down silently puts values in the wrong
     * columns. A mismatch parks the project and points at the re-baseline action. Null for
     * every other capture strategy and for a position written before this column existed.
     */
    @JdbcType(LongTextJdbcType.class)
    @Column(name = "schema_signatures", length = Integer.MAX_VALUE)
    private String schemaSignatures;

    /**
     * The Redis key-space contract ({@code valueFormat|keyPrefix}) the cache was last built or
     * rebuilt with; null for JDBC targets and for rows written before this column existed.
     *
     * <p>Existing keys have a type. Flipping JSON &lt;-&gt; HASH leaves them in the other type,
     * and the next baseline or CDC write answers {@code WRONGTYPE} instead of overwriting — the
     * consumer parks and the cache stays as it was. Remembering the contract lets start and
     * rebuild refuse that mismatch with an actionable message (rebuild with the prefix sweep)
     * instead of discovering it one failed key at a time.
     */
    @JdbcType(LongTextJdbcType.class)
    @Column(name = "projection_signature", length = Integer.MAX_VALUE)
    private String projectionSignature;

    @Getter(AccessLevel.NONE) // the accessor below is isBaselineDone(), per the store contract
    @Column(name = "baseline_done", nullable = false)
    private Boolean baselineDone = false;

    /**
     * Source tables covered by an external consistent dump, one name per line; {@code *} means
     * every table the project selected when the dump was adopted. Null for a baseline Jync
     * loaded itself and for rows written before this column existed.
     *
     * <p>The table list, not only {@code baselineDone}, is what lets the detail page tell an
     * externally seeded table apart from one Jync streamed. A table added after the dump was
     * taken is not in the list and keeps the ordinary "not started / loading" state until
     * Jync actually loads it.
     */
    @JdbcType(LongTextJdbcType.class)
    @Column(name = "external_baseline_tables", length = Integer.MAX_VALUE)
    private String externalBaselineTables;

    /** Sentinel stored in {@link #externalBaselineTables} for an all-tables selection. */
    public static final String EXTERNAL_ALL_TABLES = "*";

    /**
     * Source tables covered by this project's completed baseline and still captured since,
     * one name per line; {@code *} means an all-tables selection, and an empty string means
     * an explicit empty selection. Null for rows written before this column existed.
     *
     * <p>When a stopped CDC project adds tables to its selection and is started again, the
     * consumer compares this scope with the current selection and gives only the difference
     * a per-table baseline. Tables removed from the selection are pruned here on the next
     * start, so re-adding one later baselines it again instead of streaming a gap.
     */
    @JdbcType(LongTextJdbcType.class)
    @Column(name = "baseline_tables", length = Integer.MAX_VALUE)
    private String baselineTables;

    /**
     * Per-table replay floors for tables that received a targeted baseline after the
     * project's main baseline: {@code table<TAB>position} per line. Events for such a table
     * at or before its floor are already contained in the baseline snapshot and are skipped
     * during replay from the older project-wide position. Null when no table needs a floor.
     */
    @JdbcType(LongTextJdbcType.class)
    @Column(name = "baseline_table_anchors", length = Integer.MAX_VALUE)
    private String baselineTableAnchors;

    /** Sentinel stored in {@link #baselineTables} for a legacy all-tables selection. */
    public static final String BASELINE_ALL_TABLES = "*";

    public static final String VERIFY_PENDING = "PENDING";
    public static final String VERIFY_RUNNING = "RUNNING";
    public static final String VERIFY_OK = "OK";
    public static final String VERIFY_MISMATCH = "MISMATCH";
    public static final String VERIFY_ERROR = "ERROR";

    /** PENDING/RUNNING/OK/MISMATCH/ERROR; null for rows that predate verification. */
    @Column(name = "external_baseline_verify_status", length = 16)
    private String externalBaselineVerifyStatus;

    @Column(name = "external_baseline_verified_at")
    private Instant externalBaselineVerifiedAt;

    /** Number of tables with a structural problem; 0 when the check passed. */
    @Column(name = "external_baseline_verify_issues")
    private Integer externalBaselineVerifyIssues;

    /** Human-readable issue list, one table per line. */
    @JdbcType(LongTextJdbcType.class)
    @Column(name = "external_baseline_verify_details", length = Integer.MAX_VALUE)
    private String externalBaselineVerifyDetails;

    @Column(name = "updated_at")
    private Instant updatedAt = Instant.now();

    @Version
    @Column(name = "opt_version")
    private Long optVersion;

    /**
     * Hand-written because Lombok emits {@code isX()} only for primitive {@code boolean},
     * while this flag is a nullable-safe {@code Boolean} column; consumers use
     * {@code isBaselineDone()}.
     */
    public Boolean isBaselineDone() {
        return baselineDone;
    }

    /** Replaces the external-dump table scope; null/empty clears the marker. */
    public void setExternalBaselineTableNames(Collection<String> tableNames) {
        if (tableNames == null || tableNames.isEmpty()) {
            externalBaselineTables = null;
            return;
        }
        Set<String> unique = new LinkedHashSet<>();
        for (String name : tableNames) {
            if (name != null && !name.isBlank()) {
                unique.add(name.trim());
            }
        }
        externalBaselineTables = unique.isEmpty() ? null : String.join("\n", unique);
    }

    /** True when this position records an externally seeded baseline. */
    public boolean hasExternalBaseline() {
        return externalBaselineTables != null && !externalBaselineTables.isBlank();
    }

    /** True when the dump covered every table selected at adoption time. */
    public boolean externalBaselineIsAllTables() {
        return hasExternalBaseline()
                && EXTERNAL_ALL_TABLES.equals(externalBaselineTables.trim());
    }

    /** Explicit table names covered by the dump; empty for the all-tables sentinel. */
    public Set<String> externalBaselineTableNames() {
        if (!hasExternalBaseline() || externalBaselineIsAllTables()) {
            return Set.of();
        }
        Set<String> names = new LinkedHashSet<>();
        for (String name : externalBaselineTables.split("\\R")) {
            if (!name.isBlank()) {
                names.add(name.trim());
            }
        }
        return names;
    }

    /** Whether the external dump covered this source table (case-insensitive). */
    public boolean externalBaselineCovers(String tableName) {
        if (!hasExternalBaseline() || tableName == null) {
            return false;
        }
        if (externalBaselineIsAllTables()) {
            return true;
        }
        String wanted = tableName.trim().toUpperCase(Locale.ROOT);
        for (String name : externalBaselineTables.split("\\R")) {
            if (name.trim().toUpperCase(Locale.ROOT).equals(wanted)) {
                return true;
            }
        }
        return false;
    }

    /** Clears the external-dump marker when Jync takes over with a normal baseline/reload. */
    public void clearExternalBaseline() {
        externalBaselineTables = null;
        externalBaselineVerifyStatus = null;
        externalBaselineVerifiedAt = null;
        externalBaselineVerifyIssues = null;
        externalBaselineVerifyDetails = null;
    }

    /**
     * Replaces the baseline table scope. A null collection makes the scope unknown (legacy
     * row); an empty collection records an explicit empty selection; the all-tables sentinel
     * is preserved verbatim.
     */
    public void setBaselineTableNames(Collection<String> tableNames) {
        if (tableNames == null) {
            baselineTables = null;
            return;
        }
        Set<String> unique = new TreeSet<>(String.CASE_INSENSITIVE_ORDER);
        for (String name : tableNames) {
            if (name != null && !name.isBlank()) {
                unique.add(name.trim());
            }
        }
        if (unique.size() == 1 && unique.contains(BASELINE_ALL_TABLES)) {
            baselineTables = BASELINE_ALL_TABLES;
        } else {
            baselineTables = unique.isEmpty() ? "" : String.join("\n", unique);
        }
    }

    /** True when this row knows its baseline table scope (even an empty explicit scope). */
    public boolean hasBaselineTableScope() {
        return baselineTables != null;
    }

    /** True when the baseline covered a legacy all-tables selection. */
    public boolean baselineCoversAllTables() {
        return baselineTables != null
                && BASELINE_ALL_TABLES.equals(baselineTables.trim());
    }

    /** Explicit tables covered by the baseline, case-insensitive; empty for `*`/unknown. */
    public Set<String> baselineTableNames() {
        if (baselineTables == null || baselineTables.isBlank() || baselineCoversAllTables()) {
            return Set.of();
        }
        Set<String> names = new TreeSet<>(String.CASE_INSENSITIVE_ORDER);
        for (String name : baselineTables.split("\\R")) {
            if (!name.isBlank()) {
                names.add(name.trim());
            }
        }
        return names;
    }

    /** Replaces the per-table replay floors; null/empty clears them. */
    public void setBaselineAnchorMap(Map<String, String> anchors) {
        if (anchors == null || anchors.isEmpty()) {
            baselineTableAnchors = null;
            return;
        }
        Map<String, String> sorted = new TreeMap<>(String.CASE_INSENSITIVE_ORDER);
        for (Map.Entry<String, String> e : anchors.entrySet()) {
            if (e.getKey() != null && !e.getKey().isBlank()
                    && e.getValue() != null && !e.getValue().isBlank()) {
                sorted.put(e.getKey().trim(), e.getValue().trim());
            }
        }
        if (sorted.isEmpty()) {
            baselineTableAnchors = null;
            return;
        }
        StringBuilder sb = new StringBuilder();
        for (Map.Entry<String, String> e : sorted.entrySet()) {
            if (sb.length() > 0) {
                sb.append('\n');
            }
            sb.append(e.getKey()).append('\t').append(e.getValue());
        }
        baselineTableAnchors = sb.toString();
    }

    /** Decoded per-table replay floors, keyed case-insensitively. */
    public Map<String, String> baselineAnchorMap() {
        if (baselineTableAnchors == null || baselineTableAnchors.isBlank()) {
            return Map.of();
        }
        Map<String, String> anchors = new TreeMap<>(String.CASE_INSENSITIVE_ORDER);
        for (String line : baselineTableAnchors.split("\\R")) {
            int tab = line.indexOf('\t');
            if (tab > 0 && tab + 1 < line.length()) {
                String table = line.substring(0, tab).trim();
                String position = line.substring(tab + 1).trim();
                if (!table.isEmpty() && !position.isEmpty()) {
                    anchors.put(table, position);
                }
            }
        }
        return anchors;
    }
}
