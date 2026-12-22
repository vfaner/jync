package com.qqmu.jync.service.cdc;

import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.util.ArrayList;
import java.util.List;
import java.util.Locale;
import java.util.Map;

import org.springframework.stereotype.Component;

import com.qqmu.jync.model.DatabaseConfig;
import com.qqmu.jync.model.DatabaseType;
import com.qqmu.jync.service.connection.DataSourceManager;

import lombok.extern.slf4j.Slf4j;

/**
 * v1.7.0 PostgreSQL logical-replication readiness probe — the PG twin of
 * {@link LogMinerCdcProbe}.
 *
 * <p>Itemized, never throws: a merely-unready source degrades to failed checks with
 * remediation text a DBA can act on. The consumer reads a {@code test_decoding} slot
 * via JDBC ({@code pg_logical_slot_peek_changes}, then an explicit advance); the probe
 * creates that slot, runs both statements against it (⑤ — the only way to learn whether
 * this particular kernel's SQL surface matches), and checks that UPDATE/DELETE events will
 * carry enough keys to drive upserts (⑥).
 *
 * <p>Scope: the PostgreSQL family — PostgreSQL itself and the domestic kernels built on
 * PG logical decoding (openGauss / GaussDB / Kingbase / Highgo / Vastbase / Oscar /
 * RaseSQL / SeaBoxSQL). {@link CdcProbeResult#PG_SOURCE} accepts any server that reports
 * a product name; what actually decides "usable" are the checks below, and the SQL surface
 * is picked by capability in {@link PgLogicalDialect#detectLive}, never by brand. DM is
 * <b>not</b> in this family (Oracle-compatible; it has its own LogMiner-style capture).
 */
@Component
@Slf4j
public class PgLogicalReplicationCdcProbe {

    /**
     * @param conn        live source connection (already opened by the caller)
     * @param ownerTables each element is {@code [schema, table]} exactly as the project
     *                    stores it (a quoted mixed-case name is matched verbatim first and
     *                    only then by its lower-case folding) — the tables the project
     *                    intends to capture; may be empty (connection test before any
     *                    project is configured) in which case table-level checks are
     *                    skipped.
     */
    public CdcProbeResult probe(Connection conn, List<String[]> ownerTables) {
        return probe(conn, ownerTables, null, null, false);
    }

    /**
     * Project/connection-test probe with the source config available so a KingbaseES
     * syslogical_output probe can use a fresh unpooled connection and not leak relcache
     * callbacks into the caller's pooled backend.
     */
    public CdcProbeResult probe(Connection conn, List<String[]> ownerTables,
                                DatabaseConfig source, DataSourceManager dataSourceManager) {
        return probe(conn, ownerTables, source, dataSourceManager, false);
    }

    /**
     * Read-only probe for the periodic prerequisite drift watcher: it must not create
     * throwaway replication slots/publications on a live source every interval, nor fail
     * the slot-headroom check because the running projects themselves occupy the quota.
     */
    public CdcProbeResult probeForDrift(Connection conn, List<String[]> ownerTables,
                                        DatabaseConfig source,
                                        DataSourceManager dataSourceManager) {
        return probe(conn, ownerTables, source, dataSourceManager, true);
    }

    private CdcProbeResult probe(Connection conn, List<String[]> ownerTables,
                                 DatabaseConfig source, DataSourceManager dataSourceManager,
                                 boolean driftOnly) {
        List<CdcProbeResult.Check> checks = new ArrayList<>();
        // Never call conn.setAutoCommit(true) to run the probe's DDL: JDBC commits the
        // caller's open transaction when auto-commit flips on. Pooled connections are
        // already auto-commit; on an explicit-transaction connection the read-only checks
        // still run and the plugin DDL check fails cleanly without committing caller work.
        // Resolved once: identify() may cost a SELECT version() round trip, and ① and ③
        // read the same answer.
        PgLogicalDialect dialect = PgLogicalDialect.detectLive(conn);
        checks.add(checkPgSource(conn, dialect));
        checks.add(checkWalLevel(conn));
        checks.add(checkReplicationRole(conn, dialect));
        if (!driftOnly) {
            checks.add(checkSlotHeadroom(conn));
            checks.add(checkPluginAvailable(conn, dialect, source, dataSourceManager,
                    ownerTables));
        }
        if (ownerTables != null && !ownerTables.isEmpty()) {
            checks.add(checkReplicaIdentity(conn, dialect, ownerTables));
        }
        return CdcProbeResult.of(checks);
    }

    // —— ① PG family (v1.9.0: name no longer decides, capability does) ——

    private CdcProbeResult.Check checkPgSource(Connection conn, PgLogicalDialect dialect) {
        try {
            String product = conn.getMetaData().getDatabaseProductName();
            if (product == null || product.isBlank()) {
                return CdcProbeResult.Check.of(CdcProbeResult.PG_SOURCE, false,
                        "the server did not report a product name — the PostgreSQL-family"
                                + " gate cannot be decided; check the JDBC URL and driver");
            }
            return CdcProbeResult.Check.of(CdcProbeResult.PG_SOURCE, true,
                    product + (dialect == PgLogicalDialect.OPENGAUSS
                            ? " (openGauss-compatible; capabilities are verified by the checks"
                                    + " below, not by the product name)"
                            : dialect == PgLogicalDialect.GAUSSDB
                                    ? " (GaussDB-compatible; capabilities are verified by the"
                                            + " checks below, not by the product name)"
                                    : ""));
        } catch (SQLException e) {
            return CdcProbeResult.Check.of(CdcProbeResult.PG_SOURCE, false, msg(e));
        }
    }

    // —— ② wal_level = logical ——

    private CdcProbeResult.Check checkWalLevel(Connection conn) {
        try (Statement st = conn.createStatement();
             ResultSet rs = st.executeQuery("SHOW wal_level")) {
            String value = rs.next() ? rs.getString(1) : null;
            boolean ok = "logical".equalsIgnoreCase(value);
            return CdcProbeResult.Check.of(CdcProbeResult.PG_WAL_LEVEL, ok,
                    ok ? "wal_level=" + value
                            : "wal_level=" + value
                                    + " — set wal_level='logical' in postgresql.conf and"
                                    + " restart the server");
        } catch (SQLException e) {
            return CdcProbeResult.Check.of(CdcProbeResult.PG_WAL_LEVEL, false, msg(e));
        }
    }

    // —— ③ REPLICATION role ——

    private CdcProbeResult.Check checkReplicationRole(Connection conn,
                                                      PgLogicalDialect dialect) {
        String sql = "SELECT rolreplication, rolsuper FROM pg_roles"
                + " WHERE rolname = CURRENT_USER";
        try (Statement st = conn.createStatement();
             ResultSet rs = st.executeQuery(sql)) {
            boolean repl = false;
            boolean superuser = false;
            if (rs.next()) {
                repl = rs.getBoolean(1);
                superuser = rs.getBoolean(2);
            }
            String detail = "rolreplication=" + repl + ", rolsuper=" + superuser;
            if (repl || superuser) {
                return CdcProbeResult.Check.of(CdcProbeResult.PG_REPLICATION_ROLE, true, detail);
            }
            // v1.9.0: openGauss 5.0.0 的初始超级用户两个属性都是 f，却照样能建逻辑槽
            // （docker 实测）。该内核不把 REPLICATION 属性当建槽门槛，硬性要求只会
            // 把所有 openGauss 源误判为不可用；真正的权威是 ⑤ 建槽+删槽探测。
            if (dialect == PgLogicalDialect.OPENGAUSS
                    || dialect == PgLogicalDialect.GAUSSDB) {
                return CdcProbeResult.Check.of(CdcProbeResult.PG_REPLICATION_ROLE, true,
                        detail + " — openGauss/GaussDB does not require the REPLICATION"
                                + " attribute to create a logical slot; slot creation is"
                                + " verified below");
            }
            return CdcProbeResult.Check.of(CdcProbeResult.PG_REPLICATION_ROLE, false,
                    detail + " — grant with: ALTER ROLE <user> REPLICATION LOGIN;");
        } catch (SQLException e) {
            return CdcProbeResult.Check.of(CdcProbeResult.PG_REPLICATION_ROLE, false, msg(e));
        }
    }

    /**
     * openGauss-only advisory appended to a passing plugin check: with
     * {@code enable_slot_log=off} the slot still works (measured), but it does not
     * survive a server restart. Vanilla PostgreSQL has no such GUC at all, so asking
     * there is a guaranteed-failing round trip on every probe — the caller only asks
     * when the dialect is openGauss. The check's verdict never depends on the answer.
     */
    private static String slotLogHint(Statement st) {
        try (ResultSet rs = st.executeQuery("SHOW enable_slot_log")) {
            String value = rs.next() ? rs.getString(1) : null;
            if (value != null && "off".equalsIgnoreCase(value)) {
                return "; enable_slot_log=off — enable it so the slot survives a server"
                        + " restart (after a restart the position is rebuilt from a baseline)";
            }
        } catch (SQLException | RuntimeException ignored) {
            // an old openGauss build without the GUC — no hint to give
        }
        return "";
    }

    // —— ④ max_replication_slots headroom (P1-9/I6) ——

    private CdcProbeResult.Check checkSlotHeadroom(Connection conn) {
        // Every running PG CDC project holds one logical slot. Once the quota is
        // exhausted, pg_create_logical_replication_slot fails outright and the consumer
        // sits in a TRANSIENT retry loop — fail here instead, with the knob to turn.
        String sql = "SELECT (SELECT count(*) FROM pg_replication_slots) AS used,"
                + " current_setting('max_replication_slots')::int AS max_slots";
        try (Statement st = conn.createStatement();
             ResultSet rs = st.executeQuery(sql)) {
            if (!rs.next()) {
                return CdcProbeResult.Check.of(CdcProbeResult.PG_SLOT_HEADROOM, false,
                        "could not read the replication slot quota");
            }
            int used = rs.getInt(1);
            int max = rs.getInt(2);
            if (used >= max) {
                return CdcProbeResult.Check.of(CdcProbeResult.PG_SLOT_HEADROOM, false,
                        "no free replication slot (" + used + "/" + max + " used) — raise"
                                + " max_replication_slots in postgresql.conf and restart the"
                                + " server, or drop unused slots: SELECT"
                                + " pg_drop_replication_slot('<name>')");
            }
            return CdcProbeResult.Check.of(CdcProbeResult.PG_SLOT_HEADROOM, true,
                    used + "/" + max + " replication slots in use");
        } catch (SQLException e) {
            return CdcProbeResult.Check.of(CdcProbeResult.PG_SLOT_HEADROOM, false, msg(e));
        }
    }

    // —— ⑤ output plugin available (pgoutput first on native PG, syslogical_output on KingbaseES, else test_decoding) ——

    private CdcProbeResult.Check checkPluginAvailable(Connection conn,
                                                      PgLogicalDialect dialect,
                                                      DatabaseConfig source,
                                                      DataSourceManager dataSourceManager,
                                                      List<String[]> ownerTables) {
        if (PgLogicalDialect.isKingbase(conn)) {
            // The consumer selects syslogical_output only for a source declared as
            // KingbaseES; a Kingbase server registered under another preset falls back to
            // test_decoding, so the probe must not claim syslogical_output for it.
            boolean kingbaseDeclared = source == null || source.getType() == null
                    || source.getType() == DatabaseType.KINGBASE;
            if (!kingbaseDeclared) {
                return probeTextDecoding(conn, dialect);
            }
            CdcProbeResult.Check sys = probeKingbaseSyslogical(conn, dialect, source,
                    dataSourceManager, ownerTables);
            if (sys.isPassed()) {
                return sys;
            }
            CdcProbeResult.Check text = probeTextDecoding(conn, dialect);
            if (text.isPassed()) {
                return CdcProbeResult.Check.of(CdcProbeResult.PG_PLUGIN_AVAILABLE, true,
                        "test_decoding reachable (syslogical_output unavailable: "
                                + sys.getDetail() + ")");
            }
            return CdcProbeResult.Check.of(CdcProbeResult.PG_PLUGIN_AVAILABLE, false,
                    "KingbaseES: syslogical_output failed (" + sys.getDetail()
                            + "); test_decoding fallback failed (" + text.getDetail() + ")");
        }
        if (dialect == PgLogicalDialect.POSTGRES
                || dialect == PgLogicalDialect.GAUSSDB) {
            // Matches the consumer's 'auto' resolution: native PostgreSQL and GaussDB
            // prefer pgoutput (built in on both) and fall back to test_decoding when
            // available. A minimal install without postgresql-contrib (or the GaussDB
            // image, which ships pgoutput but not test_decoding) has no test_decoding.
            CdcProbeResult.Check pg = probePgOutput(conn, dialect, ownerTables);
            if (pg.isPassed()) {
                return pg;
            }
            CdcProbeResult.Check text = probeTextDecoding(conn, dialect);
            if (text.isPassed()) {
                return CdcProbeResult.Check.of(CdcProbeResult.PG_PLUGIN_AVAILABLE, true,
                        "test_decoding reachable (pgoutput unavailable: "
                                + pg.getDetail() + ")");
            }
            return CdcProbeResult.Check.of(CdcProbeResult.PG_PLUGIN_AVAILABLE, false,
                    "pgoutput failed (" + pg.getDetail() + "); test_decoding fallback"
                            + " failed (" + text.getDetail() + ")");
        }
        return probeTextDecoding(conn, dialect);
    }

    /** Native PostgreSQL's pgoutput: probe publication + slot + binary peek + advance. */
    private CdcProbeResult.Check probePgOutput(Connection conn, PgLogicalDialect dialect,
                                               List<String[]> ownerTables) {
        return probeBinaryPlugin(conn, dialect, "pgoutput", ownerTables,
                "the pgoutput binary peek statement Jync reads changes with",
                " — pgoutput is built into PostgreSQL 10+; if this PostgreSQL-"
                        + "family kernel lacks it or the account cannot create publications,"
                        + " Jync falls back to test_decoding");
    }

    /**
     * Shared verify path for the binary plugins (pgoutput and Kingbase syslogical_output):
     * create publication + throwaway slot, run the actual binary peek, current-LSN query and
     * slot advance the consumer uses, then drop both objects. Extracted so the two plugins
     * cannot drift in cleanup or statement coverage.
     */
    private CdcProbeResult.Check probeBinaryPlugin(Connection conn, PgLogicalDialect dialect,
                                                   String plugin, List<String[]> ownerTables,
                                                   String peekDescription, String failureNote) {
        String suffix = Long.toHexString(System.nanoTime());
        String slotName = "jync_probe_slot_" + suffix;
        String pubName = "jync_probe_pub_" + suffix;
        if (!PgLogicalCdcConsumer.isSafeSlotName(slotName)) {
            throw new IllegalStateException("probe slot name outside PG whitelist: " + slotName);
        }
        boolean slotCreated = false;
        boolean pubCreated = false;
        try (Statement st = conn.createStatement()) {
            List<String[]> publicationTables = ownerTables;
            if (ownerTables != null && !ownerTables.isEmpty()
                    && dialect != PgLogicalDialect.GAUSSDB
                    && !PgLogicalCdcConsumer.supportsPublishViaPartitionRoot(conn, plugin)) {
                publicationTables = PgLogicalCdcConsumer.expandPublicationTables(conn,
                        ownerTables);
            }
            st.execute("CREATE PUBLICATION " + pubName
                    + probePublicationTarget(publicationTables));
            pubCreated = true;
            st.execute("SELECT pg_create_logical_replication_slot('" + slotName
                    + "', '" + plugin + "')");
            slotCreated = true;
            try (PreparedStatement peek = conn.prepareStatement(
                    dialect.binaryPeekSql())) {
                peek.setString(1, slotName);
                peek.setInt(2, 1);
                peek.setString(3, pubName);
                try (ResultSet rs = peek.executeQuery()) {
                    while (rs.next()) {
                        rs.getBytes(2);
                    }
                }
            } catch (SQLException | RuntimeException e) {
                throw surfaceFailure(peekDescription, e);
            }
            String position;
            try (ResultSet rs = st.executeQuery(dialect.currentLsnSql())) {
                position = rs.next() ? rs.getString(1) : null;
            } catch (SQLException | RuntimeException e) {
                throw surfaceFailure("the WAL-position query", e);
            }
            if (position == null || position.isBlank()) {
                throw surfaceFailure("the WAL-position query", null);
            }
            try (PreparedStatement advance = conn.prepareStatement(dialect.advanceSlotSql())) {
                advance.setString(1, slotName);
                advance.setString(2, position);
                try (ResultSet rs = advance.executeQuery()) {
                    if (!rs.next()) {
                        throw surfaceFailure("the advance statement", null);
                    }
                }
            } catch (SQLException | RuntimeException e) {
                throw surfaceFailure("the advance statement", e);
            }
            st.execute("SELECT pg_drop_replication_slot('" + slotName + "')");
            slotCreated = false;
            st.execute("DROP PUBLICATION IF EXISTS " + pubName);
            pubCreated = false;
            return CdcProbeResult.Check.of(CdcProbeResult.PG_PLUGIN_AVAILABLE, true,
                    plugin + " reachable (probe publication and slot created, binary peek"
                            + " read, advanced to " + position + " and dropped)");
        } catch (SQLException | RuntimeException e) {
            cleanupProbeObjectsQuietly(conn, slotCreated ? slotName : null,
                    pubCreated ? pubName : null);
            String detail = msg(e);
            if (!detail.startsWith(SURFACE_FAILURE)) {
                detail += failureNote;
            }
            return CdcProbeResult.Check.of(CdcProbeResult.PG_PLUGIN_AVAILABLE, false, detail);
        }
    }

    /** KingbaseES's own binary plugin + publication, verified exactly as the consumer runs it. */
    private CdcProbeResult.Check probeKingbaseSyslogical(Connection conn,
                                                         PgLogicalDialect dialect,
                                                         DatabaseConfig source,
                                                         DataSourceManager dataSourceManager,
                                                         List<String[]> ownerTables) {
        Connection fresh = null;
        boolean freshFailed = false;
        if (dataSourceManager != null && source != null) {
            try {
                fresh = dataSourceManager.openFreshConnection(source);
            } catch (SQLException | RuntimeException e) {
                freshFailed = true;
                log.debug("Could not open a fresh Kingbase probe connection: {}",
                        e.getMessage());
            }
            if (freshFailed) {
                // Never probe syslogical_output on the caller's pooled backend: every
                // binary peek leaks a relcache callback on this kernel, and repeated
                // connection tests would exhaust the backend's callback list.
                return CdcProbeResult.Check.of(CdcProbeResult.PG_PLUGIN_AVAILABLE, false,
                        "could not open a fresh connection to probe KingbaseES"
                                + " syslogical_output safely; retry when the source allows"
                                + " another connection (use test_decoding as plugin if needed)");
            }
        }
        try {
            return probeKingbaseSyslogicalOn(fresh != null ? fresh : conn, dialect,
                    ownerTables);
        } finally {
            if (fresh != null) {
                try {
                    fresh.close();
                } catch (SQLException | RuntimeException ignored) {
                    // Fresh unpooled connection: closing is best effort.
                }
            }
        }
    }

    private CdcProbeResult.Check probeKingbaseSyslogicalOn(Connection conn,
                                                           PgLogicalDialect dialect,
                                                           List<String[]> ownerTables) {
        return probeBinaryPlugin(conn, dialect, "syslogical_output", ownerTables,
                "the binary peek statement Jync reads Kingbase changes with",
                " — KingbaseES syslogical_output was not usable on this server;"
                        + " Jync will fall back to test_decoding");
    }

    /**
     * Publication target for the plugin probe: include the project's selected tables when
     * known so table ownership/CREATE privileges are exercised like the real consumer's
     * {@code CREATE PUBLICATION ... FOR TABLE}; empty selection keeps an empty publication.
     */
    private static String probePublicationTarget(List<String[]> ownerTables) {
        if (ownerTables == null || ownerTables.isEmpty()) {
            return "";
        }
        List<String> qualified = new ArrayList<>();
        for (String[] table : ownerTables) {
            if (table == null || table.length < 2 || table[1] == null || table[1].isBlank()) {
                continue;
            }
            String quotedTable = "\"" + table[1].replace("\"", "\"\"") + "\"";
            String schema = table[0];
            if (schema == null || schema.isBlank()) {
                qualified.add(quotedTable);
            } else {
                qualified.add("\"" + schema.replace("\"", "\"\"") + "\"." + quotedTable);
            }
        }
        return qualified.isEmpty() ? "" : " FOR TABLE " + String.join(", ", qualified);
    }

    private static void cleanupProbeObjectsQuietly(Connection conn, String slotName,
                                                   String pubName) {
        try (Statement st = conn.createStatement()) {
            if (slotName != null) {
                try {
                    st.execute("SELECT pg_drop_replication_slot('" + slotName + "')");
                } catch (SQLException | RuntimeException dropFailure) {
                    log.warn("probe slot {} LEAKED (drop failed: {}) — it pins WAL and one"
                            + " max_replication_slots quota until removed manually with:"
                            + " SELECT pg_drop_replication_slot('{}')",
                            slotName, dropFailure.getMessage(), slotName);
                }
            }
            if (pubName != null) {
                try {
                    st.execute("DROP PUBLICATION IF EXISTS " + pubName);
                } catch (SQLException | RuntimeException ignored) {
                    // Best effort; an empty probe publication has no table dependencies.
                }
            }
        } catch (SQLException | RuntimeException ignored) {
            // Best effort cleanup on a server that already refused the probe.
        }
    }

    private CdcProbeResult.Check probeTextDecoding(Connection conn,
                                                   PgLogicalDialect dialect) {
        // Probe by creating a throwaway slot with the test_decoding plugin and dropping it
        // immediately. A missing plugin surfaces as an SQL error; we convert it into a
        // failed check with remediation text instead of throwing.
        String slotName = "jync_probe_slot_" + Long.toHexString(System.nanoTime());
        // P2-10: invariant guard — the generated name must satisfy the same PG
        // whitelist the consumer path enforces. It holds by construction today
        // (constant prefix + digits); if that ever changes, fail here, not at PG.
        if (!PgLogicalCdcConsumer.isSafeSlotName(slotName)) {
            throw new IllegalStateException("probe slot name outside PG whitelist: " + slotName);
        }
        boolean created = false;
        try (Statement st = conn.createStatement()) {
            st.execute("SELECT pg_create_logical_replication_slot('" + slotName
                    + "', 'test_decoding')");
            created = true;
            String position = verifySqlSurface(conn, dialect, slotName);
            st.execute("SELECT pg_drop_replication_slot('" + slotName + "')");
            return CdcProbeResult.Check.of(CdcProbeResult.PG_PLUGIN_AVAILABLE, true,
                    "test_decoding reachable (probe slot created, read, advanced to "
                            + position + " and dropped)"
                            + (dialect == PgLogicalDialect.OPENGAUSS ? slotLogHint(st) : ""));
        } catch (SQLException | RuntimeException e) {
            // P1-9(I5): only a slot that WAS created can leak. If the cleanup drop also
            // fails, the slot occupies one max_replication_slots quota and pins WAL until
            // a DBA removes it — name it in a WARN so it is actually cleanable. A create
            // failure must NOT warn (no slot ever existed).
            if (created) {
                try (Statement st = conn.createStatement()) {
                    st.execute("SELECT pg_drop_replication_slot('" + slotName + "')");
                } catch (SQLException | RuntimeException dropFailure) {
                    log.warn("probe slot {} LEAKED (drop failed: {}) — it pins WAL and one"
                            + " max_replication_slots quota until removed manually with:"
                            + " SELECT pg_drop_replication_slot('{}')",
                            slotName, dropFailure.getMessage(), slotName);
                }
            }
            String detail = msg(e);
            if (!detail.startsWith(SURFACE_FAILURE)) {
                // Only a genuine "the plugin is missing" failure earns this remediation.
                // A statement that ran and was refused is a different problem, and
                // blaming shared_preload_libraries there sends the DBA the wrong way.
                detail += " — test_decoding is shipped with vanilla PG ≥ 9.4; if it"
                        + " was disabled, ensure shared_preload_libraries includes"
                        + " 'test_decoding' or use a custom output plugin";
            }
            return CdcProbeResult.Check.of(CdcProbeResult.PG_PLUGIN_AVAILABLE, false, detail);
        }
    }

    /**
     * v1.9.0: runs the exact statements the consumer will run, against the throwaway slot —
     * the peek it reads changes with and the advance it moves the position with. "The slot
     * could be created" does not prove either: the domestic PG-family kernels are forks of
     * different PG releases, and their surface differs in ways only execution reveals (the
     * peek's {@code lsn} vs {@code location} column, the argument casts, whether
     * {@code pg_replication_slot_advance} — PostgreSQL 11+ — exists at all). Without this,
     * such a kernel passed the probe, loaded a whole baseline, and then failed forever at
     * the first position advance.
     *
     * @return the WAL position the probe slot was advanced to
     * @throws SQLException naming which statement the server refused; the caller converts it
     *                      into a failed check (and still drops the slot)
     */
    private static String verifySqlSurface(Connection conn, PgLogicalDialect dialect,
                                           String slotName) throws SQLException {
        try (java.sql.PreparedStatement peek = conn.prepareStatement(dialect.peekChangesSql())) {
            peek.setString(1, slotName);
            peek.setInt(2, 1);
            // A slot created a moment ago holds no transaction: an empty result is success.
            // Executing it at all proves the function signature and both column names.
            try (ResultSet rs = peek.executeQuery()) {
                while (rs.next()) {
                    rs.getString(2);
                }
            }
        } catch (SQLException | RuntimeException e) {
            throw surfaceFailure("the peek statement Jync reads changes with", e);
        }
        String position;
        try (Statement st = conn.createStatement();
             ResultSet rs = st.executeQuery(dialect.currentLsnSql())) {
            position = rs.next() ? rs.getString(1) : null;
        } catch (SQLException | RuntimeException e) {
            throw surfaceFailure("the WAL-position query", e);
        }
        if (position == null || position.isBlank()) {
            throw surfaceFailure("the WAL-position query", null);
        }
        boolean advanced;
        try (java.sql.PreparedStatement advance =
                     conn.prepareStatement(dialect.advanceSlotSql())) {
            advance.setString(1, slotName);
            advance.setString(2, position);
            try (ResultSet rs = advance.executeQuery()) {
                advanced = rs.next();
            }
        } catch (SQLException | RuntimeException e) {
            throw surfaceFailure("the advance statement", e);
        }
        if (!advanced) {
            throw surfaceFailure("the advance statement", null);
        }
        return position;
    }

    /** Marks a failure as "the statement ran and was refused", not "the plugin is missing". */
    private static final String SURFACE_FAILURE =
            "Jync's capture statements do not run on this server";

    private static SQLException surfaceFailure(String statement, Exception cause) {
        String detail = cause == null ? statement + " returned no row"
                : statement + " failed: " + (cause instanceof SQLException sql
                        ? msg(sql) : String.valueOf(cause.getMessage()));
        return new SQLException(SURFACE_FAILURE + " — " + detail, cause);
    }

    // —— ⑥ per-table REPLICA IDENTITY ——

    /**
     * At most this many table names per catalog query. PostgreSQL allows 65535 bind
     * parameters; the cap keeps the statement small and the round trip short without
     * splitting a realistic selection (hundreds of tables) into more than one query.
     */
    private static final int IDENTITY_QUERY_BATCH = 500;

    /**
     * ⑥ per-table REPLICA IDENTITY, one catalog query per schema per batch.
     *
     * <p>Not one query per table: a project may select hundreds of tables (bulk creation
     * allows thousands), and this check also runs while the detail page of a brand-new
     * project renders. A round trip per table made an advisory check scale with the
     * selection.
     *
     * <p>Names are matched exactly first and by their SQL-unquoted folding second (see
     * {@link #identitiesByTable}); a table that the catalog does not hold at all is reported
     * separately from one whose identity is {@code NOTHING} — the two have different fixes
     * (re-check the selection vs. {@code ALTER TABLE … REPLICA IDENTITY}).
     */
    /**
     * Tables among {@code ownerTables} whose REPLICA IDENTITY is not FULL. Used by the
     * before-image precheck so it can distinguish "all tables FULL" (OK) from a warning
     * naming the tables that will omit before on UPDATE. Missing tables are treated as not
     * FULL (they cannot provide an old row either).
     *
     * @throws SQLException when the catalog query itself fails
     */
    public List<String> tablesWithoutFullReplicaIdentity(Connection conn,
                                                         List<String[]> ownerTables)
            throws SQLException {
        java.util.LinkedHashMap<String, List<String>> bySchema = new java.util.LinkedHashMap<>();
        if (ownerTables != null) {
            for (String[] ot : ownerTables) {
                if (ot == null || ot.length < 2 || ot[1] == null || ot[1].isBlank()) {
                    continue;
                }
                String schema = ot[0] == null || ot[0].isBlank() ? "public" : ot[0];
                bySchema.computeIfAbsent(schema, k -> new ArrayList<>()).add(ot[1]);
            }
        }
        List<String> notFull = new ArrayList<>();
        for (Map.Entry<String, List<String>> e : bySchema.entrySet()) {
            String schema = e.getKey();
            Map<String, TableIdentity> identities = new java.util.HashMap<>();
            for (String variant : schemaVariants(schema)) {
                identitiesByTable(conn, variant, e.getValue(),
                        PgLogicalDialect.isGaussDb(conn)
                                ? PgLogicalDialect.GAUSSDB : PgLogicalDialect.POSTGRES)
                        .forEach(identities::putIfAbsent);
            }
            for (String table : e.getValue()) {
                TableIdentity ident = identities.get(table);
                if (ident == null) {
                    ident = identities.get(table.toLowerCase(Locale.ROOT));
                }
                if (ident == null || !"f".equals(ident.replicaIdentity())) {
                    notFull.add(schema + "." + table);
                }
            }
        }
        return notFull;
    }

    private CdcProbeResult.Check checkReplicaIdentity(Connection conn,
                                                      PgLogicalDialect dialect,
                                                      List<String[]> ownerTables) {
        // schema -> table names, preserving selection order for a stable message.
        java.util.LinkedHashMap<String, List<String>> bySchema = new java.util.LinkedHashMap<>();
        for (String[] ot : ownerTables) {
            if (ot == null || ot.length < 2 || ot[1] == null || ot[1].isBlank()) {
                continue;
            }
            String schema = ot[0] == null || ot[0].isBlank() ? "public" : ot[0];
            bySchema.computeIfAbsent(schema, k -> new ArrayList<>()).add(ot[1]);
        }
        List<String> missing = new ArrayList<>();
        List<String> withoutPk = new ArrayList<>();
        List<String> indexMismatch = new ArrayList<>();
        List<String> notFound = new ArrayList<>();
        int checked = 0;
        int indexIdentities = 0;
        try {
            for (Map.Entry<String, List<String>> e : bySchema.entrySet()) {
                String schema = e.getKey();
                Map<String, TableIdentity> identities = new java.util.HashMap<>();
                for (String variant : schemaVariants(schema)) {
                    identitiesByTable(conn, variant, e.getValue(), dialect)
                            .forEach(identities::putIfAbsent);
                }
                for (String table : e.getValue()) {
                    // pg_class.relreplident 官方语义:'d'=DEFAULT(主键作 old key)、'f'=FULL
                    // (全行旧镜像)、'i'=INDEX(指定唯一索引列作 old key)、'n'=NOTHING
                    // (UPDATE/DELETE 事件不带任何旧键)。历史上此处把 i/n 写反:
                    // 误拒可用的 INDEX、放行不可用的 NOTHING。
                    //
                    // v2.4.3: 但 d/f/i 都只是「源端带不带旧镜像」,消费端却按主键做
                    // 幂等 upsert/delete。没有主键的表在 old 镜像里也找不到主键列,
                    // FULL 只多带业务列,delete 仍落空、update 仍残留旧行 —— 必须拒绝。
                    TableIdentity ident = identities.get(table);
                    if (ident == null) {
                        ident = identities.get(table.toLowerCase(Locale.ROOT));
                    }
                    checked++;
                    if (ident == null) {
                        notFound.add(schema + "." + table);
                    } else if (!ident.hasPrimaryKey()) {
                        withoutPk.add(schema + "." + table);
                    } else if ("n".equals(ident.replicaIdentity())) {
                        missing.add(schema + "." + table);
                    } else if ("i".equals(ident.replicaIdentity())) {
                        if (ident.identityIndexCoversPk()) {
                            indexIdentities++;
                        } else {
                            // The old tuple carries only the replident index's columns;
                            // unless that set equals the primary key, DELETE rows miss a
                            // key column and are silently skipped by the consumer.
                            indexMismatch.add(schema + "." + table);
                        }
                    }
                }
            }
        } catch (SQLException e) {
            return CdcProbeResult.Check.of(CdcProbeResult.PG_REPLICA_IDENTITY, false,
                    msg(e));
        }
        if (missing.isEmpty() && withoutPk.isEmpty() && indexMismatch.isEmpty()
                && notFound.isEmpty()) {
            String detail = checked + " table(s) with usable REPLICA IDENTITY";
            if (indexIdentities > 0) {
                detail += "; " + indexIdentities + " use REPLICA IDENTITY USING INDEX"
                        + " (index columns match the primary key)";
            }
            return CdcProbeResult.Check.of(CdcProbeResult.PG_REPLICA_IDENTITY, true, detail);
        }
        List<String> parts = new ArrayList<>(3);
        if (!withoutPk.isEmpty()) {
            parts.add("no primary key on: " + String.join(", ", withoutPk)
                    + " — Jync applies UPDATE/DELETE by primary key; REPLICA IDENTITY FULL"
                    + " does not give the consumer one, so these tables cannot be applied."
                    + " Add a primary key or exclude them from the selection");
        }
        if (!missing.isEmpty()) {
            parts.add("REPLICA IDENTITY is NOTHING on: " + String.join(", ", missing)
                    + " — fix with: ALTER TABLE \"<schema>\".\"<table>\""
                    + " REPLICA IDENTITY DEFAULT;");
        }
        if (!indexMismatch.isEmpty()) {
            parts.add("REPLICA IDENTITY USING INDEX does not cover the primary key on: "
                    + String.join(", ", indexMismatch)
                    + " — the old tuple carries only that index's columns, so Jync cannot"
                    + " locate rows for UPDATE/DELETE. Use an index on all primary-key"
                    + " columns or ALTER TABLE \"<schema>\".\"<table>\""
                    + " REPLICA IDENTITY DEFAULT;");
        }
        if (!notFound.isEmpty()) {
            parts.add("not found in the source catalog: " + String.join(", ", notFound)
                    + " — the table may have been renamed or dropped, or the selection uses"
                    + " another schema (an exact name is tried first, then its lower-case"
                    + " folding)");
        }
        return CdcProbeResult.Check.of(CdcProbeResult.PG_REPLICA_IDENTITY, false,
                String.join("; ", parts));
    }

    /** The schema as given, plus its SQL-unquoted folding when that differs. */
    private static List<String> schemaVariants(String schema) {
        String folded = schema.toLowerCase(Locale.ROOT);
        return folded.equals(schema) ? List.of(schema) : List.of(schema, folded);
    }

    /** One catalog row: how the old tuple is built, whether it has a PK, and whether an
     *  INDEX identity's column set matches the primary key. */
    private record TableIdentity(String replicaIdentity, boolean hasPrimaryKey,
                                 boolean identityIndexCoversPk) {
    }

    /**
     * {@code relname -> identity} for the named tables of one schema, in batches.
     *
     * <p>Each name is looked up by its exact spelling first and by the SQL-unquoted folding
     * second. The catalog keeps a quoted identifier's real case ({@code "MyTable"}), and the
     * picker stores names verbatim, so folding unconditionally would report such a table
     * missing; asking only the exact form would report a name the caller typed in another
     * case. Both spellings travel in the same query, and resolution prefers the exact hit,
     * so a schema holding both {@code "MyTable"} and {@code mytable} still matches the
     * table the project actually selected.
     *
     * <p>{@code relreplident} is {@code char NOT NULL}: an absent key in the map means
     * "no such table", never "unknown identity". {@code has_pk} rides along in the same
     * query — the consumer's idempotent upsert/delete keys on the primary key, so an
     * identity that carries no PK column is unusable however the old row is imaged.
     */
    private static Map<String, TableIdentity> identitiesByTable(Connection conn, String schema,
                                                                List<String> tables,
                                                                PgLogicalDialect dialect)
            throws SQLException {
        // Every name to ask about, exact spelling first; keep order deterministic.
        java.util.LinkedHashSet<String> asked = new java.util.LinkedHashSet<>();
        for (String table : tables) {
            asked.add(table);
        }
        for (String table : tables) {
            asked.add(table.toLowerCase(Locale.ROOT));
        }
        List<String> names = new ArrayList<>(asked);
        Map<String, TableIdentity> identities = new java.util.HashMap<>();
        for (int from = 0; from < names.size(); from += IDENTITY_QUERY_BATCH) {
            List<String> batch = names.subList(from,
                    Math.min(names.size(), from + IDENTITY_QUERY_BATCH));
            try {
                queryIdentities(conn, schema, batch, identities, true,
                        dialect == PgLogicalDialect.GAUSSDB);
            } catch (SQLException e) {
                String message = e.getMessage() == null ? ""
                        : e.getMessage().toLowerCase(Locale.ROOT);
                if (!message.contains("indnkeyatts")
                        && !message.contains("lateral")
                        && !message.contains("ordinality")) {
                    throw e;
                }
                // PG 11+ / KingbaseES have indnkeyatts (key columns before INCLUDE
                // columns). Older PG-family forks (openGauss 9.2 lineage) lack the column
                // and also have no INCLUDE columns, so fall back to comparing every indkey
                // entry with the pre-9.3 implicit-lateral FROM syntax. A failed statement
                // aborts a non-auto-commit transaction; the probe is read-only, so clear
                // it before retrying.
                if (!conn.getAutoCommit()) {
                    try {
                        conn.rollback();
                    } catch (SQLException ignored) {
                        // The retry below reports whatever the connection can still do.
                    }
                }
                queryIdentities(conn, schema, batch, identities, false,
                        dialect == PgLogicalDialect.GAUSSDB);
            }
        }
        return identities;
    }

    /** Runs one batched relreplident query; {@code keyedOnly} filters out INCLUDE columns. */
    private static void queryIdentities(Connection conn, String schema, List<String> batch,
                                        Map<String, TableIdentity> identities,
                                        boolean keyedOnly, boolean gaussDb) throws SQLException {
        boolean keyOnly = keyedOnly;
        StringBuilder sql = new StringBuilder(
                "SELECT c.relreplident, c.relname,"
                        + " EXISTS (SELECT 1 FROM pg_catalog.pg_index i"
                        + " WHERE i.indrelid = c.oid AND i.indisprimary) AS has_pk,"
                        + (gaussDb
                                // GaussDB 503 rejects LATERAL / correlated unnest on
                                // int2vector; compare the index key vectors as text.
                                ? " ((SELECT COALESCE(ri.indkey::text, '')"
                                        + " FROM pg_catalog.pg_index ri"
                                        + " WHERE ri.indrelid = c.oid"
                                        + " AND ri.indisreplident)"
                                        + " = (SELECT COALESCE(pi.indkey::text, '')"
                                        + " FROM pg_catalog.pg_index pi"
                                        + " WHERE pi.indrelid = c.oid"
                                        + " AND pi.indisprimary))"
                                : " (EXISTS (SELECT 1 FROM pg_catalog.pg_index ri"
                                        + " WHERE ri.indrelid = c.oid AND ri.indisreplident)"
                                        + " AND (SELECT COALESCE(array_agg(k ORDER BY k),"
                                        + " ARRAY[]::smallint[]) FROM pg_catalog.pg_index ri"
                                        + (keyOnly
                                                ? " CROSS JOIN LATERAL unnest(ri.indkey)"
                                                        + " WITH ORDINALITY AS u(k, ord)"
                                                : ", unnest(ri.indkey) k")
                                        + " WHERE ri.indrelid = c.oid AND ri.indisreplident"
                                        + (keyOnly ? " AND ord <= ri.indnkeyatts" : "")
                                        + ")"
                                        + " = (SELECT COALESCE(array_agg(k ORDER BY k),"
                                        + " ARRAY[]::smallint[]) FROM pg_catalog.pg_index pi"
                                        + (keyOnly
                                                ? " CROSS JOIN LATERAL unnest(pi.indkey)"
                                                        + " WITH ORDINALITY AS u(k, ord)"
                                                : ", unnest(pi.indkey) k")
                                        + " WHERE pi.indrelid = c.oid AND pi.indisprimary"
                                        + (keyOnly ? " AND ord <= pi.indnkeyatts" : "")
                                        + "))")
                        + " AS identity_index_covers_pk"
                        + " FROM pg_catalog.pg_class c"
                        + " JOIN pg_catalog.pg_namespace n ON n.oid = c.relnamespace"
                        + " WHERE n.nspname = ? AND c.relname IN (");
        for (int i = 0; i < batch.size(); i++) {
            sql.append(i == 0 ? "?" : ", ?");
        }
        sql.append(')');
        try (java.sql.PreparedStatement ps = conn.prepareStatement(sql.toString())) {
            ps.setString(1, schema);
            for (int i = 0; i < batch.size(); i++) {
                ps.setString(i + 2, batch.get(i));
            }
            try (ResultSet rs = ps.executeQuery()) {
                while (rs.next()) {
                    identities.put(rs.getString(2),
                            new TableIdentity(rs.getString(1), rs.getBoolean(3),
                                    rs.getBoolean(4)));
                }
            }
        }
    }

    private static String msg(Throwable e) {
        String m = e.getMessage();
        return m == null ? e.getClass().getSimpleName() : m;
    }
}
