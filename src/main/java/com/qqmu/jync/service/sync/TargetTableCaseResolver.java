package com.qqmu.jync.service.sync;

import java.sql.Connection;
import java.sql.SQLException;
import java.util.ArrayList;
import java.util.Collection;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;

import com.qqmu.jync.dto.SyncConfig;
import com.qqmu.jync.service.connection.DataSourceManager;

import lombok.extern.slf4j.Slf4j;

/**
 * Resolves an existing target table whose physical spelling differs from the project's
 * configured target name only by case, and adopts that physical spelling instead of
 * creating a second, case-variant table.
 *
 * <p>This is the counterpart of the preview service's case-insensitive catalog
 * match. A target can legitimately contain {@code t_tmp_h_zt} while the source table is
 * {@code T_TMP_H_ZT}: a quoted lower-case object created by an older run/tool, or a product
 * that folds quoted identifiers to lower case. The old behaviour refused to create the
 * expected spelling (to avoid a twin) but retried every cycle and logged the same "new
 * table" failure forever. Adopting the existing object keeps one physical table; the shape
 * verifier still checks before rows are written.
 */
@Slf4j
public final class TargetTableCaseResolver {

    private TargetTableCaseResolver() {
    }

    /**
     * Finds an existing case variant for one source table from a target catalog listing
     * and pins it on the context. Returns the adopted physical spelling, or null when the
     * exact name exists / no variant exists / target is not case-sensitive.
     */
    public static String pinFromListing(SyncContext ctx, List<String> existing,
                                        String sourceTable) {
        if (ctx == null || ctx.getConfig() == null || ctx.getTargetDialect() == null
                || sourceTable == null || sourceTable.isBlank() || existing == null
                || existing.isEmpty() || !ctx.targetQuotedIdentifiersCaseSensitive()) {
            return null;
        }
        String configured = ctx.getConfig().configuredTargetTableName(sourceTable);
        if (configured == null || configured.isBlank()) {
            return null;
        }
        String expected = ctx.getTargetDialect().resolveTargetIdentifier(configured);
        if (expected == null || expected.isBlank()) {
            expected = configured;
        }
        String adopted = ctx.getConfig().adoptedPhysicalTargetTableName(sourceTable);
        boolean expectedPresent = false;
        boolean adoptedPresent = false;
        String variant = null;
        for (String name : existing) {
            if (name == null) {
                continue;
            }
            if (name.equals(expected)) {
                expectedPresent = true;
            }
            if (adopted != null && name.equals(adopted)) {
                adoptedPresent = true;
            }
            if (variant == null && (name.equalsIgnoreCase(expected)
                    || name.equalsIgnoreCase(configured))) {
                variant = name;
            }
        }
        if (expectedPresent) {
            if (adopted != null) {
                ctx.getConfig().forgetPhysicalTargetTableName(configured);
            }
            return null;    // exact table is present now; stop using a stale variant
        }
        if (adopted != null && adoptedPresent) {
            return null;
        }
        if (variant == null) {
            if (adopted != null) {
                ctx.getConfig().forgetPhysicalTargetTableName(configured);
            }
            return null;
        }
        if (!variant.equals(adopted)) {
            ctx.getConfig().rememberPhysicalTargetTableName(configured, variant);
            ctx.getTargetDialect().preserveExactTargetIdentifier(variant);
        }
        log.debug("Target table '{}' already exists as '{}' for source table {}; using the"
                + " existing physical spelling", configured, variant, sourceTable);
        return variant;
    }

    /** Pins case variants for every source table using an already-read target listing. */
    public static void pinFromListing(SyncContext ctx, List<String> existing,
                                      Collection<String> sourceTables) {
        if (ctx == null || ctx.getConfig() == null || ctx.getTargetDialect() == null
                || sourceTables == null || sourceTables.isEmpty() || existing == null
                || existing.isEmpty() || !ctx.targetQuotedIdentifiersCaseSensitive()) {
            return;
        }
        Set<String> exact = new HashSet<>(existing.size() * 2);
        Map<String, String> byLower = new HashMap<>(existing.size() * 2);
        for (String name : existing) {
            if (name == null) {
                continue;
            }
            exact.add(name);
            byLower.putIfAbsent(name.toLowerCase(Locale.ROOT), name);
        }
        for (String sourceTable : sourceTables) {
            pinFromIndex(ctx, exact, byLower, sourceTable);
        }
    }

    private static String pinFromIndex(SyncContext ctx, Set<String> exact,
                                       Map<String, String> byLower, String sourceTable) {
        if (sourceTable == null || sourceTable.isBlank()) {
            return null;
        }
        String configured = ctx.getConfig().configuredTargetTableName(sourceTable);
        if (configured == null || configured.isBlank()) {
            return null;
        }
        String expected = ctx.getTargetDialect().resolveTargetIdentifier(configured);
        if (expected == null || expected.isBlank()) {
            expected = configured;
        }
        String adopted = ctx.getConfig().adoptedPhysicalTargetTableName(sourceTable);
        if (exact.contains(expected)) {
            if (adopted != null) {
                ctx.getConfig().forgetPhysicalTargetTableName(configured);
            }
            return null;
        }
        if (adopted != null && exact.contains(adopted)) {
            return null;
        }
        String variant = byLower.get(expected.toLowerCase(Locale.ROOT));
        if (variant == null) {
            variant = byLower.get(configured.toLowerCase(Locale.ROOT));
        }
        if (variant == null || variant.equals(expected)) {
            if (adopted != null) {
                ctx.getConfig().forgetPhysicalTargetTableName(configured);
            }
            return null;
        }
        if (!variant.equals(adopted)) {
            ctx.getConfig().rememberPhysicalTargetTableName(configured, variant);
            ctx.getTargetDialect().preserveExactTargetIdentifier(variant);
            if (log.isDebugEnabled()) {
                log.debug("Target table '{}' already exists as '{}' for source table {}; using"
                        + " the existing physical spelling", configured, variant, sourceTable);
            }
        }
        return variant;
    }

    /** Lists the target catalog and pins an existing case variant for one source table. */
    public static String pinOne(Connection targetConn, SyncContext ctx, String sourceTable) {
        if (ctx == null || ctx.getTargetReader() == null || targetConn == null
                || !ctx.targetQuotedIdentifiersCaseSensitive()) {
            return null;
        }
        try {
            List<String> existing = ctx.getTargetReader().listTableNames(targetConn,
                    ctx.getTargetSchema());
            return pinFromListing(ctx, existing, sourceTable);
        } catch (SQLException | RuntimeException e) {
            log.debug("Could not resolve target table case variant for {}: {}",
                    sourceTable, e.toString());
            return null;
        }
    }

    /**
     * Resolves and pins case variants for every JDBC-target context built by
     * {@code SyncContextFactory}. Runs once per context so all downstream services (CDC,
     * baseline, DDL replay, verification, content audit, fan-out) see the same physical
     * target spelling. Best effort: metadata failures leave the configured spelling in
     * place and never block building the context.
     */
    public static void pinForContext(SyncContext ctx, DataSourceManager dataSourceManager) {
        if (ctx == null || ctx.getConfig() == null || dataSourceManager == null
                || ctx.getTargetConfig() == null
                || !ctx.targetQuotedIdentifiersCaseSensitive()
                || ctx.getTargetReader() == null) {
            return;
        }
        try {
            List<String> sourceNames = configuredSourceTables(ctx.getConfig());
            if (sourceNames.isEmpty()) {
                if (ctx.getConfig().isObjectSelectionExplicit()
                        || ctx.getSourceConfig() == null || ctx.getSourceReader() == null) {
                    return;
                }
                try (Connection source = dataSourceManager.getConnection(ctx.getSourceConfig())) {
                    List<String> discovered = ctx.getSourceReader().listTableNames(source,
                            ctx.getSourceSchema());
                    if (discovered != null) {
                        for (String name : discovered) {
                            if (name != null && ctx.getConfig().includesTable(name)) {
                                sourceNames.add(name);
                            }
                        }
                    }
                } catch (SQLException | RuntimeException e) {
                    log.debug("Could not list source tables for target case resolution: {}",
                            e.toString());
                }
            }
            if (sourceNames.isEmpty()) {
                return;
            }
            try (Connection target = dataSourceManager.getConnection(ctx.getTargetConfig())) {
                List<String> targetNames = ctx.getTargetReader().listTableNames(target,
                        ctx.getTargetSchema());
                pinFromListing(ctx, targetNames, sourceNames);
            }
        } catch (SQLException | RuntimeException e) {
            log.debug("Could not resolve target table case variants for the context: {}",
                    e.toString());
        }
    }

    private static List<String> configuredSourceTables(SyncConfig config) {
        List<String> names = new ArrayList<>();
        if (config.getTables() != null) {
            for (String name : config.getTables()) {
                if (name != null && config.includesTable(name)) {
                    names.add(name);
                }
            }
        }
        return names;
    }
}
