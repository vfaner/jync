package com.qqmu.jync.service.cdc;

import java.sql.Connection;
import java.sql.SQLException;
import java.util.List;

import com.qqmu.jync.dto.SyncConfig;
import com.qqmu.jync.dto.meta.ColumnMeta;
import com.qqmu.jync.model.SyncTargetKind;
import com.qqmu.jync.service.converter.SqlDialect;
import com.qqmu.jync.service.sync.DdlExecutor;
import com.qqmu.jync.service.sync.SyncContext;
import com.qqmu.jync.util.TargetTableVerifier;

import lombok.extern.slf4j.Slf4j;

/**
 * Adds source columns the target table lacks when the project enables
 * {@code cdcAutoAddColumns}.
 *
 * <p>The DDL-task path ({@link CdcDdlTaskService#tryAutoAddColumn}) only sees engines whose
 * stream carries DDL: MySQL binlog and Oracle/DM LogMiner. PostgreSQL logical decoding has no
 * DDL event, SQL Server CDC records DDL only in {@code cdc.ddl_history}, and YStream reports
 * the event without the statement — all three used to project the new column away forever, so
 * the switch appeared to do nothing on those targets.
 *
 * <p>This runs when a consumer resolves a table's metadata (startup, a refresh after the
 * stream's row shape changed, or after a detected source DDL), which is outside every target
 * transaction: no apply connection is holding a lock, so the {@code ALTER} cannot deadlock
 * against a failed (aborted) transaction that is still being rolled back.
 *
 * <p>Only the same safe subset the DDL task accepts is added: every missing column must be
 * nullable and free of primary-key/identity/auto-increment meaning. If any missing column is
 * mandatory, nothing is added — the existing projection keeps the stream alive and the
 * operator still has to align that table.
 */
@Slf4j
final class CdcTargetColumnAutoAdd {

    private CdcTargetColumnAutoAdd() {
    }

    /**
     * Best effort: a failure here must never stop the stream. The column stays projected away
     * exactly as before, and the next metadata refresh (or a restart) retries.
     */
    static void addMissingNullableColumns(SyncContext ctx, CdcTableBinding binding,
                                          CdcRuntimeStats stats) {
        if (ctx == null || binding == null || binding.getMeta() == null
                || ctx.getConfig() == null || !ctx.getConfig().isCdcAutoAddColumns()
                || ctx.getProject() == null
                || ctx.getProject().getTargetKindOrDefault() != SyncTargetKind.JDBC
                || ctx.getTargetConfig() == null
                || ctx.getTargetDialect() == null
                || ctx.getConnectionProvider() == null
                || hasFanout(ctx.getConfig())) {
            return;
        }
        try (Connection target = ctx.getConnectionProvider().open(ctx.getTargetConfig())) {
            List<ColumnMeta> missing = TargetTableVerifier.missingColumns(target,
                    ctx.getTargetSchema(), binding.getTargetTable(), binding.getMeta(),
                    ctx.effectiveTargetType(), ctx.targetPreservesIdentifierCase(binding.getTargetTable()));
            if (missing.isEmpty()) {
                return;
            }
            for (ColumnMeta column : missing) {
                if (!column.isNullable() || column.isPrimaryKey()
                        || column.isAutoIncrement()) {
                    // A mandatory or key column cannot be added by guesswork: the values
                    // already in the target have nothing to fill it with. Leave the whole
                    // table to the projection/manual DDL task.
                    return;
                }
            }
            SqlDialect dialect = ctx.getTargetDialect();
            DdlExecutor executor = new DdlExecutor(target);
            for (ColumnMeta column : missing) {
                executor.executeIdempotentCreateWithCharsetFallback(
                        dialect.getAddColumnSql(ctx.getTargetSchema(),
                                binding.getTargetTable(), column, ctx.effectiveSourceType(),
                                binding.getMeta()),
                        () -> dialect.getAddColumnSqlWithoutCharset(ctx.getTargetSchema(),
                                binding.getTargetTable(), column, ctx.effectiveSourceType(),
                                binding.getMeta()));
                log.info("CDC target {} was missing source column {}; added it automatically"
                                + " (project {})", binding.getTargetTable(), column.getName(),
                        ctx.projectId());
            }
            if (stats != null) {
                // The projection caches target column names for 30s; without this the very
                // first replay of the failed transaction would still prune the new column.
                stats.invalidateTargetColumns();
            }
        } catch (SQLException | RuntimeException e) {
            log.warn("Could not auto-add missing columns to CDC target {}; the column stays"
                    + " projected away: {}", binding.getTargetTable(), e.toString());
        }
    }

    private static boolean hasFanout(SyncConfig config) {
        return (config.getFanoutTargetDbIds() != null
                        && !config.getFanoutTargetDbIds().isEmpty())
                || (config.getFanoutKafkaTargetIds() != null
                        && !config.getFanoutKafkaTargetIds().isEmpty());
    }
}
