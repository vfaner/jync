package com.qqmu.jync.service.etl;

import java.util.List;
import java.util.Objects;

import com.qqmu.jync.model.DatabaseConfig;
import com.qqmu.jync.model.DatabaseType;
import com.qqmu.jync.model.EtlTask;
import com.qqmu.jync.model.EtlWriteMode;
import com.qqmu.jync.service.DatabaseConfigService;
import com.qqmu.jync.service.etl.mongo.MongoFilterParser;

/**
 * The checks a task must pass both to be saved and to be prechecked.
 *
 * <p>Shared so the two cannot drift: a precheck that accepts what save rejects (or the reverse)
 * only teaches the operator the wrong lesson. Save adds its own name/cron/timeout checks on top.
 */
final class EtlTaskValidation {

    private EtlTaskValidation() {
    }

    /**
     * The connection checks a task and a batch share. Returns the source so callers that need
     * its type do not look it up twice.
     */
    static DatabaseConfig validateConnections(DatabaseConfigService configs,
                                              Long sourceDbId, Long targetDbId) {
        return resolveConnections(configs, sourceDbId, targetDbId).source();
    }

    private record ResolvedConnections(DatabaseConfig source, DatabaseConfig target) {
    }

    /** Loads both connection rows once and applies the shared pair validation. */
    private static ResolvedConnections resolveConnections(DatabaseConfigService configs,
                                                          Long sourceDbId, Long targetDbId) {
        if (sourceDbId == null || targetDbId == null) {
            throw new IllegalArgumentException("error.etl.connection.required");
        }
        DatabaseConfig source = configs.findById(sourceDbId).orElse(null);
        if (source == null) {
            throw new IllegalArgumentException("error.etl.source.missing");
        }
        DatabaseConfig target = configs.findById(targetDbId).orElse(null);
        if (target == null) {
            throw new IllegalArgumentException("error.etl.target.missing");
        }
        validateResolvedConnections(source, target, sourceDbId, targetDbId);
        // Two rows for one physical endpoint are NOT refused here any more: same database,
        // different tables is a legitimate cleaning direction. The task-aware guard
        // (rejectSelfRead) asks whether the query reads the table it writes; batches, which
        // copy table->table under the same name, keep the strict endpoint check.
        return new ResolvedConnections(source, target);
    }

    /**
     * The same connection-pair checks when both configurations are already loaded. A batch
     * precheck resolves its shared source/target once and reuses them for every member instead
     * of hitting the metadata store twice per table.
     */
    static void validateResolvedConnections(DatabaseConfig source, DatabaseConfig target,
                                            Long sourceDbId, Long targetDbId) {
        if (source == null) {
            throw new IllegalArgumentException("error.etl.source.missing");
        }
        if (target == null) {
            throw new IllegalArgumentException("error.etl.target.missing");
        }
        if (!target.supportsEtlTarget()) {
            throw new IllegalArgumentException("error.etl.target.readOnly");
        }
        if (Objects.equals(sourceDbId, targetDbId)) {
            throw new IllegalArgumentException("error.etl.same.database");
        }
        validateTargetSchema(target);
    }

    /**
     * The task-aware same-endpoint guard, used by save, precheck and every run: a connection
     * edit or config import can bypass the save path, so the runner re-checks before an
     * OVERWRITE deletes rows from the source it is about to read. An identical endpoint only
     * matters
     * when the source query reads the very table being written. Refusing every same-endpoint
     * task also refused 清洗旧表写新表, which is a normal use of ETL.
     */
    static void rejectSelfRead(com.qqmu.jync.model.EtlTask task,
                               DatabaseConfig source, DatabaseConfig target) {
        rejectSelfRead(task, source, target, true);
    }

    /**
     * @param detectVariableReference true only while the placeholders are still unresolved;
     *                                after resolution the table name is already in the SQL,
     *                                and a literal {@code ${targetTable}} inserted from a
     *                                variable value must not be mistaken for a reference
     */
    static void rejectSelfRead(com.qqmu.jync.model.EtlTask task,
                               DatabaseConfig source, DatabaseConfig target,
                               boolean detectVariableReference) {
        // The run path must repeat the id check: a task installed by a configuration import
        // never went through save validation, and "same connection row on both sides" is
        // wrong for every query, not only the overlapping ones.
        Long sourceId = task.getSourceDbId();
        Long targetId = task.getTargetDbId();
        if (sourceId != null && targetId != null && sourceId.equals(targetId)) {
            throw new IllegalArgumentException("error.etl.same.database");
        }
        if (source == null || target == null || !sameEndpoint(source, target)) {
            return;
        }
        if (EtlTableReferences.reads(task.getSourceSql(), task.getTargetTable(),
                source.resolvedFamily())
                || (detectVariableReference
                        && EtlSqlVariables.references(task, true, "targetTable"))) {
            // A query built from the built-in ${targetTable} reads the very table it writes
            // even though the configured name is not visible in the raw SQL yet.
            throw new IllegalArgumentException("error.etl.same.table");
        }
    }

    /**
     * Batches copy each table into the table of the same name, so an identical endpoint is
     * always a self-copy; the strict guard stays for them.
     */
    static void rejectSameEndpointForBatch(DatabaseConfig source, DatabaseConfig target) {
        if (source != null && target != null && sameEndpoint(source, target)) {
            throw new IllegalArgumentException("error.etl.batch.sameEndpoint");
        }
    }


    /**
     * Same physical endpoint and schema, ignoring credentials. Different schemas are a
     * legitimate ETL direction (copy one schema into another in the same server), so the
     * schema is part of the identity here; a custom URL is compared verbatim when set.
     */
    static boolean sameEndpoint(com.qqmu.jync.model.DatabaseConfig source,
                                com.qqmu.jync.model.DatabaseConfig target) {
        if (source.getType() != target.getType()) {
            return false;
        }
        String sourceUrl = normalized(source.getCustomUrl());
        String targetUrl = normalized(target.getCustomUrl());
        if (!sourceUrl.isEmpty() || !targetUrl.isEmpty()) {
            if (sourceUrl.equals(targetUrl)) {
                return true;
            }
            // One side may use a custom URL while the other uses host/port/database fields
            // for the same server. Resolve both to an endpoint instead of treating "one URL
            // empty" as "different databases", which bypassed the self-read guard.
            Endpoint sourceEndpoint = endpoint(source);
            Endpoint targetEndpoint = endpoint(target);
            if (sourceEndpoint == null || targetEndpoint == null) {
                return false;
            }
            if (!sameHost(sourceEndpoint.host(), targetEndpoint.host())
                    || sourceEndpoint.port() != targetEndpoint.port()
                    || !sourceEndpoint.database().equals(targetEndpoint.database())) {
                return false;
            }
        } else {
            // Hand-built/legacy configs without endpoint details cannot prove identity; only
            // the id check applies there.
            if (normalized(source.getHost()).isEmpty()
                    && normalized(source.getDatabaseName()).isEmpty()
                    && normalized(target.getHost()).isEmpty()) {
                return false;
            }
            if (!sameHost(source.getHost(), target.getHost())
                    || !Objects.equals(source.getPort(), target.getPort())
                    || !normalized(source.getDatabaseName()).equals(
                            normalized(target.getDatabaseName()))) {
                return false;
            }
        }
        // 同一库里的两个 schema 是合法方向：源 SQL 读 A.orders、写到 B.orders 不会自我覆盖，
        // 所以 schema 是身份的一部分。Oracle / DB2 / HANA 未显式填 schema 时，当前 schema
        // 就是登录用户；两边都为空时必须用用户名区分，否则不同用户下的同名表会被误判成
        // 自我读取。其他家族（PG 的 public、SQL Server 的 dbo、MySQL 的库）保持原判定。
        return schemaIdentity(source).equals(schemaIdentity(target));
    }

    private record Endpoint(String host, int port, String database) {
    }

    /**
     * Effective server/database identity for a connection: custom URL first, else the form
     * fields (with the product's default port). Returns null when the URL cannot be parsed
     * and no host field is present.
     */
    private static Endpoint endpoint(DatabaseConfig config) {
        if (config == null) {
            return null;
        }
        String custom = config.getCustomUrl() == null ? "" : config.getCustomUrl().trim();
        if (!custom.isEmpty()) {
            String scheme = custom.toLowerCase(java.util.Locale.ROOT);
            int afterScheme = scheme.indexOf("://");
            if (afterScheme < 0) {
                int oracle = scheme.indexOf("@//");
                if (oracle >= 0) {
                    afterScheme = oracle;          // substring(scheme + 3) skips "@//"
                }
            }
            if (afterScheme >= 0) {
                String rest = custom.substring(afterScheme + 3);
                int end = rest.length();
                for (char delimiter : new char[]{'/', '?', ';'}) {
                    int at = rest.indexOf(delimiter);
                    if (at >= 0 && at < end) {
                        end = at;
                    }
                }
                String authority = rest.substring(0, end);
                int at = authority.lastIndexOf('@');
                if (at >= 0) {
                    authority = authority.substring(at + 1);
                }
                String host = "";
                int port = config.getType() == null || config.getType().getDefaultPort() <= 0
                        ? 0 : config.getType().getDefaultPort();
                if (authority.startsWith("[")) {
                    int close = authority.indexOf(']');
                    if (close > 1) {
                        host = authority.substring(1, close);
                        if (close + 1 < authority.length()
                                && authority.charAt(close + 1) == ':') {
                            try {
                                port = Integer.parseInt(
                                        authority.substring(close + 2).trim());
                            } catch (NumberFormatException ignored) {
                                // use the product default
                            }
                        }
                    }
                } else {
                    int colon = authority.lastIndexOf(':');
                    if (colon >= 0) {
                        host = authority.substring(0, colon);
                        try {
                            port = Integer.parseInt(authority.substring(colon + 1).trim());
                        } catch (NumberFormatException ignored) {
                            // use the product default
                        }
                    } else {
                        host = authority;
                    }
                }
                String database = "";
                int slash = rest.indexOf('/');
                if (slash >= 0 && slash < rest.length()) {
                    database = rest.substring(slash + 1);
                    int q = database.indexOf('?');
                    if (q >= 0) {
                        database = database.substring(0, q);
                    }
                    int semi = database.indexOf(';');
                    if (semi >= 0) {
                        database = database.substring(0, semi);
                    }
                }
                if (database.isBlank()) {
                    database = config.getDatabaseName() == null
                            ? "" : config.getDatabaseName();
                }
                if (!host.isBlank()) {
                    return new Endpoint(host, port, normalized(database));
                }
            }
        }
        String host = normalized(config.getHost());
        if (host.isEmpty()) {
            return null;
        }
        int port = config.getPort() != null ? config.getPort()
                : (config.getType() == null ? 0 : config.getType().getDefaultPort());
        return new Endpoint(host, port, normalized(config.getDatabaseName()));
    }

    /**
     * The schema that actually receives/reads the statements. An explicit {@code schemaName}
     * wins. Oracle-family products (Oracle, DM, YashanDB, Oscar), DB2 and SAP HANA default the
     * session schema to the login user, so a blank schemaName on both connections is NOT the
     * same schema when the users differ. PostgreSQL (public/$user) and SQL Server (dbo) stay
     * conservative: two different users often share the same default schema there, and
     * treating them as distinct could turn a real self-overwrite into an accepted task.
     */
    private static String schemaIdentity(DatabaseConfig config) {
        String explicit = normalized(config.getSchemaName());
        if (!explicit.isEmpty()) {
            return explicit;
        }
        if (config.getType() != null) {
            DatabaseType.DialectFamily family = config.getType().getFamily();
            if (family == DatabaseType.DialectFamily.ORACLE
                    || family == DatabaseType.DialectFamily.DB2
                    || family == DatabaseType.DialectFamily.HANA) {
                return normalized(config.getUsername());
            }
        }
        return "";
    }

    /**
     * Host aliases are common in connection rows (localhost vs 127.0.0.1, a CNAME, a
     * container/service name). Compare resolved addresses as a second chance before deciding
     * two endpoints are different; a DNS failure keeps the conservative string comparison.
     */
    private static boolean sameHost(String left, String right) {
        String a = normalized(left);
        String b = normalized(right);
        if (a.equals(b)) {
            return true;
        }
        if (a.isEmpty() || b.isEmpty()) {
            return false;
        }
        try {
            java.util.Set<String> addressesA = new java.util.LinkedHashSet<>();
            for (java.net.InetAddress address : java.net.InetAddress.getAllByName(a)) {
                addressesA.add(address.getHostAddress());
            }
            for (java.net.InetAddress address : java.net.InetAddress.getAllByName(b)) {
                if (addressesA.contains(address.getHostAddress())) {
                    return true;
                }
            }
        } catch (java.net.UnknownHostException e) {
            // A name that does not resolve cannot be proven distinct either; fall back to
            // the normalized text comparison performed by the caller.
        }
        return false;
    }

    private static String normalized(String value) {
        return value == null ? "" : value.trim().toLowerCase(java.util.Locale.ROOT);
    }

    /**
     * The target schema is concatenated into every statement; an operator-supplied
     * quote/comment/semicolon there would be SQL injection, not just a naming error. Checked
     * on every task/batch reference and again at run time because a connection edit or config
     * import can bypass the form.
     */
    static void validateTargetSchema(DatabaseConfig target) {
        if (target == null) {
            return;
        }
        String schema = target.getSchemaName();
        if (schema == null || schema.isBlank()) {
            return;
        }
        for (String part : schema.trim().split("\\.")) {
            if (!EtlSqlSupport.PLAIN_IDENTIFIER.matcher(part).matches()) {
                throw new IllegalArgumentException("error.etl.targetSchema.invalid");
            }
        }
    }

    /**
     * The checks a incomplete batch member must still pass: name, description, timeout and,
     * when a target table was already typed, its identifier shape. A draft deliberately skips
     * the SQL and connection rules so the operator can add a member first and fill it later;
     * the batch page and precheck keep drafts out of runs.
     */
    static void validateDraftMemberBasics(EtlTask task) {
        if (task.getName() == null || task.getName().isBlank()) {
            throw new IllegalArgumentException("error.etl.name.required");
        }
        if (task.getName().trim().length() > 128) {
            throw new IllegalArgumentException("error.etl.name.tooLong");
        }
        if (task.getDescription() != null && task.getDescription().trim().length() > 512) {
            throw new IllegalArgumentException("error.etl.description.tooLong");
        }
        if (task.getTimeoutSeconds() != null && task.getTimeoutSeconds() < 0) {
            throw new IllegalArgumentException("error.etl.timeout.invalid");
        }
        String target = task.getTargetTable();
        if (target != null && !target.isBlank()) {
            if (target.trim().length() > 256) {
                throw new IllegalArgumentException("error.etl.targetTable.tooLong");
            }
            for (String part : target.trim().split("\\.")) {
                if (!EtlSqlSupport.PLAIN_IDENTIFIER.matcher(part).matches()) {
                    throw new IllegalArgumentException("error.etl.targetTable.invalid");
                }
            }
        }
        // Column lengths still apply to an incomplete draft; otherwise an overlong value
        // would fail only when Hibernate flushes the insert/update.
        if (task.getRangeCondition() != null
                && task.getRangeCondition().trim().length() > 1000) {
            throw new IllegalArgumentException("error.etl.range.tooLong");
        }
        if (task.getUpsertKeyColumns() != null
                && task.getUpsertKeyColumns().trim().length() > 512) {
            throw new IllegalArgumentException("error.etl.upsertKey.tooLong");
        }
        if (task.getResumeKeyColumn() != null
                && task.getResumeKeyColumn().trim().length() > 128) {
            throw new IllegalArgumentException("error.etl.resumeKeyColumn.tooLong");
        }
    }

    static void validateExtraction(EtlTask task, DatabaseConfigService configs) {
        ResolvedConnections pair = resolveConnections(configs,
                task.getSourceDbId(), task.getTargetDbId());
        validateExtractionWithResolved(task, pair.source(), pair.target());
    }

    static void validateExtraction(EtlTask task, DatabaseConfig source, DatabaseConfig target) {
        if (task.getSourceDbId() == null || task.getTargetDbId() == null) {
            throw new IllegalArgumentException("error.etl.connection.required");
        }
        validateResolvedConnections(source, target,
                task.getSourceDbId(), task.getTargetDbId());
        validateExtractionWithResolved(task, source, target);
    }

    private static void validateExtractionWithResolved(EtlTask task, DatabaseConfig source,
                                                       DatabaseConfig target) {
        // A placeholder nothing can answer would otherwise fail on every scheduled run. The
        // Mongo collection and filter are not SQL, so a native source scans only pre/post SQL.
        EtlSqlVariables.validateReferences(task, !isNativeMongo(source));
        if (isNativeMongo(source)) {
            validateMongoExtraction(task);
        } else {
            if (task.getSourceSql() == null || task.getSourceSql().isBlank()) {
                throw new IllegalArgumentException("error.etl.sql.required");
            }
            // Refuse a script that cannot run while the operator is still on the form, rather
            // than repeating the same failure on every scheduled run.
            EtlSqlScript.validate(task.getSourceSql(), source.resolvedFamily());
        }
        if (task.getTargetTable() == null || task.getTargetTable().isBlank()) {
            throw new IllegalArgumentException("error.etl.targetTable.required");
        }
        if (task.getTargetTable().trim().length() > 256) {
            throw new IllegalArgumentException("error.etl.targetTable.tooLong");
        }
        for (String part : task.getTargetTable().trim().split("\\.")) {
            if (!EtlSqlSupport.PLAIN_IDENTIFIER.matcher(part).matches()) {
                throw new IllegalArgumentException("error.etl.targetTable.invalid");
            }
        }
        if (task.getRangeCondition() != null
                && task.getRangeCondition().trim().length() > 1000) {
            throw new IllegalArgumentException("error.etl.range.tooLong");
        }
        if (task.getUpsertKeyColumns() != null
                && task.getUpsertKeyColumns().trim().length() > 512) {
            throw new IllegalArgumentException("error.etl.upsertKey.tooLong");
        }
        if (task.getResumeKeyColumn() != null
                && task.getResumeKeyColumn().trim().length() > 128) {
            throw new IllegalArgumentException("error.etl.resumeKeyColumn.tooLong");
        }
        if (task.getWriteMode() == EtlWriteMode.RANGE_OVERWRITE
                && (task.getRangeCondition() == null || task.getRangeCondition().isBlank())) {
            throw new IllegalArgumentException("error.etl.range.required");
        }
        // TDengine's "(ts, primary key) duplicate overwrites" is not a key-based UPSERT, and
        // its super-table model makes the mode misleading. Refuse it before the operator is
        // asked for keys that would never be used.
        // Same endpoint is fine as long as the query does not read the target table.
        rejectSelfRead(task, source, target);
        if (target.effectiveType() == DatabaseType.IOTDB) {
            IotdbTargetAdapter.requireSupportedWriteMode(task.getWriteModeOrDefault());
        }
        if (target.effectiveType() == DatabaseType.TDENGINE
                && task.getWriteMode() == EtlWriteMode.UPSERT) {
            throw new IllegalArgumentException("error.etl.tdengine.upsert");
        }
        if (task.getWriteMode() == EtlWriteMode.UPSERT) {
            List<String> keys = EtlUpsertSql.parse(task.getUpsertKeyColumns());
            if (keys.isEmpty()) {
                throw new IllegalArgumentException("error.etl.upsertKey.required");
            }
            for (String key : keys) {
                if (!EtlSqlSupport.RESUME_KEY.matcher(key).matches()) {
                    throw new IllegalArgumentException("error.etl.upsertKey.invalid");
                }
            }
        }
        // Only the modes that resume read the key. The form hides the field for the others
        // but still submits it, so a value left there must not block a save over a field the
        // operator can no longer see.
        if (resumable(task)
                && !EtlSqlSupport.RESUME_KEY.matcher(task.getResumeKeyColumn().trim()).matches()) {
            throw new IllegalArgumentException("error.etl.resumeKey.invalid");
        }
        if (!isNativeMongo(source)) {
            validateResumableWrapper(task, source);
        }
    }

    /**
     * The same extraction checks as {@link #validateExtraction}, but the target is a Kafka
     * business sink: there is no target database, schema, DDL or resume checkpoint.
     */
    static void validateKafkaExtraction(EtlTask task, DatabaseConfigService configs) {
        validateKafkaExtraction(task, configs, false);
    }

    /**
     * @param ignoreDatabaseOnlyFields true for the precheck of an unsaved form: hidden
     *                                 database-target fields still submit their old values,
     *                                 and checking them would reject a task that save clears
     *                                 before storing (without mutating the form being shown)
     */
    static void validateKafkaExtraction(EtlTask task, DatabaseConfigService configs,
                                        boolean ignoreDatabaseOnlyFields) {
        DatabaseConfig source = task.getSourceDbId() == null ? null
                : configs.findById(task.getSourceDbId()).orElse(null);
        if (source == null) {
            throw new IllegalArgumentException("error.etl.source.missing");
        }
        EtlSqlVariables.validateReferences(task, !isNativeMongo(source));
        if (isNativeMongo(source)) {
            validateMongoExtraction(task);
        } else {
            if (task.getSourceSql() == null || task.getSourceSql().isBlank()) {
                throw new IllegalArgumentException("error.etl.sql.required");
            }
            EtlSqlScript.validate(task.getSourceSql(), source.resolvedFamily());
        }
        if (task.getTargetTable() == null || task.getTargetTable().isBlank()) {
            throw new IllegalArgumentException("error.etl.kafka.tableRequired");
        }
        if (task.getTargetTable().trim().length() > 256) {
            throw new IllegalArgumentException("error.etl.targetTable.tooLong");
        }
        for (String part : task.getTargetTable().trim().split("\\.")) {
            if (!EtlSqlSupport.PLAIN_IDENTIFIER.matcher(part).matches()) {
                throw new IllegalArgumentException("error.etl.kafka.tableInvalid");
            }
        }
        if (task.getUpsertKeyColumns() != null
                && task.getUpsertKeyColumns().trim().length() > 512) {
            throw new IllegalArgumentException("error.etl.upsertKey.tooLong");
        }
        EtlWriteMode mode = task.getWriteMode() == null
                ? EtlWriteMode.OVERWRITE : task.getWriteMode();
        if (mode != EtlWriteMode.UPSERT && mode != EtlWriteMode.APPEND) {
            throw new IllegalArgumentException("error.etl.kafka.writeMode");
        }
        if (!ignoreDatabaseOnlyFields
                && (task.getPreSql() != null && !task.getPreSql().isBlank()
                        || task.getPostSql() != null && !task.getPostSql().isBlank())) {
            throw new IllegalArgumentException("error.etl.kafka.customSql");
        }
        if (!ignoreDatabaseOnlyFields
                && (task.getResumeKeyColumn() != null && !task.getResumeKeyColumn().isBlank()
                        || task.getRangeCondition() != null
                                && !task.getRangeCondition().isBlank())) {
            throw new IllegalArgumentException("error.etl.kafka.resumeUnsupported");
        }
        List<String> keys = EtlUpsertSql.parse(task.getUpsertKeyColumns());
        if (keys.isEmpty()) {
            throw new IllegalArgumentException("error.etl.upsertKey.required");
        }
        for (String key : keys) {
            if (!EtlSqlSupport.RESUME_KEY.matcher(key).matches()) {
                throw new IllegalArgumentException("error.etl.upsertKey.invalid");
            }
        }
    }

    /**
     * SQL Server and DB2 refuse a top-level {@code WITH} once the extraction sits inside the
     * resume wrapper. Refusing it here keeps the form from saving a task that can only fail at
     * run time, and gives the operator a message that names the cause.
     *
     * <p>A top-level {@code ORDER BY} is not refused: a redundant one is dropped by
     * {@link EtlSqlSupport#derivedTableSource}, and one that carries {@code TOP / OFFSET /
     * FETCH} is legal inside a derived table — rejecting it would refuse statements those
     * products accept.
     */
    static void validateResumableWrapper(EtlTask task, DatabaseConfig source) {
        if (!resumable(task) || source == null || isNativeMongo(source)) {
            return;
        }
        String select = EtlSqlScript.lastStatement(task.getSourceSql(), source.resolvedFamily());
        if (select == null) {
            return;
        }
        // The resume wrapper (SELECT * FROM (<sql>) alias WHERE key > ?) is built for EVERY
        // resumable JDBC extraction, not just SQL Server/DB2. A top-level row limit inside it
        // is evaluated before the watermark: after the first checkpoint every run re-reads
        // the same window, filters all of it out, copies nothing and reports SUCCESS.
        if (EtlSqlScript.hasTopLevelLimitingClause(select, source.resolvedFamily())) {
            throw new IllegalArgumentException("error.etl.resume.limit");
        }
        if (EtlSqlSupport.wrapsAsDerivedTable(source)
                && EtlSqlScript.startsWithWith(select, source.resolvedFamily())) {
            throw new IllegalArgumentException("error.etl.resume.cte");
        }
    }

    private static boolean resumable(EtlTask task) {
        return task.getWriteMode() != null && task.getWriteMode().supportsResume()
                && task.getResumeKeyColumn() != null && !task.getResumeKeyColumn().isBlank();
    }

    static boolean isNativeMongo(DatabaseConfig config) {
        return config != null && config.effectiveType() == DatabaseType.MONGODB_NATIVE;
    }

    private static void validateMongoExtraction(EtlTask task) {
        String collection = task.getSourceCollection();
        if (collection == null || collection.isBlank()) {
            throw new IllegalArgumentException("error.etl.collection.required");
        }
        String trimmed = collection.trim();
        if (trimmed.startsWith("$") || trimmed.indexOf('\0') >= 0
                || trimmed.length() > 255) {
            throw new IllegalArgumentException("error.etl.collection.invalid");
        }
        MongoFilterParser.parse(task.getSourceFilter());
    }
}
