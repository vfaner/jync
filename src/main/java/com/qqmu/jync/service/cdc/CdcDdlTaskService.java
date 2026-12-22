package com.qqmu.jync.service.cdc;

import static com.qqmu.jync.util.CollectionUtil.containsIgnoreCase;

import java.sql.Connection;
import java.sql.SQLException;
import java.time.Instant;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;
import java.util.regex.Pattern;

import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.stereotype.Service;

import com.qqmu.jync.dto.SyncConfig;
import com.qqmu.jync.dto.meta.ColumnMeta;
import com.qqmu.jync.dto.meta.DatabaseMeta;
import com.qqmu.jync.dto.meta.TableMeta;
import com.qqmu.jync.model.CdcPosition;
import com.qqmu.jync.model.ChangeLog;
import com.qqmu.jync.model.DatabaseConfig;
import com.qqmu.jync.model.DatabaseType;
import com.qqmu.jync.model.Project;
import com.qqmu.jync.model.SyncProgress;
import com.qqmu.jync.model.TargetIdentifierCase;
import com.qqmu.jync.repository.ChangeLogRepository;
import com.qqmu.jync.repository.DatabaseConfigRepository;
import com.qqmu.jync.repository.ProjectRepository;
import com.qqmu.jync.service.auth.AccessGuard;
import com.qqmu.jync.service.connection.DataSourceManager;
import com.qqmu.jync.service.monitor.CursorStrategy;
import com.qqmu.jync.service.sync.DataSyncService;
import com.qqmu.jync.service.sync.DdlExecutor;
import com.qqmu.jync.service.sync.SyncContext;
import com.qqmu.jync.service.sync.SyncStateWriter;
import com.qqmu.jync.service.task.SyncContextFactory;
import com.qqmu.jync.util.CurrentActor;
import com.qqmu.jync.util.TargetTableVerifier;

import lombok.extern.slf4j.Slf4j;

/**
 * The DDL tasks a change-log row carries: a skipped CDC DDL opens one, an administrator
 * runs the statement on the target and then replays the rows that were not replicated
 * while the target was behind.
 *
 * <p>Separate from {@code ChangeLogService}, which stays the audit trail: a change-log
 * row records what happened, while a task is work that is still open.
 */
@Slf4j
@Service
public class CdcDdlTaskService {

    private final ChangeLogRepository repository;
    private final ProjectRepository projectRepository;
    private final DatabaseConfigRepository databaseConfigRepository;
    private final DataSourceManager dataSourceManager;
    private final CdcPositionStore positionStore;
    private final CdcConsumerManager cdcConsumerManager;
    private final SyncContextFactory contextFactory;
    private final DataSyncService dataSyncService;
    /**
     * Optional: builds one context per fan-out target so an administrator's DDL also lands
     * on the extra targets. Null in hand-built tests, which keep the single-target path.
     */
    @org.springframework.beans.factory.annotation.Autowired(required = false)
    private com.qqmu.jync.service.fanout.FanoutTargetContextFactory fanoutTargetContexts;
    /** Optional: lets a successful DDL drop the fan-out capture's cached column layouts. */
    @org.springframework.beans.factory.annotation.Autowired(required = false)
    private com.qqmu.jync.service.fanout.FanoutRuntimeRegistry fanoutRuntimes;

    @Autowired
    public CdcDdlTaskService(ChangeLogRepository repository,
                             ProjectRepository projectRepository,
                             DatabaseConfigRepository databaseConfigRepository,
                             DataSourceManager dataSourceManager,
                             CdcPositionStore positionStore,
                             CdcConsumerManager cdcConsumerManager,
                             SyncContextFactory contextFactory,
                             DataSyncService dataSyncService) {
        this.repository = repository;
        this.projectRepository = projectRepository;
        this.databaseConfigRepository = databaseConfigRepository;
        this.dataSourceManager = dataSourceManager;
        this.positionStore = positionStore;
        this.cdcConsumerManager = cdcConsumerManager;
        this.contextFactory = contextFactory;
        this.dataSyncService = dataSyncService;
    }

    /**
     * Whether the statement leaves a data gap behind.
     *
     * <p>Only a clause that adds, renames or retypes a column can leave rows behind that
     * the target never received: the projection drops that column, so its values never reach
     * the target and have to be replayed. A statement that only drops things — or only
     * touches table-level objects and attributes (indexes, constraints, partitions, defaults)
     * — leaves no such gap: there is nothing to bring over, so the task closes as soon as
     * the statement ran.
     */
    static boolean hasColumnGap(String sql) {
        return hasColumnGap(sql, true);
    }

    static boolean hasColumnGap(String sql, boolean backslashEscapes) {
        for (String clause : alterClauses(sql, backslashEscapes)) {
            if (leavesDataGap(clause)) {
                return true;
            }
        }
        return false;
    }

    /** The {@code ADD} sub-clauses that add a table-level object rather than a column. */
    private static final List<String> NON_DATA_ADDITIONS = List.of(
            "INDEX ", "KEY ", "UNIQUE ", "PRIMARY ", "FULLTEXT ", "SPATIAL ",
            "CONSTRAINT ", "FOREIGN ", "CHECK ", "PARTITION ");

    /**
     * Whether one ALTER clause changes the data the projection carries.
     *
     * <p>{@code ADD INDEX}, {@code ADD CONSTRAINT} and {@code ADD PARTITION} add no column
     * value; a default is applied by the database itself, so every value already reached the
     * target. Treating any of them as a gap parked the task in PENDING forever: the replay
     * refuses a task with no recorded table, and after the target was aligned the live column
     * diff finds nothing to name.
     */
    private static boolean leavesDataGap(String clause) {
        String head = clause.trim().toUpperCase(Locale.ROOT);
        if (head.startsWith("ADD ")) {
            String addition = head.substring("ADD ".length()).trim();
            for (String object : NON_DATA_ADDITIONS) {
                if (addition.startsWith(object)) {
                    return false;
                }
            }
            return true;
        }
        if (head.startsWith("MODIFY ") || head.startsWith("CHANGE ")) {
            return true;
        }
        if (head.startsWith("RENAME ")) {
            String target = head.substring("RENAME ".length()).trim();
            // RENAME TO / AS renames the table itself: every value already on the target
            // moved with it, and replaying the old name would find no table. RENAME INDEX,
            // RENAME KEY, RENAME CONSTRAINT and RENAME PARTITION move a table-level object,
            // which carries no data either — Oracle and DM spell constraint and partition
            // renames this way, and treating them as gaps forced a needless full replay of
            // the table. RENAME COLUMN leaves the gap window's rows behind, so it stays a gap.
            return !target.startsWith("TO ") && !target.startsWith("AS ")
                    && !target.startsWith("INDEX ") && !target.startsWith("KEY ")
                    && !target.startsWith("CONSTRAINT ") && !target.startsWith("PARTITION ");
        }
        if (head.startsWith("ALTER ")) {
            String rest = head.substring("ALTER ".length()).trim();
            if (rest.startsWith("INDEX ") || rest.startsWith("CONSTRAINT ")
                    || rest.startsWith("CHECK ") || rest.startsWith("PARTITION ")) {
                return false;
            }
            if (rest.startsWith("COLUMN ")) {
                rest = rest.substring("COLUMN ".length()).trim();
            }
            // ALTER COLUMN c SET DEFAULT: the column name comes first, so the action follows
            // the first token.
            int space = rest.indexOf(' ');
            String action = space < 0 ? "" : rest.substring(space + 1).trim();
            return !action.startsWith("SET DEFAULT") && !action.startsWith("DROP DEFAULT");
        }
        return false;
    }

    /**
     * The columns a plain {@code DROP COLUMN} statement removes.
     *
     * <p>Empty when the statement is not a plain drop — the caller then treats a "column does
     * not exist" error as a real failure instead of as "the target is already aligned".
     */
    static List<String> droppedColumns(String sql) {
        return droppedColumns(sql, true);
    }

    static List<String> droppedColumns(String sql, boolean backslashEscapes) {
        List<String> dropped = new ArrayList<>();
        for (String clause : alterClauses(sql, backslashEscapes)) {
            java.util.regex.Matcher matcher = java.util.regex.Pattern
                    .compile("(?is)^DROP\\s+(?:COLUMN\\s+)?(.+)$").matcher(clause.trim());
            if (!matcher.matches()) {
                return List.of();
            }
            String name = matcher.group(1).trim();
            String upper = name.toUpperCase(Locale.ROOT);
            if (upper.startsWith("INDEX ") || upper.startsWith("KEY ")
                    || upper.startsWith("PRIMARY ") || upper.startsWith("FOREIGN ")
                    || upper.startsWith("CONSTRAINT ") || upper.startsWith("CHECK ")) {
                return List.of();
            }
            dropped.add(firstToken(name));
        }
        return dropped;
    }

    /**
     * The columns a statement adds — the ones whose values the target never received.
     *
     * <p>Only plain columns count: an added index or constraint does not carry data, so it
     * leaves no gap to replay.
     */
    static List<String> addedColumns(String sql) {
        return addedColumns(sql, true);
    }

    static List<String> addedColumns(String sql, boolean backslashEscapes) {
        List<String> added = new ArrayList<>();
        for (String clause : alterClauses(sql, backslashEscapes)) {
            java.util.regex.Matcher matcher = java.util.regex.Pattern
                    .compile("(?is)^ADD\\s+(?:COLUMN\\s+)?(.+)$").matcher(clause.trim());
            if (!matcher.matches()) {
                continue;
            }
            String name = matcher.group(1).trim();
            String upper = name.toUpperCase(Locale.ROOT);
            if (upper.startsWith("INDEX ") || upper.startsWith("KEY ")
                    || upper.startsWith("UNIQUE ") || upper.startsWith("PRIMARY ")
                    || upper.startsWith("CONSTRAINT ") || upper.startsWith("FOREIGN ")
                    || upper.startsWith("CHECK ")) {
                continue;
            }
            added.add(firstToken(name));
        }
        return added;
    }

    /** The first word of a clause fragment, without its identifier quotes. */
    private static String firstToken(String text) {
        String trimmed = text.trim();
        int space = trimmed.indexOf(' ');
        if (space > 0) {
            trimmed = trimmed.substring(0, space);
        }
        return unquoteIdentifier(trimmed);
    }

    /** The statement behind a change-log row's "CDC_SKIPPED_DDL:" prefix. */
    static String stripPrefix(String details) {
        if (details == null) {
            return "";
        }
        String prefix = SyncStateWriter.SKIPPED_DDL_PREFIX;
        return details.startsWith(prefix) ? details.substring(prefix.length()) : details;
    }

    /**
     * A statement supersedes the open tasks that touch the same columns: once the target has
     * been aligned for a column, a task asking for an older change to that column is moot.
     *
     * <p>An ADD followed by a DROP of the same column leaves the target needing neither — and
     * without this, the second ADD would be swallowed by the first one's still-open task and
     * never raise an alert again.
     */
    private void supersedeTasksFor(ChangeLog entry, List<String> columns,
                                   boolean backslashEscapes) {
        if (columns == null || columns.isEmpty()) {
            return;
        }
        // The source statement names the table the stream saw. The executed row's
        // targetDdlSql is already rewritten to the mapped target name, which would never
        // equal the source name on the open tasks.
        String executedTable = alteredTable(stripPrefix(entry.getDetails()));
        for (ChangeLog open : repository.findOpenDdlTasks(entry.getProjectId())) {
            if (open.getId() != null && open.getId().equals(entry.getId())) {
                continue; // the task being executed must not close itself
            }
            String openTable = alteredTable(stripPrefix(open.getDetails()));
            if (executedTable != null && openTable != null
                    && !executedTable.equalsIgnoreCase(openTable)) {
                // Same column name on a different table is a different gap: aligning one
                // table says nothing about the other.
                continue;
            }
            List<String> added = addedColumns(stripPrefix(open.getDetails()), backslashEscapes);
            for (String column : columns) {
                if (!added.isEmpty() && containsIgnoreCase(added, column)) {
                    open.setReplayDone(true);
                    open.setResolutionStatus(ChangeLog.RESOLUTION_PROCESSED);
                    open.setHandledBy(currentActor());
                    open.setHandledAt(Instant.now());
                    repository.save(open);
                    break;
                }
            }
        }
    }


    /** One table identifier, in any of the quoting styles the supported dialects use. */
    private static final String IDENT =
            "(?:`[^`]+`|\"[^\"]+\"|\\[[^\\]]+\\]|[A-Za-z0-9_$]+)";

    /**
     * The statement heads that name a table. Skipped DDL is not always an ALTER: CREATE,
     * DROP, RENAME and TRUNCATE are filed too, and each has to be rewritten before it runs
     * on the target connection.
     */
    private static final String TABLE_HEAD =
            "(?:ALTER|CREATE|DROP)\\s+TABLE\\s+(?:IF\\s+(?:NOT\\s+)?EXISTS\\s+)?"
                    + "|TRUNCATE\\s+(?:TABLE\\s+)?"
                    + "|RENAME\\s+TABLE\\s+";

    /**
     * An index statement names its table after {@code ON}, not right after the head.
     * Leaving it alone runs the statement against the source schema — or, once an admin
     * drops the qualifier by hand, against the unmapped source table name on the target.
     */
    private static final String INDEX_HEAD =
            "(?:CREATE\\s+(?:UNIQUE\\s+|FULLTEXT\\s+|SPATIAL\\s+)?INDEX\\s+"
                    + "(?:IF\\s+NOT\\s+EXISTS\\s+)?"
                    + IDENT + "(?:\\s+USING\\s+[A-Za-z0-9_]+)?\\s+ON\\s+"
                    + "|DROP\\s+INDEX\\s+" + IDENT + "\\s+ON\\s+)";

    /** A CREATE/ALTER/TRUNCATE or an index statement always names exactly one table. */
    private static final String SINGLE_TABLE_HEAD =
            "(?:ALTER|CREATE)\\s+TABLE\\s+(?:IF\\s+(?:NOT\\s+)?EXISTS\\s+)?"
                    + "|TRUNCATE\\s+(?:TABLE\\s+)?"
                    + "|" + INDEX_HEAD;

    /** One identifier, optionally schema-qualified: t, `db`.`t`, db.t, [db].[t]. */
    private static final java.util.regex.Pattern TABLE_IDENTIFIER = java.util.regex.Pattern.compile(
            "^(?:" + IDENT + ")(?:\\s*\\.\\s*(?:" + IDENT + "))?");

    /**
     * The table a DDL statement changes, without its schema qualifier.
     *
     * <p>When neither the running consumer nor the live column diff can name the affected
     * tables, the statement itself still says which table's rows were omitted meanwhile.
     * For {@code RENAME TABLE} this is the old name — the one the sync and its mapping
     * know; a multi-table {@code DROP} names its first table.
     */
    static String alteredTable(String sql) {
        String statement = CdcDdlStatements.stripLeadingNoise(sql).trim();
        java.util.regex.Matcher matcher = java.util.regex.Pattern
                .compile("(?is)^(?:(?:" + TABLE_HEAD + ")|(?:" + INDEX_HEAD + "))(.+)$")
                .matcher(statement);
        if (!matcher.matches()) {
            return null;
        }
        java.util.regex.Matcher identifier = TABLE_IDENTIFIER.matcher(matcher.group(1).trim());
        if (!identifier.find()) {
            return null;
        }
        String name = identifier.group();
        int dot = name.lastIndexOf('.');
        if (dot >= 0) {
            name = name.substring(dot + 1);
        }
        name = unquoteIdentifier(name.trim());
        return name.isBlank() ? null : name;
    }

    /**
     * Whether the execute path knows how to rewrite the statement's head.
     *
     * <p>Only table statements and index statements do: both carry their table token where
     * the schema and mapping rules look for it. Everything else is refused rather than run
     * verbatim against the target.
     */
    static boolean isSupportedStatement(String sql) {
        String statement = CdcDdlStatements.stripLeadingNoise(sql);
        return java.util.regex.Pattern
                .compile("(?is)^(?:(?:" + TABLE_HEAD + ")|(?:" + INDEX_HEAD + "))")
                .matcher(statement).find();
    }

    /** The schema qualifier in front of the table a statement head names, or null. */
    static String qualifiedSchema(String sql) {
        String statement = CdcDdlStatements.stripLeadingNoise(sql);
        java.util.regex.Matcher head = java.util.regex.Pattern
                .compile("(?is)^(?:(?:" + TABLE_HEAD + ")|(?:" + INDEX_HEAD + "))(.+)$")
                .matcher(statement);
        if (!head.matches()) {
            return null;
        }
        java.util.regex.Matcher qualified = java.util.regex.Pattern
                .compile("(?is)^\\s*(" + IDENT + ")\\s*\\.\\s*" + IDENT)
                .matcher(head.group(1));
        return qualified.find() ? unquoteIdentifier(qualified.group(1)) : null;
    }

    /**
     * The one table a statement names, or null when its shape may name several.
     *
     * <p>Used to tell whether the statement can only touch a table the project syncs. A
     * {@code DROP TABLE} list or a {@code RENAME} returns null: deciding from one name
     * could drop a change to another selected table.
     */
    static String exclusivelyNamedTable(String sql) {
        String statement = CdcDdlStatements.stripLeadingNoise(sql);
        java.util.regex.Matcher head = java.util.regex.Pattern
                .compile("(?is)^(?:" + SINGLE_TABLE_HEAD + ")(.+)$")
                .matcher(statement);
        if (!head.matches()) {
            return null;
        }
        java.util.regex.Matcher identifier = TABLE_IDENTIFIER.matcher(head.group(1).trim());
        if (!identifier.find()) {
            return null;
        }
        String name = identifier.group();
        int dot = name.lastIndexOf('.');
        name = unquoteIdentifier(dot >= 0 ? name.substring(dot + 1) : name);
        return name.isBlank() ? null : name;
    }

    /**
     * Every table a DDL statement names, without schema qualifiers; a single table for the
     * shapes handled by {@link #exclusivelyNamedTable(String)}, and every reference for
     * multi-table {@code DROP TABLE} / {@code RENAME TABLE}. Empty when the shape cannot be
     * parsed completely, so callers never act on a partial list.
     */
    static List<String> namedTables(String sql) {
        String single = exclusivelyNamedTable(sql);
        if (single != null) {
            return List.of(single);
        }
        String statement = CdcDdlStatements.stripLeadingNoise(sql).trim();
        while (statement.endsWith(";")) {
            statement = statement.substring(0, statement.length() - 1).trim();
        }
        java.util.regex.Matcher rename = java.util.regex.Pattern
                .compile("(?is)^RENAME\\s+TABLE\\s+(.+)$").matcher(statement);
        if (rename.matches()) {
            List<String> result = new ArrayList<>();
            for (String part : splitTopLevelComma(rename.group(1))) {
                java.util.regex.Matcher pair = java.util.regex.Pattern
                        .compile("(?is)^(.+?)\\s+TO\\s+(.+)$").matcher(part.trim());
                if (!pair.matches()) {
                    return List.of();
                }
                String from = tableNameOf(pair.group(1));
                String to = tableNameOf(pair.group(2));
                if (from == null || to == null) {
                    return List.of();
                }
                addTableName(result, from);
                addTableName(result, to);
            }
            return result;
        }
        java.util.regex.Matcher drop = java.util.regex.Pattern
                .compile("(?is)^DROP\\s+TABLE\\s+(?:IF\\s+EXISTS\\s+)?(.+)$")
                .matcher(statement);
        if (drop.matches()) {
            List<String> result = new ArrayList<>();
            for (String part : splitTopLevelComma(drop.group(1))) {
                String name = tableNameOf(part);
                if (name == null) {
                    return List.of();
                }
                addTableName(result, name);
            }
            return result;
        }
        return List.of();
    }

    /**
     * True when any table reference in a DDL statement resolves to {@code sourceSchema}
     * (taking unqualified references as {@code defaultSchema}). Multi-table DROP/RENAME
     * statements are checked across ALL references instead of only the first one.
     */
    static boolean touchesSchema(String sql, String defaultSchema, String sourceSchema) {
        if (sourceSchema == null || sourceSchema.isBlank()) {
            return true;
        }
        String statement = CdcDdlStatements.stripLeadingNoise(sql).trim();
        while (statement.endsWith(";")) {
            statement = statement.substring(0, statement.length() - 1).trim();
        }
        List<String> refs = new ArrayList<>();
        java.util.regex.Matcher rename = java.util.regex.Pattern
                .compile("(?is)^RENAME\\s+TABLE\\s+(.+)$").matcher(statement);
        if (rename.matches()) {
            for (String part : splitTopLevelComma(rename.group(1))) {
                java.util.regex.Matcher pair = java.util.regex.Pattern
                        .compile("(?is)^(.+?)\\s+TO\\s+(.+)$").matcher(part.trim());
                if (pair.matches()) {
                    refs.add(pair.group(1));
                    refs.add(pair.group(2));
                }
            }
        } else {
            java.util.regex.Matcher drop = java.util.regex.Pattern
                    .compile("(?is)^DROP\\s+TABLE\\s+(?:IF\\s+EXISTS\\s+)?(.+)$")
                    .matcher(statement);
            if (drop.matches()) {
                refs.addAll(splitTopLevelComma(drop.group(1)));
            }
        }
        if (refs.isEmpty()) {
            String schema = qualifiedSchema(statement);
            String resolved = schema == null || schema.isBlank() ? defaultSchema : schema;
            return resolved == null || resolved.isBlank()
                    || resolved.equalsIgnoreCase(sourceSchema);
        }
        for (String ref : refs) {
            String schema = tableSchemaOf(ref);
            String resolved = schema == null || schema.isBlank() ? defaultSchema : schema;
            if (resolved == null || resolved.isBlank()
                    || resolved.equalsIgnoreCase(sourceSchema)) {
                return true;
            }
        }
        return false;
    }

    private static String tableSchemaOf(String reference) {
        java.util.regex.Matcher m = java.util.regex.Pattern
                .compile("(?is)^(" + IDENT + ")(?:\\s*\\.\\s*(" + IDENT + "))?$")
                .matcher(reference.trim());
        if (!m.matches() || m.group(2) == null) {
            return null;
        }
        return unquoteIdentifier(m.group(1));
    }

    private static String tableNameOf(String reference) {
        java.util.regex.Matcher m = java.util.regex.Pattern
                .compile("(?is)^(" + IDENT + ")(?:\\s*\\.\\s*(" + IDENT + "))?$")
                .matcher(reference.trim());
        if (!m.matches()) {
            return null;
        }
        String raw = m.group(2) != null ? m.group(2) : m.group(1);
        String name = unquoteIdentifier(raw);
        return name.isBlank() ? null : name;
    }

    private static void addTableName(List<String> tables, String name) {
        for (String existing : tables) {
            if (existing.equalsIgnoreCase(name)) {
                return;
            }
        }
        tables.add(name);
    }

    private static List<String> splitTopLevelComma(String text) {
        List<String> parts = new ArrayList<>();
        StringBuilder current = new StringBuilder();
        char closingQuote = 0;
        for (int i = 0; i < text.length(); i++) {
            char c = text.charAt(i);
            if (closingQuote != 0) {
                current.append(c);
                if (c == closingQuote) {
                    if (closingQuote != ']' && i + 1 < text.length()
                            && text.charAt(i + 1) == closingQuote) {
                        current.append(text.charAt(++i));
                    } else {
                        closingQuote = 0;
                    }
                }
            } else if (c == '`' || c == '"' || c == '[') {
                closingQuote = c == '[' ? ']' : c;
                current.append(c);
            } else if (c == ',') {
                parts.add(current.toString());
                current.setLength(0);
            } else {
                current.append(c);
            }
        }
        parts.add(current.toString());
        return parts;
    }

    /** The ALTER TABLE clauses, split on the commas that separate them. */
    static List<String> alterClauses(String sql) {
        return alterClauses(sql, true);
    }

    /**
     * @param backslashEscapes whether a backslash escapes the next character inside a string
     *                         literal. MySQL does; Oracle, DM, SQL Server and PostgreSQL end
     *                         the literal at the quote, so {@code DEFAULT 'C:\'} really is
     *                         followed by the next clause separator.
     */
    static List<String> alterClauses(String sql, boolean backslashEscapes) {
        String statement = CdcDdlStatements.stripLeadingNoise(sql).trim();
        java.util.regex.Matcher matcher = java.util.regex.Pattern
                .compile("(?is)^ALTER\\s+TABLE\\s+(?:IF\\s+(?:NOT\\s+)?EXISTS\\s+)?(.+)$")
                .matcher(statement);
        if (!matcher.matches()) {
            return List.of();
        }
        String rest = matcher.group(1).trim();
        // The table identifier is not a clause. Without stripping it, the first clause still
        // carries the table name and an "ADD COLUMN" at its head is never recognised — a
        // single-clause ADD would be mistaken for a harmless DROP and the task would close
        // right after the DDL, leaving the new column's values unreplicated.
        java.util.regex.Matcher identifier = TABLE_IDENTIFIER.matcher(rest);
        if (identifier.find()) {
            rest = rest.substring(identifier.end()).trim();
        }
        return splitAlterClauses(rest, backslashEscapes);
    }

    /** Splits the clause list of an ALTER TABLE statement on top-level commas. */
    static List<String> splitAlterClauses(String rest, boolean backslashEscapes) {
        List<String> clauses = new ArrayList<>();
        StringBuilder current = new StringBuilder();
        char quote = 0;
        boolean inBacktick = false;
        int depth = 0;
        for (int i = 0; i < rest.length(); i++) {
            char c = rest.charAt(i);
            if (inBacktick) {
                inBacktick = c != '`';
                current.append(c);
                continue;
            }
            if (c == '`') {
                inBacktick = true;
                current.append(c);
                continue;
            }
            if (quote != 0) {
                if (backslashEscapes && c == '\\' && i + 1 < rest.length()) {
                    // MySQL keeps backslash escapes inside string literals; the escaped
                    // character must not close the quote and expose its comma as a clause
                    // boundary. Other dialects have no such escape in a quoted literal.
                    current.append(c).append(rest.charAt(++i));
                    continue;
                }
                if (c == quote) {
                    quote = 0;
                }
                current.append(c);
                continue;
            }
            if (c == '\'' || c == '"') {
                quote = c;
                current.append(c);
                continue;
            }
            if (c == '(') {
                depth++;
            } else if (c == ')' && depth > 0) {
                depth--;
            }
            // Commas inside a type or a value list — DECIMAL(10,2), ENUM('a','b') —
            // separate parts of the same clause, not clauses.
            if (c == ',' && depth == 0) {
                clauses.add(current.toString().trim());
                current.setLength(0);
                continue;
            }
            current.append(c);
        }
        if (!current.isEmpty()) {
            clauses.add(current.toString().trim());
        }
        return clauses;
    }

    private static String unquoteIdentifier(String name) {
        String trimmed = name.trim();
        if (trimmed.length() >= 2) {
            char first = trimmed.charAt(0);
            char last = trimmed.charAt(trimmed.length() - 1);
            if ((first == '`' && last == '`') || (first == '"' && last == '"')
                    || (first == '[' && last == ']')) {
                return trimmed.substring(1, trimmed.length() - 1);
            }
        }
        return trimmed;
    }

    /**
     * MySQL's "Can't DROP 'x'; check that column/key exists" (1091): the object is not on
     * the target, so a plain drop has nothing left to remove — the target is already in the
     * state the statement asks for.
     */
    /** Oracle family: no {@code DROP ... IF EXISTS}, so a missing object is caught instead. */
    /**
     * Applies the same (already validated) statement to every extra fan-out target. The
     * primary target was aligned before this runs, so a failure here leaves the project in a
     * half-aligned state on purpose: the row is marked FAILED with the failing target named,
     * and the retry is idempotent (the primary side accepts "duplicate column" as success).
     *
     * <p>Statements are rewritten per target — schema qualifier, identifier quotes and the
     * project's table mapping — so a MySQL primary and a same-family extra both accept it.
     * A cross-engine extra whose syntax differs fails visibly instead of being skipped.
     */
    private void invalidateFanoutBindings(Long projectId) {
        com.qqmu.jync.service.fanout.FanoutRuntime runtime =
                fanoutRuntimes == null ? null : fanoutRuntimes.get(projectId);
        if (runtime != null) {
            runtime.invalidateBindings();
        }
    }

    private List<String> applyToFanoutTargets(Project project, String rawStatement,
                                             SyncConfig config, boolean backslashEscapes) {
        if (fanoutTargetContexts == null || config == null
                || config.getFanoutTargetDbIds() == null
                || config.getFanoutTargetDbIds().isEmpty()) {
            return List.of();
        }
        List<String> failures = new ArrayList<>();
        for (Long targetId : config.getFanoutTargetDbIds()) {
            String name = databaseConfigRepository.findById(targetId)
                    .map(DatabaseConfig::getName).orElse("#" + targetId);
            try {
                executeOnFanoutTarget(project, targetId, rawStatement, config,
                        backslashEscapes);
            } catch (Exception e) {
                log.warn("Fan-out target {} did not accept the DDL '{}': {}",
                        name, rawStatement, e.toString());
                failures.add(name + ": " + brief(e, 300));
            }
        }
        return failures;
    }

    private void executeOnFanoutTarget(Project project, Long targetId, String rawStatement,
                                       SyncConfig config, boolean backslashEscapes)
            throws SQLException {
        SyncContext targetCtx = fanoutTargetContexts.build(project, targetId, "ddl-align",
                () -> true);
        DatabaseConfig extra = targetCtx.getTargetConfig();
        try (Connection connection = dataSourceManager.getConnection(extra)) {
            String identifierQuote = com.qqmu.jync.util.JdbcUtil.identifierQuote(connection);
            String statement = targetize(rawStatement,
                    executionSchema(extra, connection), identifierQuote);
            statement = retargetTables(statement, targetTableMapper(config, extra),
                    identifierQuote, true);
            statement = retargetAlterColumns(statement, config, extra, identifierQuote,
                    backslashEscapes);
            statement = retargetIndexStatement(statement, config, extra, identifierQuote);
            if (com.qqmu.jync.util.DdlIfExists.isDropTableOrView(rawStatement)) {
                statement = oracleFamily(extra)
                        ? com.qqmu.jync.util.DdlIfExists.remove(statement)
                        : com.qqmu.jync.util.DdlIfExists.add(statement);
            }
            try {
                new DdlExecutor(connection).executeIdempotentCreate(statement);
            } catch (SQLException e) {
                // Same end-state semantics as the primary: dropping something the extra
                // target never had is success, not a failure that keeps the task red.
                boolean dropStatement =
                        com.qqmu.jync.util.DdlIfExists.isDropTableOrView(rawStatement);
                boolean droppedColumnAbsent = !droppedColumns(rawStatement, backslashEscapes)
                        .isEmpty() && isMissingObject(e);
                if ((dropStatement && isMissingDropTarget(e)) || droppedColumnAbsent) {
                    log.info("Fan-out target {} does not have the object of '{}' — the DDL"
                            + " has nothing to remove there", extra.getName(), rawStatement);
                } else {
                    throw e;
                }
            }
        }
    }

    private static boolean oracleFamily(DatabaseConfig target) {
        DatabaseType type = target == null ? null : target.effectiveType();
        return type != null
                && type.getFamily() == DatabaseType.DialectFamily.ORACLE;
    }


    /**
     * Maps a source table name to the physical target name the sync itself creates: the
     * project's mapping plus target case policy, including Oracle-family folding of bare
     * names under AUTO. Passing this to {@link #retargetTables} with quoteAll keeps DDL tasks
     * addressing the exact object the write path uses.
     */
    private static java.util.function.UnaryOperator<String> targetTableMapper(
            SyncConfig config, DatabaseConfig target) {
        return source -> {
            String mapped = config.targetTableName(source);
            if (mapped != null && target != null && oracleFamily(target)
                    && config.effectiveTargetIdentifierCase() == TargetIdentifierCase.AUTO) {
                mapped = mapped.toUpperCase(Locale.ROOT);
            }
            return mapped;
        };
    }

    /**
     * Whether a DROP failed only because the object was already gone: MySQL 1051/1091,
     * Oracle/DM 942, SQL Server 3701, and the standard-state spellings of the same fact.
     */
    static boolean isMissingDropTarget(SQLException failure) {
        return anySqlFailure(failure, current -> {
            int code = current.getErrorCode();
            if (code == 1051 || code == 1091 || code == 942 || code == 3701) {
                return true;
            }
            String state = current.getSQLState();
            return "42P01".equals(state) || "42S02".equals(state);
        });
    }

    static boolean isMissingObject(SQLException failure) {
        // A DROP COLUMN for a column the target never had: MySQL 1091, Oracle / Dameng
        // ORA-00904 (904), SQL Server 4924, PostgreSQL 42703. Cross-engine extras are a
        // documented fan-out shape, so the fallback must not be MySQL-only.
        return anySqlFailure(failure, current -> {
            int code = current.getErrorCode();
            if (code == 1091 || code == 904 || code == 4924) {
                return true;
            }
            return "42703".equals(current.getSQLState());
        });
    }

    /**
     * Walks both the next-exception chain and the cause chain. {@code DdlExecutor} wraps the
     * driver failure in a new SQLException whose own code is 0 ("DDL failed: … -> …"); only
     * following the cause reaches the real 1091/1051/942 that says "already gone".
     */
    private static boolean anySqlFailure(SQLException failure,
                                         java.util.function.Predicate<SQLException> match) {
        java.util.Set<Throwable> seen = java.util.Collections.newSetFromMap(
                new java.util.IdentityHashMap<>());
        java.util.Deque<Throwable> queue = new java.util.ArrayDeque<>();
        queue.add(failure);
        while (!queue.isEmpty()) {
            Throwable current = queue.poll();
            if (current == null || !seen.add(current)) {
                continue;
            }
            if (current instanceof SQLException sql && match.test(sql)) {
                return true;
            }
            if (current.getCause() != null && current.getCause() != current) {
                queue.add(current.getCause());
            }
            if (current instanceof SQLException sql && sql.getNextException() != null
                    && sql.getNextException() != current) {
                queue.add(sql.getNextException());
            }
        }
        return false;
    }

    /**
     * What the page needs right after the administrator ran the DDL: whether the task
     * still has rows to replay, and which tables/columns those rows belong to.
     */
    public record DdlTaskOutcome(boolean needsReplay, String affectedTables) { }

    private static boolean needsReplay(ChangeLog entry) {
        return Boolean.TRUE.equals(entry.getDdlExecuted())
                && !Boolean.TRUE.equals(entry.getReplayDone())
                && !ChangeLog.RESOLUTION_PROCESSED.equals(entry.getResolutionStatus());
    }

    /**
     * Applies only the safe CDC DDL subset automatically: ALTER TABLE ... ADD COLUMN with
     * every added column nullable and free of key/identity/generated clauses. The project
     * switch must be on, and fan-out projects stay manual in this version. Any failure leaves
     * the existing PENDING task untouched for an administrator.
     */
    public void tryAutoAddColumn(Long logId, String sql) {
        if (logId == null || sql == null || sql.isBlank()) {
            return;
        }
        ChangeLog entry = repository.findById(logId).orElse(null);
        if (entry == null
                || !SyncStateWriter.SKIPPED_DDL_PREFIX.equals(
                        entry.getDetails() == null ? null
                                : entry.getDetails().substring(0,
                                        Math.min(SyncStateWriter.SKIPPED_DDL_PREFIX.length(),
                                                entry.getDetails().length())))
                || !ChangeLog.RESOLUTION_PENDING.equals(entry.getResolutionStatus())
                || Boolean.TRUE.equals(entry.getDdlExecuted())) {
            return;
        }
        Project project = projectRepository.findById(entry.getProjectId()).orElse(null);
        if (project == null) {
            return;
        }
        SyncConfig config = contextFactory == null ? null : contextFactory.parseConfig(project);
        if (config == null || !config.isCdcAutoAddColumns()
                || (config.getFanoutTargetDbIds() != null
                        && !config.getFanoutTargetDbIds().isEmpty())
                || project.getTargetDbId() == null) {
            return;
        }
        boolean backslash = backslashEscapes(project);
        if (!isAutoAddNullableColumn(sql, backslash)) {
            return;
        }
        DatabaseConfig target = databaseConfigRepository.findById(project.getTargetDbId())
                .orElse(null);
        if (target == null) {
            return;
        }
        try (Connection connection = dataSourceManager.getConnection(target)) {
            String identifierQuote = com.qqmu.jync.util.JdbcUtil.identifierQuote(connection);
            String statement = targetize(sql, executionSchema(target, connection),
                    identifierQuote);
            statement = retargetTables(statement, targetTableMapper(config, target),
                    identifierQuote, true);
            statement = retargetAlterColumns(statement, config, target, identifierQuote,
                    backslash);
            new DdlExecutor(connection).executeIdempotentCreate(statement);
            entry.setTargetDdlSql(statement);
            entry.setDdlExecuted(true);
            entry.setHandledBy("auto");
            entry.setHandledAt(Instant.now());
            entry.setErrorDetail(null);
            // Same rule as the manual path: an ADD COLUMN leaves the values written while
            // the target lacked that column unreplicated. Marking the task processed here
            // would close that gap without replaying it, leaving NULLs in the target that
            // nothing ever repairs. Keep the task PENDING for the replay.
            boolean gap = hasColumnGap(statement, backslash);
            if (gap) {
                entry.setReplayDone(false);
                entry.setResolutionStatus(ChangeLog.RESOLUTION_PENDING);
                recordGapBounds(entry);
                if (parseAffectedTables(entry.getAffectedTables()).isEmpty()) {
                    entry.setReplayDone(true);
                    entry.setAffectedTables(null);
                    entry.setResolutionStatus(ChangeLog.RESOLUTION_PROCESSED);
                }
            } else {
                entry.setReplayDone(true);
                entry.setAffectedTables(null);
                entry.setResolutionStatus(ChangeLog.RESOLUTION_PROCESSED);
            }
            repository.save(entry);
            CdcRuntimeStats live = statsFor(entry.getProjectId());
            if (live != null) {
                live.invalidateTargetColumns();
            }
            invalidateFanoutBindings(entry.getProjectId());
            log.info("Auto-applied CDC DDL for project {}{}: {}", entry.getProjectId(),
                    entry.getReplayDone() ? "" : " (row replay still pending)", statement);
        } catch (SQLException | RuntimeException e) {
            log.warn("Auto-apply of CDC DDL for project {} failed; leaving the task"
                    + " pending: {}", entry.getProjectId(), e.toString());
        }
    }

    /**
     * Rewrites column identifiers in simple ALTER TABLE clauses into the project's target
     * case policy, quoted for the target connection. Only the leading identifier positions
     * of ADD/DROP/MODIFY/ALTER/CHANGE/RENAME COLUMN are touched; expressions, defaults and
     * unrecognized clauses are left exactly as written. Without this, an unquoted source
     * column on a case-converted target (for example PG UPPER creating "NEW_COL") landed as
     * a differently-cased column the write path never addressed.
     */
    static String retargetAlterColumns(String sql, SyncConfig config,
                                       DatabaseConfig target, String identifierQuote,
                                       boolean backslashEscapes) {
        if (sql == null || config == null || target == null
                || identifierQuote == null || identifierQuote.isEmpty()) {
            return sql;
        }
        String statement = CdcDdlStatements.stripLeadingNoise(sql).trim();
        java.util.regex.Matcher head = java.util.regex.Pattern
                .compile("(?is)^(\\s*ALTER\\s+TABLE\\s+(?:IF\\s+(?:NOT\\s+)?EXISTS\\s+)?"
                        + "(?:" + IDENT + ")(?:\\s*\\.\\s*(?:" + IDENT + "))?\\s+)(.+)$")
                .matcher(statement);
        if (!head.matches()) {
            return sql;
        }
        List<String> clauses = splitAlterClauses(head.group(2).trim(), backslashEscapes);
        if (clauses.isEmpty()) {
            return sql;
        }
        List<String> rewritten = new ArrayList<>(clauses.size());
        boolean changed = false;
        for (String clause : clauses) {
            String converted = retargetAlterClause(clause, config, target, identifierQuote);
            if (converted == null) {
                return sql;
            }
            if (!converted.equals(clause)) {
                changed = true;
            }
            rewritten.add(converted);
        }
        return changed ? head.group(1) + String.join(", ", rewritten) : sql;
    }

    /** One ALTER clause; null when the clause shape is not one this rewriter understands. */
    private static String retargetAlterClause(String clause, SyncConfig config,
                                              DatabaseConfig target, String identifierQuote) {
        java.util.regex.Matcher add = java.util.regex.Pattern
                .compile("(?is)^(\\s*(?:ADD|DROP|MODIFY|ALTER)\\s+(?:COLUMN\\s+)?)("
                        + IDENT + ")(.*)$")
                .matcher(clause);
        if (add.matches()) {
            String token = unquoteIdentifier(add.group(2));
            String upper = token.toUpperCase(Locale.ROOT);
            if ("INDEX".equals(upper) || "KEY".equals(upper) || "UNIQUE".equals(upper)
                    || "PRIMARY".equals(upper) || "FULLTEXT".equals(upper)
                    || "SPATIAL".equals(upper) || "CONSTRAINT".equals(upper)
                    || "FOREIGN".equals(upper) || "CHECK".equals(upper)
                    || "PARTITION".equals(upper)) {
                String indexed = retargetIndexAlterClause(clause, config, target,
                        identifierQuote);
                return indexed == null ? clause : indexed;
            }
            if (clause.trim().toUpperCase(Locale.ROOT).startsWith("MODIFY")
                    && add.group(3).trim().startsWith("(")) {
                return null;
            }
            return add.group(1) + targetColumnIdentifier(token, config, target,
                    identifierQuote) + add.group(3);
        }
        java.util.regex.Matcher change = java.util.regex.Pattern
                .compile("(?is)^(\\s*CHANGE\\s+(?:COLUMN\\s+)?)(" + IDENT + ")(\\s+)("
                        + IDENT + ")(.*)$")
                .matcher(clause);
        if (change.matches()) {
            return change.group(1)
                    + targetColumnIdentifier(unquoteIdentifier(change.group(2)), config,
                            target, identifierQuote)
                    + change.group(3)
                    + targetColumnIdentifier(unquoteIdentifier(change.group(4)), config,
                            target, identifierQuote)
                    + change.group(5);
        }
        java.util.regex.Matcher rename = java.util.regex.Pattern
                .compile("(?is)^(\\s*RENAME\\s+COLUMN\\s+)(" + IDENT
                        + ")(\\s+TO\\s+)(" + IDENT + ")(.*)$")
                .matcher(clause);
        if (rename.matches()) {
            return rename.group(1)
                    + targetColumnIdentifier(unquoteIdentifier(rename.group(2)), config,
                            target, identifierQuote)
                    + rename.group(3)
                    + targetColumnIdentifier(unquoteIdentifier(rename.group(4)), config,
                            target, identifierQuote)
                    + rename.group(5);
        }
        return null;
    }

    /**
     * Rewrites CREATE / DROP INDEX statements under the target case policy: the index name
     * always, and the column list when every item is a plain column reference (optionally
     * with a prefix length or ASC/DESC). Expression indexes are left untouched.
     */
    static String retargetIndexStatement(String sql, SyncConfig config,
                                         DatabaseConfig target, String identifierQuote) {
        if (sql == null || config == null || target == null
                || identifierQuote == null || identifierQuote.isEmpty()) {
            return sql;
        }
        String statement = CdcDdlStatements.stripLeadingNoise(sql).trim();
        java.util.regex.Matcher create = java.util.regex.Pattern
                .compile("(?is)^(\\s*CREATE\\s+(?:UNIQUE\\s+|FULLTEXT\\s+|SPATIAL\\s+)?"
                        + "INDEX\\s+)(" + IDENT + ")(\\s+ON\\s+)((?:" + IDENT
                        + ")(?:\\s*\\.\\s*(?:" + IDENT + "))?)(\\s*)"
                        + "(?:(USING\\s+[A-Za-z0-9_]+)\\s*)?(\\(.*)$")
                .matcher(statement);
        if (create.matches()) {
            String rest = create.group(7);
            int close = closingParen(rest);
            if (close < 0) {
                return sql;
            }
            String cols = retargetSimpleColumnList(rest.substring(1, close), config, target,
                    identifierQuote);
            if (cols == null) {
                return sql;
            }
            String using = create.group(6) == null ? "" : create.group(6) + " ";
            return create.group(1) + targetColumnIdentifier(
                    unquoteIdentifier(create.group(2)), config, target, identifierQuote)
                    + create.group(3) + create.group(4) + create.group(5) + using
                    + "(" + cols + ")" + rest.substring(close + 1);
        }
        java.util.regex.Matcher drop = java.util.regex.Pattern
                .compile("(?is)^(\\s*DROP\\s+INDEX\\s+)(" + IDENT + ")(\\s+ON\\s+.+)$")
                .matcher(statement);
        if (drop.matches()) {
            return drop.group(1) + targetColumnIdentifier(
                    unquoteIdentifier(drop.group(2)), config, target, identifierQuote)
                    + drop.group(3);
        }
        return sql;
    }

    /** Rewrites an ADD INDEX / KEY / UNIQUE / PRIMARY KEY clause's name and plain columns. */
    private static String retargetIndexAlterClause(String clause, SyncConfig config,
                                                   DatabaseConfig target,
                                                   String identifierQuote) {
        java.util.regex.Matcher index = java.util.regex.Pattern
                .compile("(?is)^(\\s*ADD\\s+(?:(?:UNIQUE|FULLTEXT|SPATIAL)\\s+)?"
                        + "(?:INDEX|KEY)\\s+)(?:(" + IDENT + ")(\\s+))?(\\(.*)$")
                .matcher(clause);
        if (index.matches()) {
            String rest = index.group(4);
            int close = closingParen(rest);
            if (close < 0) {
                return null;
            }
            String cols = retargetSimpleColumnList(rest.substring(1, close), config, target,
                    identifierQuote);
            if (cols == null) {
                return null;
            }
            String name = index.group(2) == null ? ""
                    : targetColumnIdentifier(unquoteIdentifier(index.group(2)), config,
                            target, identifierQuote) + index.group(3);
            return index.group(1) + name + "(" + cols + ")" + rest.substring(close + 1);
        }
        java.util.regex.Matcher constraint = java.util.regex.Pattern
                .compile("(?is)^(\\s*ADD\\s+(?:CONSTRAINT\\s+(" + IDENT + ")\\s+)?"
                        + "(?:PRIMARY\\s+KEY|UNIQUE(?:\\s+(?:INDEX|KEY))?)\\s*)(\\(.*)$")
                .matcher(clause);
        if (constraint.matches()) {
            String rest = constraint.group(3);
            int close = closingParen(rest);
            if (close < 0) {
                return null;
            }
            String cols = retargetSimpleColumnList(rest.substring(1, close), config, target,
                    identifierQuote);
            if (cols == null) {
                return null;
            }
            String head = constraint.group(1);
            if (constraint.group(2) != null) {
                String constraintName = targetColumnIdentifier(
                        unquoteIdentifier(constraint.group(2)), config, target,
                        identifierQuote);
                head = clause.substring(0, constraint.start(2)) + constraintName
                        + clause.substring(constraint.end(2), constraint.start(3));
            }
            return head + "(" + cols + ")" + rest.substring(close + 1);
        }
        return null;
    }

    /** Rewrites a comma-separated list of simple column references, or null if complex. */
    private static String retargetSimpleColumnList(String body, SyncConfig config,
                                                   DatabaseConfig target,
                                                   String identifierQuote) {
        List<String> parts = splitAlterClauses(body, true);
        if (parts.isEmpty()) {
            return null;
        }
        List<String> rewritten = new ArrayList<>(parts.size());
        java.util.regex.Matcher simple = java.util.regex.Pattern
                .compile("(?is)^(\\s*)(" + IDENT + ")(\\s*(?:\\(\\s*\\d+\\s*\\))?)"
                        + "(\\s+(?:ASC|DESC))?(\\s*)$")
                .matcher("");
        for (String part : parts) {
            simple.reset(part);
            if (!simple.matches()) {
                return null;
            }
            rewritten.add(simple.group(1) + targetColumnIdentifier(
                    unquoteIdentifier(simple.group(2)), config, target, identifierQuote)
                    + simple.group(3) + (simple.group(4) == null ? "" : simple.group(4))
                    + simple.group(5));
        }
        return String.join(", ", rewritten);
    }

    /** Index of the closing parenthesis matching text.charAt(0)=='('; -1 when unbalanced. */
    private static int closingParen(String text) {
        int depth = 0;
        char quote = 0;
        for (int i = 0; i < text.length(); i++) {
            char c = text.charAt(i);
            if (quote != 0) {
                if (c == quote) {
                    if (quote != ']' && i + 1 < text.length() && text.charAt(i + 1) == quote) {
                        i++;
                    } else {
                        quote = 0;
                    }
                } else if (quote != ']' && c == '\\' && i + 1 < text.length()) {
                    i++;
                }
                continue;
            }
            if (c == '\'' || c == '"' || c == '`') {
                quote = c;
            } else if (c == '[') {
                quote = ']';
            } else if (c == '(') {
                depth++;
            } else if (c == ')') {
                depth--;
                if (depth == 0) {
                    return i;
                }
            }
        }
        return -1;
    }

    private static String targetColumnIdentifier(String sourceName, SyncConfig config,
                                                 DatabaseConfig target, String identifierQuote) {
        TargetIdentifierCase mode = config.effectiveTargetIdentifierCase();
        String name = mode.apply(sourceName);
        if (mode == TargetIdentifierCase.AUTO) {
            // Oracle / Dameng / YashanDB fold bare identifiers to upper case by default;
            // explicit KEEP/UPPER/LOWER modes already disabled that folding in the dialect.
            DatabaseType type = target.effectiveType();
            DatabaseType.DialectFamily family = type == null
                    ? target.resolvedFamily() : type.getFamily();
            if (family == DatabaseType.DialectFamily.ORACLE) {
                name = name.toUpperCase(Locale.ROOT);
            }
        }
        return com.qqmu.jync.util.JdbcUtil.quotedIdentifier(identifierQuote, name);
    }

    /**
     * The deliberately narrow whitelist: only plain ADD COLUMN clauses, every added column
     * nullable, with no key/identity/generated/reference clause. Anything else (MODIFY,
     * CHANGE, DROP, RENAME, adding keys/constraints) needs human review.
     */
    static boolean isAutoAddNullableColumn(String sql, boolean backslashEscapes) {
        List<String> clauses = alterClauses(sql, backslashEscapes);
        if (clauses.isEmpty()) {
            return false;
        }
        for (String clause : clauses) {
            String head = clause.trim().toUpperCase(Locale.ROOT);
            if (!head.startsWith("ADD ")) {
                return false;
            }
            String rest = head.substring("ADD ".length()).trim();
            if (rest.startsWith("COLUMN ")) {
                rest = rest.substring("COLUMN ".length()).trim();
            }
            if (rest.isEmpty() || rest.startsWith("(")) {
                // Parenthesised ADD lists can carry keys/constraints among the columns;
                // leave them to the administrator rather than parse a second grammar.
                return false;
            }
            for (String object : NON_DATA_ADDITIONS) {
                if (rest.startsWith(object)) {
                    return false;
                }
            }
            if (containsWord(rest, "NOT") && containsWord(rest, "NULL")
                    || containsWord(rest, "PRIMARY") || containsWord(rest, "UNIQUE")
                    || containsWord(rest, "AUTO_INCREMENT") || containsWord(rest, "GENERATED")
                    || containsWord(rest, "REFERENCES") || containsWord(rest, "CHECK")) {
                return false;
            }
        }
        return true;
    }

    /** Precompiled word matchers: the hot DDL classifier checked eight words per ADD clause. */
    private static final Map<String, Pattern> WORD_PATTERNS = java.util.stream.Stream.of(
                    "NOT", "NULL", "PRIMARY", "UNIQUE", "AUTO_INCREMENT", "GENERATED",
                    "REFERENCES", "CHECK")
            .collect(java.util.stream.Collectors.toUnmodifiableMap(word -> word,
                    word -> Pattern.compile("\\b" + word + "\\b", Pattern.CASE_INSENSITIVE)));

    private static boolean containsWord(String text, String word) {
        Pattern pattern = WORD_PATTERNS.get(word);
        if (pattern == null) {
            pattern = Pattern.compile("\\b" + word + "\\b", Pattern.CASE_INSENSITIVE);
        }
        return pattern.matcher(text).find();
    }

    /**
     * Executes an administrator-edited DDL against the owning project's target database.
     *
     * <p>Deliberately not {@code @Transactional}: the target DDL (implicitly committed by
     * the database) and the H2 metadata row are different resources. Executing first and
     * recording afterwards keeps a failed attempt visible as FAILED instead of rolling the
     * status away with the exception.
     *
     * <p>The connection is always resolved server-side from the log's project — no client
     * supplies a database id, URL or credential — so even an arbitrary edited statement is
     * confined to that project's target database, never the metadata store.
     */
    public DdlTaskOutcome executeDdl(Long logId, String sql, AccessGuard actor) {
        ChangeLog entry = repository.findById(logId)
                .orElseThrow(() -> new IllegalStateException("error.ddl.notFound"));
        requireProjectOwner(entry.getProjectId(), actor);
        if (entry.getDetails() == null
                || !entry.getDetails().startsWith(SyncStateWriter.SKIPPED_DDL_PREFIX)) {
            throw new IllegalStateException("error.ddl.notPending");
        }
        if (ChangeLog.RESOLUTION_PROCESSED.equals(entry.getResolutionStatus())) {
            throw new IllegalStateException("error.ddl.notPending");
        }
        if (Boolean.TRUE.equals(entry.getDdlExecuted())) {
            // already applied; a double submit is harmless
            return new DdlTaskOutcome(needsReplay(entry), entry.getAffectedTables());
        }
        String statement = sql == null ? "" : sql.trim();
        if (statement.isEmpty() || statement.length() > 20_000) {
            throw new IllegalStateException("error.ddl.invalid");
        }
        if (!isSupportedStatement(statement)) {
            // Views, triggers and the rest have no rule that rewrites their schema or the
            // tables they reference. Running one verbatim resolves those names on the
            // target server, where a schema of the same name may hold an unrelated table.
            throw new IllegalStateException("error.ddl.unsupportedStatement");
        }
        assertStructureUnchanged(entry, statement);
        Project project = projectRepository.findById(entry.getProjectId())
                .orElseThrow(() -> new IllegalStateException("error.ddl.noTarget"));
        if (project.getTargetDbId() == null) {
            throw new IllegalStateException("error.ddl.noTarget");
        }
        DatabaseConfig target = databaseConfigRepository.findById(project.getTargetDbId())
                .orElseThrow(() -> new IllegalStateException("error.ddl.noTarget"));
        // The schema qualifier names the source database; the statement may only run against
        // the target, so it is rewritten here rather than trusted from the form.
        // A statement that only drops things leaves no data behind; one that adds, renames
        // or retypes a column leaves that column's values unreplicated.
        boolean backslashEscapes = backslashEscapes(project);
        // Kept for the fan-out targets: the primary's copy is rewritten below with that
        // target's schema/quotes/table mapping, and each extra needs its own rewrite.
        String originalStatement = statement;
        boolean gap = hasColumnGap(statement, backslashEscapes);
        List<String> dropped = droppedColumns(statement, backslashEscapes);
        // A DROP TABLE/VIEW asks for an end state ("gone"), not for a failing precondition.
        boolean dropStatement = com.qqmu.jync.util.DdlIfExists.isDropTableOrView(statement);
        // The binlog names the source table; the project may map it to a different target
        // name. Without the mapping the DDL lands on a table the sync never writes. Every
        // table reference is mapped: a DROP/RENAME may name more than one.
        SyncConfig targetConfig = contextFactory == null ? null
                : contextFactory.parseConfig(project);
        try (Connection connection = dataSourceManager.getConnection(target)) {
            String identifierQuote = com.qqmu.jync.util.JdbcUtil.identifierQuote(connection);
            // ``target.getDatabaseName()`` is a schema only in MySQL; elsewhere it is a SID
            // or service name and qualifying with it would fail on a healthy target.
            statement = targetize(statement, executionSchema(target, connection),
                    identifierQuote);
            if (targetConfig != null) {
                statement = retargetTables(statement,
                        targetTableMapper(targetConfig, target), identifierQuote, true);
                statement = retargetAlterColumns(statement, targetConfig, target,
                        identifierQuote, backslashEscapes);
                statement = retargetIndexStatement(statement, targetConfig, target,
                        identifierQuote);
            }
            if (dropStatement) {
                // Oracle/DM/YashanDB have no DROP ... IF EXISTS: strip it and rely on the
                // missing-object catch below. Everything else keeps (or gains) it.
                statement = oracleFamily(target)
                        ? com.qqmu.jync.util.DdlIfExists.remove(statement)
                        : com.qqmu.jync.util.DdlIfExists.add(statement);
            }
            // Idempotent: "Duplicate column name" (MySQL 1060) means the target is already
            // aligned, which is the desired end state after a retry or a second admin click.
            new DdlExecutor(connection).executeIdempotentCreate(statement);
        } catch (SQLException | RuntimeException e) {
            if (((!dropped.isEmpty() && e instanceof SQLException
                    && isMissingObject((SQLException) e))
                    || (dropStatement && e instanceof SQLException
                    && isMissingDropTarget((SQLException) e)))) {
                // The column is not on the target — it never received the ADD this project
                // skipped — so the DROP has nothing to remove. That is exactly the state
                // the statement asks for.
                log.info("Target {} does not have {} — the DROP has nothing to remove",
                        target.getName(), dropped);
            } else {
                entry.setTargetDdlSql(statement);
                entry.setErrorDetail(brief(e, 2000));
                entry.setResolutionStatus(ChangeLog.RESOLUTION_FAILED);
                entry.setHandledBy(currentActor());
                entry.setHandledAt(Instant.now());
                repository.save(entry);
                throw new IllegalStateException("error.ddl.execute:" + brief(e, 300), e);
            }
        }

        // The primary target changed underneath a live consumer. Invalidate its projected
        // column list NOW — not after the fan-out targets are handled — or a failing extra
        // target would leave the primary writing the old column layout until a retry.
        CdcRuntimeStats liveStats = statsFor(entry.getProjectId());
        if (liveStats != null) {
            liveStats.invalidateTargetColumns();
        }
        invalidateFanoutBindings(entry.getProjectId());
        List<String> fanoutFailures = applyToFanoutTargets(project, originalStatement,
                targetConfig, backslashEscapes);
        if (!fanoutFailures.isEmpty()) {
            // The primary target IS aligned, but the project as a whole is not. Keep the row
            // retryable (ddlExecuted stays false): the primary side treats "duplicate column"
            // as success, so a retry only has the remaining targets to fix.
            entry.setTargetDdlSql(statement);
            entry.setErrorDetail(String.join("; ", fanoutFailures));
            entry.setResolutionStatus(ChangeLog.RESOLUTION_FAILED);
            entry.setHandledBy(currentActor());
            entry.setHandledAt(Instant.now());
            repository.save(entry);
            throw new IllegalStateException("error.ddl.execute:"
                    + String.join("; ", fanoutFailures));
        }
        entry.setTargetDdlSql(statement);
        entry.setDdlExecuted(true);
        entry.setErrorDetail(null);
        entry.setHandledBy(currentActor());
        entry.setHandledAt(Instant.now());
        if (gap) {
            // The replay is still outstanding: stay PENDING so retention keeps the task.
            entry.setResolutionStatus(ChangeLog.RESOLUTION_PENDING);
            recordGapBounds(entry);
            if (parseAffectedTables(entry.getAffectedTables()).isEmpty()) {
                // No table of this statement is synced by the project, so none of its rows
                // ever reached the target: there is no gap to replay and the task is done.
                entry.setReplayDone(true);
                entry.setAffectedTables(null);
                entry.setResolutionStatus(ChangeLog.RESOLUTION_PROCESSED);
            }
        } else {
            // Nothing was left behind, so there is no row to bring over: the task is done.
            entry.setReplayDone(true);
            entry.setAffectedTables(null);
            entry.setResolutionStatus(ChangeLog.RESOLUTION_PROCESSED);
        }
        repository.save(entry);
        // This statement supersedes the open tasks that touch the same columns: once the
        // target has been aligned for a column, an older task asking for a change to that
        // column is moot — and the replay covers the whole table anyway.
        List<String> touched = new ArrayList<>(addedColumns(statement, backslashEscapes));
        touched.addAll(droppedColumns(statement, backslashEscapes));
        supersedeTasksFor(entry, touched, backslashEscapes);
        // handledBy / handledAt / targetDdlSql on this row ARE the audit trail. No
        // AdminAuditService row: the CDC task's own record is what an operator looks at,
        // and one audit row per mark would bury it without adding a fact.
        return new DdlTaskOutcome(needsReplay(entry), entry.getAffectedTables());
    }

    /**
     * Closes the replication gap of a DDL task: the position the stream has reached when the
     * target was aligned is the end of the window, and the columns the projection had to
     * leave out meanwhile are listed so a replay can bring that data over.
     */
    private void recordGapBounds(ChangeLog entry) {
        if (positionStore != null) {
            CdcPosition at = positionStore.find(entry.getProjectId()).orElse(null);
            if (at != null) {
                entry.setGapEndFile(at.getBinlogFile());
                entry.setGapEndPos(at.getBinlogPos());
            }
        }
        // Only the statement's own table belongs to this task: another table's pruned rows
        // came from a different structural change and must stay available to its own task.
        String ownTable = alteredTable(stripPrefix(entry.getDetails()));
        Map<String, Set<String>> own = ownTable == null
                ? runningGaps(entry.getProjectId())
                : gapsFor(runningGaps(entry.getProjectId()), ownTable);
        String gaps = describeGaps(own);
        if (gaps != null) {
            // The task row now owns the gap; the live map must not hand it to the next
            // task as well.
            CdcRuntimeStats stats = statsFor(entry.getProjectId());
            if (stats != null) {
                stats.clearPrunedGaps(own.keySet());
            }
        }
        if (gaps == null) {
            // The running counters live only as long as the consumer process. A restart
            // between the DDL and the administrator's action would leave the task with
            // nothing to replay, so fall back to comparing the columns directly.
            gaps = diffMissingColumns(entry.getProjectId(), ownTable);
        }
        if (gaps == null) {
            // After the target was aligned the column diff finds nothing, so it cannot name
            // the gap; the statement itself still says which table lost rows meanwhile.
            gaps = statementGapTable(entry);
        }
        entry.setAffectedTables(gaps);
    }

    /**
     * The table named by the statement itself, unless the project does not sync it.
     *
     * <p>A table the project never syncs had no row replicated at all: keeping its task open
     * would leave it PENDING forever, because the replay refuses a task with no table.
     */
    private String statementGapTable(ChangeLog entry) {
        // The source statement, not targetDdlSql: the latter has already been rewritten to
        // the mapped target table, while a replay reads the table from the source.
        String table = alteredTable(stripPrefix(entry.getDetails()));
        if (table == null) {
            return null;
        }
        Project project = projectRepository == null || entry.getProjectId() == null
                ? null : projectRepository.findById(entry.getProjectId()).orElse(null);
        if (project != null && contextFactory != null) {
            SyncConfig config = contextFactory.parseConfig(project);
            // A config that cannot be parsed is not a reason to close the task: err on the
            // side of keeping the replay available.
            if (config != null && !config.includesTable(table)) {
                log.info("DDL task {} changes {}, which project {} does not sync;"
                        + " no row of it was replicated", entry.getId(), table,
                        project.getId());
                return null;
            }
        }
        return table;
    }

    /**
     * The entries of a pruned-gap map that belong to one source table.
     *
     * <p>Keys and the statement's identifier may differ in case (the binlog spells a table
     * the way the source does), so the match is case-insensitive.
     */
    private static Map<String, Set<String>> gapsFor(Map<String, Set<String>> gaps,
                                                    String table) {
        if (gaps == null) {
            return null;
        }
        Map<String, Set<String>> own = new LinkedHashMap<>();
        gaps.forEach((name, columns) -> {
            if (name != null && name.equalsIgnoreCase(table)) {
                own.put(name, columns);
            }
        });
        return own;
    }

    /** The gaps the running consumer recorded, if it is still the one that saw the DDL. */
    private Map<String, Set<String>> runningGaps(Long projectId) {
        CdcRuntimeStats stats = statsFor(projectId);
        return stats == null ? null : stats.prunedGaps();
    }

    /** The live consumer's counters, or null when the project is not streaming. */
    private CdcRuntimeStats statsFor(Long projectId) {
        if (cdcConsumerManager == null) {
            return null;
        }
        return cdcConsumerManager.statsFor(projectId);
    }

    /**
     * Fallback for the gap list: compare the source and target columns directly and name the
     * tables whose target is still missing a column. This does not depend on the consumer
     * still running, so the task always ends up with something replayable.
     */
    private String diffMissingColumns(Long projectId, String onlyTable) {
        if (projectId == null || contextFactory == null || projectRepository == null) {
            return null;
        }
        Project project = projectRepository.findById(projectId).orElse(null);
        if (project == null) {
            return null;
        }
        SyncContext ctx = contextFactory.build(project, "ddl-align", () -> true, () -> false);
        if (ctx == null) {
            return null;
        }
        List<String> missing = new ArrayList<>();
        try (Connection sourceConn = dataSourceManager.getConnection(ctx.getSourceConfig());
             Connection targetConn = dataSourceManager.getConnection(ctx.getTargetConfig())) {
            DatabaseMeta meta = ctx.getSourceReader().readAllForData(sourceConn,
                    ctx.getSourceSchema(), null, null, null, false, false);
            if (meta == null || meta.getTables() == null) {
                return null;
            }
            for (TableMeta sourceTable : meta.getTables()) {
                if (onlyTable != null && !onlyTable.equalsIgnoreCase(sourceTable.getName())) {
                    continue;   // another table's gap belongs to its own DDL task
                }
                String targetTable = ctx.getConfig().targetTableName(sourceTable.getName());
                Map<String, String> targetColumns = TargetTableVerifier.columnNamesByUpperName(
                        targetConn, ctx.getTargetSchema(), targetTable, ctx.getTargetType(),
                        ctx.targetPreservesIdentifierCase(targetTable));
                if (targetColumns.isEmpty()) {
                    continue;
                }
                List<String> gap = new ArrayList<>();
                for (ColumnMeta column : sourceTable.getColumns()) {
                    if (!targetColumns.containsKey(column.getName().toUpperCase(Locale.ROOT))) {
                        gap.add(column.getName());
                    }
                }
                if (!gap.isEmpty()) {
                    missing.add(sourceTable.getName() + "(" + String.join("+", gap) + ")");
                }
            }
        } catch (SQLException | RuntimeException e) {
            log.warn("Could not compare the source and target columns of project {}: {}",
                    projectId, e.toString());
            return null;
        }
        return missing.isEmpty() ? null : String.join(", ", missing);
    }

    /** Renders the omitted columns as {@code table(col+col), table(col)}. */
    private static String describeGaps(Map<String, Set<String>> gaps) {
        if (gaps == null || gaps.isEmpty()) {
            return null;
        }
        StringBuilder text = new StringBuilder();
        gaps.forEach((table, columns) -> {
            if (!text.isEmpty()) {
                text.append(", ");
            }
            text.append(table).append('(').append(String.join("+", columns)).append(')');
        });
        return text.toString();
    }

    /**
     * Replays the rows that were not replicated while a skipped DDL left the target behind.
     *
     * <p>The affected tables are re-read from the source and upserted over what the target
     * already holds. The load deliberately runs on the "reload over the existing rows" path:
     * the target is never truncated, because it still carries every row the CDC stream
     * delivered before the gap. The project's own table mapping, column rules and type
     * conversion apply, so the replayed rows land exactly like the streamed ones would.
     */
    public void replayDdl(Long logId, AccessGuard actor) {
        ChangeLog entry = repository.findById(logId)
                .orElseThrow(() -> new IllegalStateException("error.ddl.notFound"));
        requireProjectOwner(entry.getProjectId(), actor);
        if (entry.getDetails() == null
                || !entry.getDetails().startsWith(SyncStateWriter.SKIPPED_DDL_PREFIX)) {
            throw new IllegalStateException("error.ddl.notPending");
        }
        if (!Boolean.TRUE.equals(entry.getDdlExecuted())) {
            throw new IllegalStateException("error.ddl.targetNotAligned");
        }
        if (Boolean.TRUE.equals(entry.getReplayDone())) {
            return;
        }
        List<String> tables = parseAffectedTables(entry.getAffectedTables());
        if (tables.isEmpty()) {
            // Marking the task "processed" here would be a false closure: the operator
            // would believe the gap was closed while no row was touched. Say so instead.
            entry.setErrorDetail("no replayable table was recorded for this DDL task");
            entry.setResolutionStatus(ChangeLog.RESOLUTION_FAILED);
            entry.setHandledBy(currentActor());
            entry.setHandledAt(Instant.now());
            repository.save(entry);
            throw new IllegalStateException("error.ddl.nothingToReplay");
        }
        Project project = projectRepository.findById(entry.getProjectId())
                .orElseThrow(() -> new IllegalStateException("error.ddl.noTarget"));
        // The replay re-reads the source and upserts over the target on its own connection.
        // Running it next to the live consumer lets the replay's older row snapshot land
        // after a newer streamed row, silently reverting that row with no later repair.
        if (Boolean.TRUE.equals(project.getEnabled())
                || cdcConsumerManager.statsFor(project.getId()) != null) {
            throw new IllegalStateException("error.ddl.stopBeforeReplay");
        }
        SyncContext ctx = contextFactory.build(project, "ddl-replay", () -> true, () -> false);
        try {
            replayTablesIntoTarget(ctx, tables);
            replayFanoutTargets(project, tables);
        } catch (RuntimeException | SQLException e) {
            entry.setErrorDetail(brief(e, 2000));
            entry.setResolutionStatus(ChangeLog.RESOLUTION_FAILED);
            entry.setHandledBy(currentActor());
            entry.setHandledAt(Instant.now());
            repository.save(entry);
            String message = brief(e, 300);
            if (message.startsWith("error.ddl.")) {
                // A nested key such as error.ddl.tableMissing:<table> must reach the toast
                // as-is: ChangeLogController translates only the head before the first
                // colon, so prefixing it with error.ddl.replay: printed the inner key
                // verbatim. The failure is already saved above.
                throw new IllegalStateException(message, e);
            }
            throw new IllegalStateException("error.ddl.replay:" + message, e);
        }
        markReplayed(entry);
    }

    /**
     * The primary target half of a gap replay: re-read every affected table from the source
     * and upsert it over what the target holds (never truncated).
     */
    private void replayTablesIntoTarget(SyncContext ctx, List<String> tables)
            throws SQLException {
        try (Connection sourceConn = dataSourceManager.getConnection(ctx.getSourceConfig());
             Connection targetConn = dataSourceManager.getConnection(ctx.getTargetConfig())) {
            for (String sourceTable : tables) {
                TableMeta table = ctx.getSourceReader()
                        .readTable(sourceConn, ctx.getSourceSchema(), sourceTable);
                if (table == null || table.getColumns().isEmpty()) {
                    throw new IllegalStateException("error.ddl.tableMissing:" + sourceTable);
                }
                // A progress row that claims the table is loaded keeps the load on the
                // "reload over the existing rows" path — the target is never truncated.
                SyncProgress progress = new SyncProgress();
                progress.setInitialLoadDone(true);
                progress.setLastSyncValue("ddl-gap-replay");
                DataSyncService.TableSyncResult result = dataSyncService.syncTable(sourceConn,
                        targetConn, table, CursorStrategy.fullCompare("DDL gap replay"),
                        progress, ctx);
                if (result.getError() != null) {
                    throw new IllegalStateException("error.ddl.replay:" + result.getError());
                }
            }
        }
    }

    /**
     * The extra fan-out targets: each re-reads the same affected tables into its own target
     * connection. The DDL was already applied there by {@code executeDdl}, so the replay is
     * the second half of "every target converges", not an optional extra.
     */
    private void replayFanoutTargets(Project project, List<String> tables) throws SQLException {
        SyncConfig config = contextFactory.parseConfig(project);
        if (fanoutTargetContexts == null || config == null
                || config.getFanoutTargetDbIds() == null
                || config.getFanoutTargetDbIds().isEmpty()) {
            return;
        }
        for (Long targetId : config.getFanoutTargetDbIds()) {
            String name = databaseConfigRepository.findById(targetId)
                    .map(DatabaseConfig::getName).orElse("#" + targetId);
            try {
                SyncContext targetCtx = fanoutTargetContexts.build(project, targetId,
                        "ddl-replay", () -> true);
                replayTablesIntoTarget(targetCtx, tables);
            } catch (RuntimeException | SQLException e) {
                throw new IllegalStateException("fan-out target " + name + ": "
                        + brief(e, 300), e);
            }
        }
    }

    private void markReplayed(ChangeLog entry) {
        entry.setReplayDone(true);
        entry.setErrorDetail(null);
        entry.setResolutionStatus(ChangeLog.RESOLUTION_PROCESSED);
        entry.setHandledBy(currentActor());
        entry.setHandledAt(Instant.now());
        repository.save(entry);
    }

    /** Reads "table(col+col), table(col)" back into the source table names. */
    private static List<String> parseAffectedTables(String affected) {
        List<String> tables = new ArrayList<>();
        if (affected == null || affected.isBlank()) {
            return tables;
        }
        for (String entry : affected.split(",")) {
            String name = entry.trim();
            int bracket = name.indexOf('(');
            if (bracket > 0) {
                name = name.substring(0, bracket);
            }
            if (!name.isBlank()) {
                tables.add(name.trim());
            }
        }
        return tables;
    }

    private static String currentActor() {
        return CurrentActor.username();
    }

    /**
     * A skipped-DDL task is an edit of its project's target, so it follows the project's
     * owner: an operator may resolve its own projects' tasks only, an administrator any.
     * The change-log row itself carries no owner — the project is the resource.
     */
    private void requireProjectOwner(Long projectId, AccessGuard actor) {
        projectRepository.findById(projectId)
                .ifPresent(project -> actor.requireEditable(project.getOwnerUsername()));
    }

    /**
     * Closes a skipped-DDL task without touching the target.
     *
     * <p>Not every task needs the two-step flow: the administrator may have aligned the
     * table by hand, or decided the affected rows do not matter. Without a way to close it,
     * the task stays open forever — the column projection stays on and retention never
     * prunes the row.
     *
     * <p>Idempotent: a double click (or a second administrator) finds it already processed.
     */
    public void dismissDdl(Long logId, AccessGuard actor) {
        ChangeLog entry = repository.findById(logId)
                .orElseThrow(() -> new IllegalStateException("error.ddl.notFound"));
        requireProjectOwner(entry.getProjectId(), actor);
        if (entry.getDetails() == null
                || !entry.getDetails().startsWith(SyncStateWriter.SKIPPED_DDL_PREFIX)) {
            throw new IllegalStateException("error.ddl.notPending");
        }
        if (ChangeLog.RESOLUTION_PROCESSED.equals(entry.getResolutionStatus())) {
            return;
        }
        entry.setReplayDone(true);
        entry.setResolutionStatus(ChangeLog.RESOLUTION_PROCESSED);
        entry.setErrorDetail(null);
        entry.setHandledBy(currentActor());
        entry.setHandledAt(Instant.now());
        repository.save(entry);
    }

    /**
     * The target database name of a project. A binlog DDL always qualifies the table with the
     * <em>source</em> database, which is rarely the target's, so the statement has to be
     * rewritten before it can run on the target.
     */
    public String targetDatabaseName(Long projectId) {
        if (projectId == null || projectRepository == null || databaseConfigRepository == null) {
            return null;
        }
        Project project = projectRepository.findById(projectId).orElse(null);
        if (project == null || project.getTargetDbId() == null) {
            return null;
        }
        DatabaseConfig target = databaseConfigRepository.findById(project.getTargetDbId())
                .orElse(null);
        return target == null ? null : target.getDatabaseName();
    }

    /**
     * Rewrites the schema qualifier of a table DDL to the target database.
     *
     * <p>The qualifier is not the administrator's to change: the statement may only run
     * against the target, and the name in the form came from the source's binlog. Whatever
     * was submitted is therefore replaced here instead of being trusted. A blank target name
     * drops the qualifier so the statement applies to the connection's default schema.
     */
    static String targetize(String sql, String targetSchema, String identifierQuote) {
        if (sql == null) {
            return "";
        }
        // Comments and a USE prefix sit in front of the head keyword; the rewrite is
        // anchored on it, so they are dropped first.
        String statement = CdcDdlStatements.stripLeadingNoise(sql);
        String name = targetSchema == null ? "" : targetSchema.trim();
        String qualifier = name.isEmpty()
                ? "" : java.util.regex.Matcher.quoteReplacement(
                        com.qqmu.jync.util.JdbcUtil.quotedIdentifier(identifierQuote, name) + ".");
        // Index statements name their table after ON; the head pattern carries that token
        // so the qualifier in front of the table is what gets replaced.
        String rewritten = statement.replaceFirst(
                "(?is)^(\\s*(?:(?:" + TABLE_HEAD + ")|(?:" + INDEX_HEAD + ")))"
                        + IDENT + "\\s*\\.\\s*",
                qualifier.isEmpty() ? "$1" : "$1" + qualifier);
        if (listsSeveralTables(rewritten)) {
            // RENAME names its second side after TO; DROP may list several tables. Every
            // qualifier in the list is a schema, and each one has to be the target's.
            rewritten = rewritten.replaceAll(
                    "(?is)" + IDENT + "\\s*\\.\\s*(?=" + IDENT + ")",
                    qualifier);
        }
        return rewritten;
    }

    /** Whether the statement head is followed by more than one table reference. */
    private static boolean listsSeveralTables(String sql) {
        String upper = sql == null ? "" : sql.trim().toUpperCase(Locale.ROOT);
        return upper.startsWith("RENAME TABLE") || upper.startsWith("DROP TABLE");
    }

    /**
     * Rewrites every table name a statement names through the project's mapping.
     *
     * <p>Only table references are touched; columns and clauses stay exactly as submitted.
     * A {@code DROP TABLE} may list several tables and a {@code RENAME TABLE} names both
     * sides: mapping only the first reference drops (or leaves behind) the wrong target
     * table — possibly another project's same-named one. A blank mapping, an unknown source
     * table, or a mapping to the same name leaves that reference unchanged.
     */
    static String retargetTables(String sql,
                                 java.util.function.UnaryOperator<String> mapping,
                                 String identifierQuote) {
        return retargetTables(sql, mapping, identifierQuote, false);
    }

    /**
     * @param quoteAll when true every table reference is rendered with the target quote even
     *                 if its spelling is unchanged; production DDL tasks use it so the
     *                 physical name (including Oracle AUTO uppercase folding) is quoted
     *                 exactly like the sync's own statements
     */
    static String retargetTables(String sql,
                                 java.util.function.UnaryOperator<String> mapping,
                                 String identifierQuote, boolean quoteAll) {
        if (sql == null || mapping == null) {
            return sql;
        }
        String statement = CdcDdlStatements.stripLeadingNoise(sql);
        java.util.regex.Matcher drop = java.util.regex.Pattern
                .compile("(?is)^(\\s*DROP\\s+TABLE\\s+(?:IF\\s+EXISTS\\s+)?)(.+)$")
                .matcher(statement);
        if (drop.matches()) {
            return drop.group(1) + mapTableList(drop.group(2), mapping, identifierQuote,
                    quoteAll);
        }
        java.util.regex.Matcher rename = java.util.regex.Pattern
                .compile("(?is)^(\\s*RENAME\\s+TABLE\\s+)(.+)$")
                .matcher(statement);
        if (rename.matches()) {
            return rename.group(1) + mapRenamePairs(rename.group(2), mapping, identifierQuote,
                    quoteAll);
        }
        java.util.regex.Matcher single = java.util.regex.Pattern
                .compile("(?is)^(\\s*" + SINGLE_TABLE_HEAD + ")(.+)$")
                .matcher(statement);
        if (!single.matches()) {
            return sql;
        }
        return single.group(1) + mapLeadingTable(single.group(2), mapping, identifierQuote,
                quoteAll);
    }

    /** Maps the table reference at the start of {@code text}, keeping the rest untouched. */
    private static String mapLeadingTable(String text,
                                          java.util.function.UnaryOperator<String> mapping,
                                          String identifierQuote, boolean quoteAll) {
        java.util.regex.Matcher matcher = java.util.regex.Pattern
                .compile("(?is)^(\\s*)((?:" + IDENT + "\\s*\\.\\s*)?)(" + IDENT + ")(.*)$")
                .matcher(text);
        if (!matcher.matches()) {
            return text;
        }
        return matcher.group(1) + matcher.group(2)
                + mappedIdentifier(matcher.group(3), mapping, identifierQuote, quoteAll)
                + matcher.group(4);
    }

    /** Maps every table reference of a {@code DROP TABLE} list, one by one. */
    private static String mapTableList(String list,
                                       java.util.function.UnaryOperator<String> mapping,
                                       String identifierQuote, boolean quoteAll) {
        List<String> items = splitTopLevel(list);
        for (int i = 0; i < items.size(); i++) {
            items.set(i, mapLeadingTable(items.get(i), mapping, identifierQuote, quoteAll));
        }
        return String.join(",", items);
    }

    /** Maps both sides of every {@code old TO new} pair of a RENAME TABLE statement. */
    private static String mapRenamePairs(String list,
                                         java.util.function.UnaryOperator<String> mapping,
                                         String identifierQuote, boolean quoteAll) {
        List<String> pairs = splitTopLevel(list);
        for (int i = 0; i < pairs.size(); i++) {
            java.util.regex.Matcher pair = java.util.regex.Pattern
                    .compile("(?is)^(\\s*)((?:" + IDENT + "\\s*\\.\\s*)?)(" + IDENT + ")"
                            + "(\\s+TO\\s+)((?:" + IDENT + "\\s*\\.\\s*)?)(" + IDENT + ")"
                            + "(\\s*)$")
                    .matcher(pairs.get(i));
            if (!pair.matches()) {
                continue;
            }
            pairs.set(i, pair.group(1)
                    + mapQualifiedRef(pair.group(2) + pair.group(3), mapping, identifierQuote,
                            quoteAll)
                    + pair.group(4)
                    + mapQualifiedRef(pair.group(5) + pair.group(6), mapping, identifierQuote,
                            quoteAll)
                    + pair.group(7));
        }
        return String.join(",", pairs);
    }

    /** Maps the name part of one (optionally schema-qualified) table reference. */
    private static String mapQualifiedRef(String ref,
                                          java.util.function.UnaryOperator<String> mapping,
                                          String identifierQuote, boolean quoteAll) {
        java.util.regex.Matcher matcher = java.util.regex.Pattern
                .compile("(?is)^(\\s*)((?:" + IDENT + "\\s*\\.\\s*)?)(" + IDENT + ")(\\s*)$")
                .matcher(ref);
        if (!matcher.matches()) {
            return ref;
        }
        return matcher.group(1) + matcher.group(2)
                + mappedIdentifier(matcher.group(3), mapping, identifierQuote, quoteAll)
                + matcher.group(4);
    }

    private static String mappedIdentifier(String raw,
                                           java.util.function.UnaryOperator<String> mapping,
                                           String identifierQuote, boolean quoteAll) {
        String name = unquoteIdentifier(raw);
        String mapped = mapping.apply(name);
        // Compare exact spelling: the project's case policy can map "orders" to "ORDERS"
        // (or back), and treating that as "unchanged" would leave the DDL addressing the
        // old spelling instead of the converted target table.
        if (mapped == null || mapped.isBlank()) {
            return raw;
        }
        if (mapped.equals(name) && !quoteAll) {
            return requoteIfTargetStyleDiffers(raw, name, identifierQuote);
        }
        return com.qqmu.jync.util.JdbcUtil.quotedIdentifier(identifierQuote, mapped.trim());
    }

    /**
     * A source statement may quote a table with its own product's delimiter (MySQL backticks,
     * SQL Server brackets, ANSI double quotes). Running that verbatim on another product's
     * target fails even when the name itself is unchanged, so rewrite the delimiters while
     * keeping an unquoted source name untouched (Oracle/DM default folding depends on it).
     */
    private static String requoteIfTargetStyleDiffers(String raw, String name,
                                                      String identifierQuote) {
        if (raw == null || identifierQuote == null || identifierQuote.isEmpty()
                || raw.length() < 2) {
            return raw;
        }
        char first = raw.charAt(0);
        char last = raw.charAt(raw.length() - 1);
        String sourceQuote;
        if (first == '`' && last == '`') {
            sourceQuote = "`";
        } else if (first == '"' && last == '"') {
            sourceQuote = "\"";
        } else if (first == '[' && last == ']') {
            sourceQuote = "[";
        } else {
            return raw;
        }
        if (sourceQuote.equals(identifierQuote)) {
            return raw;
        }
        return com.qqmu.jync.util.JdbcUtil.quotedIdentifier(identifierQuote, name);
    }

    /**
     * Splits a comma-separated list outside quotes and parentheses.
     *
     * <p>A quoted identifier may contain a comma, and a column list in parentheses must not
     * be split at all — a naive {@code split(",")} would cut a table name in two.
     */
    private static List<String> splitTopLevel(String text) {
        List<String> parts = new ArrayList<>();
        StringBuilder current = new StringBuilder();
        char quote = 0;
        int depth = 0;
        for (int i = 0; i < text.length(); i++) {
            char c = text.charAt(i);
            if (quote != 0) {
                current.append(c);
                if (c == quote) {
                    quote = 0;
                }
                continue;
            }
            if (c == '`' || c == '"') {
                quote = c;
                current.append(c);
                continue;
            }
            if (c == '[') {
                quote = ']';
                current.append(c);
                continue;
            }
            if (c == '(') {
                depth++;
            } else if (c == ')' && depth > 0) {
                depth--;
            }
            if (c == ',' && depth == 0) {
                parts.add(current.toString());
                current.setLength(0);
                continue;
            }
            current.append(c);
        }
        parts.add(current.toString());
        return parts;
    }

    /**
     * The schema the statement must be applied to: the configured one, the database name for
     * MySQL (where the two coincide), or the connection's current schema.
     */
    private static String executionSchema(DatabaseConfig target, Connection connection)
            throws SQLException {
        String configured = configuredSchema(target);
        if (configured != null) {
            return configured;
        }
        if (target.resolvedFamily() == DatabaseType.DialectFamily.MYSQL) {
            return target.getDatabaseName();
        }
        return connection.getSchema();
    }

    /**
     * The configured schema, or null when none is configured.
     *
     * <p>Oracle and DB2 fold an unquoted name to upper case. A quoted name is
     * case-sensitive by definition, so it keeps the case the administrator wrote.
     */
    private static String configuredSchema(DatabaseConfig target) {
        String schema = target.getSchemaName();
        if (schema == null || schema.isBlank()) {
            return null;
        }
        schema = schema.trim();
        if (schema.length() >= 2) {
            char first = schema.charAt(0);
            char last = schema.charAt(schema.length() - 1);
            if (first == '"' && last == '"') {
                return schema.substring(1, schema.length() - 1).replace("\"\"", "\"");
            }
            if (first == '`' && last == '`') {
                return schema.substring(1, schema.length() - 1);
            }
        }
        return target.resolvedFamily() == DatabaseType.DialectFamily.ORACLE
                || target.resolvedFamily() == DatabaseType.DialectFamily.DB2
                ? schema.toUpperCase(Locale.ROOT) : schema;
    }

    /**
     * Whether the source dialect gives a backslash a meaning inside a string literal.
     *
     * <p>MySQL (and its protocol-compatible presets) do; Oracle, DM, SQL Server and
     * PostgreSQL do not. Reading {@code DEFAULT 'C:\'} as an escaped quote merges the
     * remainder of a multi-clause statement into the literal, so the columns after it are
     * never seen — and the task closes without a replay.
     */
    boolean backslashEscapes(Project project) {
        if (project == null || project.getSourceDbId() == null
                || databaseConfigRepository == null) {
            return true;
        }
        DatabaseConfig source = databaseConfigRepository.findById(project.getSourceDbId())
                .orElse(null);
        return source == null
                || source.resolvedFamily() == DatabaseType.DialectFamily.MYSQL;
    }

    /**
     * An administrator may fix a COMMENT (binlog text can be mojibake) and adapt dialect
     * details (identifier quoting, schema qualification, case, trailing semicolon). The
     * operation, table, columns, types and clause order must stay identical to the DDL the
     * CDC stream actually saw, or the target could silently diverge from the source layout.
     */
    private static void assertStructureUnchanged(ChangeLog entry, String edited) {
        String original = entry.getDetails()
                .substring(SyncStateWriter.SKIPPED_DDL_PREFIX.length());
        String expected = normalizeDdl(edited);
        if (normalizeDdl(original).equals(expected)) {
            return;
        }
        // A failed attempt stores the statement the service itself produced — schema
        // rewritten, table mapped — and the dialog prefills exactly that text on retry.
        // It is the same statement, already accepted once; rejecting it would strand every
        // mapped project until the admin types the source table name back by hand.
        String lastAttempt = entry.getTargetDdlSql();
        if (lastAttempt != null && normalizeDdl(lastAttempt).equals(expected)) {
            return;
        }
        throw new IllegalStateException("error.ddl.statementChanged");
    }

    static String normalizeDdl(String sql) {
        String s = stripSchemaQualification(sql == null ? "" : sql.strip());
        StringBuilder out = new StringBuilder(s.length());
        boolean inLiteral = false;
        boolean pendingSpace = false;
        for (int i = 0; i < s.length(); i++) {
            char c = s.charAt(i);
            if (inLiteral) {
                // Literal content is kept verbatim, case and spacing included: DEFAULT 'a"b'
                // and DEFAULT 'ab', or 'x' and 'X', are different statements. The old
                // whole-string quote-strip and upper-casing ran inside literals too and made
                // them compare equal — the "statement changed" rail let a semantically
                // different statement through.
                out.append(c);
                if (c == '\'') {
                    if (i + 1 < s.length() && s.charAt(i + 1) == '\'') {
                        out.append('\'');
                        i++;
                    } else {
                        inLiteral = false;
                    }
                }
                continue;
            }
            if (c == '\'') {
                if (pendingSpace && out.length() > 0) {
                    out.append(' ');
                }
                pendingSpace = false;
                out.append(c);
                inLiteral = true;
                continue;
            }
            if (c == '"' || c == '`' || c == '[' || c == ']') {
                continue;   // identifier quoting: spelling differences are tolerated
            }
            if (Character.isWhitespace(c)) {
                pendingSpace = true;
                continue;
            }
            // COMMENT '...' / COMMENT "..." carries display text, not structure; drop the
            // keyword together with the quoted text, but never a literal that merely
            // contains the word.
            if ((c == 'C' || c == 'c') && i + 7 <= s.length()
                    && (i == 0 || !isIdentifierChar(s.charAt(i - 1)))
                    && (i + 7 == s.length() || !isIdentifierChar(s.charAt(i + 7)))
                    && s.regionMatches(true, i, "COMMENT", 0, 7)) {
                int j = i + 7;
                while (j < s.length() && Character.isWhitespace(s.charAt(j))) {
                    j++;
                }
                if (j < s.length() && (s.charAt(j) == '\'' || s.charAt(j) == '"')) {
                    char quote = s.charAt(j);
                    int k = j + 1;
                    while (k < s.length()) {
                        if (s.charAt(k) == quote) {
                            if (quote == '\'' && k + 1 < s.length() && s.charAt(k + 1) == '\'') {
                                k += 2;
                                continue;
                            }
                            k++;
                            break;
                        }
                        k++;
                    }
                    i = k - 1;
                    pendingSpace = out.length() > 0;
                    continue;
                }
            }
            if (pendingSpace && out.length() > 0) {
                out.append(' ');
            }
            pendingSpace = false;
            out.append(Character.toUpperCase(c));
        }
        String result = out.toString().trim();
        while (result.endsWith(";")) {
            result = result.substring(0, result.length() - 1).trim();
        }
        return result;
    }

    private static boolean isIdentifierChar(char c) {
        return Character.isLetterOrDigit(c) || c == '_' || c == '$';
    }

    /**
     * A schema-qualified name: {@code db.table}, {@code `db`.`table`} or {@code "DB"."T"}.
     * The bare form must start with a letter, {@code _} or {@code $}, so a decimal
     * ({@code 1.5}) is never mistaken for a qualified name.
     */
    private static final Pattern QUALIFIED_NAME = Pattern.compile(
            "(?i)(`[^`]+`|\"[^\"]+\"|[A-Za-z_$][A-Za-z0-9_$]*)\\s*\\.\\s*"
                    + "(`[^`]+`|\"[^\"]+\"|[A-Za-z_$][A-Za-z0-9_$]*)");

    /**
     * Drop the schema part of {@code db.table} outside string literals. A quoted value is
     * data, not a name: {@code DEFAULT 'a.b'} and {@code DEFAULT 'x.b'} are different
     * defaults, and stripping the qualifier inside them made both normalize to
     * {@code 'B'} — {@link #assertStructureUnchanged} then accepted an edit that silently
     * changed the target's DEFAULT. The same pass made {@code DEFAULT 1.5} and
     * {@code DEFAULT 9.5} both read {@code DEFAULT 5}.
     */
    private static String stripSchemaQualification(String sql) {
        StringBuilder out = new StringBuilder(sql.length());
        int i = 0;
        int codeStart = 0;
        while (i < sql.length()) {
            if (sql.charAt(i) != '\'') {
                i++;
                continue;
            }
            int end = endOfStringLiteral(sql, i);
            out.append(QUALIFIED_NAME.matcher(sql.substring(codeStart, i)).replaceAll("$2"));
            out.append(sql, i, end);              // the literal itself stays verbatim
            i = end;
            codeStart = end;
        }
        out.append(QUALIFIED_NAME.matcher(sql.substring(codeStart)).replaceAll("$2"));
        return out.toString();
    }

    /** Index just past the closing quote of the literal starting at {@code start},
     * resolving {@code ''} escapes; an unterminated literal runs to the end. */
    private static int endOfStringLiteral(String sql, int start) {
        int i = start + 1;
        while (i < sql.length()) {
            if (sql.charAt(i) == '\'') {
                if (i + 1 < sql.length() && sql.charAt(i + 1) == '\'') {
                    i += 2;
                    continue;
                }
                return i + 1;
            }
            i++;
        }
        return sql.length();
    }

    private static String brief(Throwable failure, int limit) {
        String message = failure.getMessage() == null
                ? failure.getClass().getSimpleName() : failure.getMessage();
        message = message.replaceAll("[\\r\\n]+", " ").trim();
        return message.length() > limit ? message.substring(0, limit) + "..." : message;
    }
}
