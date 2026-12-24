package com.qqmu.jync.service.converter;

import java.sql.Connection;
import java.sql.SQLException;
import java.util.List;

import com.qqmu.jync.dto.meta.ColumnMeta;
import com.qqmu.jync.dto.meta.IndexMeta;
import com.qqmu.jync.dto.meta.ProcedureMeta;
import com.qqmu.jync.dto.meta.TableMeta;
import com.qqmu.jync.dto.meta.ViewMeta;
import com.qqmu.jync.model.DatabaseType;
import com.qqmu.jync.model.TargetIdentifierCase;

/**
 * Generates DDL and DML in one product's dialect.
 *
 * <p>A dialect writes SQL <em>for the target</em>; it receives metadata that was read from
 * the source, so every method is also the place where source type names are translated
 * into target ones via {@link #mapType(ColumnMeta, DatabaseType)}.
 */
public interface SqlDialect {

    DatabaseType.DialectFamily family();

    /**
     * When non-null, this dialect serves exactly that product, even though other products
     * share its {@link #family()} and have a generic family dialect of their own. Used for
     * a family member whose SQL diverges in one spot — e.g. openGauss shares the PostgreSQL
     * family but its default compatibility mode needs a MySQL-flavoured upsert.
     */
    default DatabaseType explicitType() {
        return null;
    }

    /**
     * The fetch size to use when streaming a large SELECT from a source of this dialect.
     *
     * <p>This is the one source-side concern a dialect carries: MySQL-protocol drivers
     * ignore ordinary fetch sizes and buffer the <em>entire</em> result set client-side,
     * so a full load of a big table becomes an out-of-memory risk unless the driver's
     * streaming sentinel is used. Drivers that honor plain fetch sizes keep the
     * configured value.
     */
    default int streamingFetchSize(int configured) {
        return configured;
    }

    /**
     * Whether a streamed read of this source needs the connection inside an explicit
     * transaction. The PostgreSQL driver buffers the whole result set when autocommit is
     * on, so its fetch size has no effect until a transaction is open; MySQL takes the
     * opposite route (a streaming sentinel in {@link #streamingFetchSize}) and everyone
     * else honors the plain fetch size.
     */
    default boolean requiresTransactionalSourceForStreaming() {
        return false;
    }

    /**
     * Whether a zone-less wall clock must travel as {@code setObject(java.sql.Timestamp)}
     * instead of the {@code java.time} value.
     *
     * <p>ClickHouse JDBC 0.11 renders {@code LocalDateTime}/{@code setTimestamp} through the
     * JVM default zone, so a cursor bound in Asia/Shanghai lands eight hours earlier on the
     * server and the window matches nothing; the same fields sent as a Timestamp object are
     * taken literally. Every other driver in the matrix reads {@code java.time} values as the
     * wall clock itself.
     */
    default boolean bindsWallClockAsTimestampObject() {
        return false;
    }

    /**
     * Whether a stream obtained from a result set stays readable after another column's
     * stream getter has been called on the same row. PostgreSQL, Oracle and MySQL keep the
     * streams independent; the SQL Server driver closes the previous stream as soon as the
     * next column's stream is requested, so a large value there must be drained into its
     * {@code LobValue} before the row mapper moves on to the next column.
     */
    default boolean streamsValidAcrossColumns() {
        return true;
    }

    /**
     * Whether {@code ResultSet.getCharacterStream()} materializes the whole string before
     * returning a reader (pgjdbc and its Kingbase/HighGo forks do: getString +
     * toCharArray). For such drivers treating a large TEXT/VARCHAR as a streamed LOB only
     * adds copies and per-char bookkeeping; read it inline instead.
     */
    default boolean materializesTextStreams() {
        return false;
    }

    /**
     * Whether the source driver's streaming LOB getters
     * ({@code getCharacterStream} / {@code getBinaryStream}) are unsupported.
     *
     * <p>Apache IoTDB 2.0.10 throws "Method not supported" from both getters while
     * {@code getString}/{@code getBytes} work, so its dialect answers true and every value is
     * read inline. A driver that cannot stream must not have its LOB columns classified as
     * streamable, or the whole table fails at the first such column. The default is the
     * negative form so every other product keeps its historical streaming behavior.
     */
    default boolean lobStreamingUnsupported() {
        return false;
    }

    /**
     * Largest string value this dialect can bind inline; anything larger must be sent as a
     * LOB handle. Oracle's answer is 4000: a {@code MERGE ... USING (SELECT ?)} projection
     * binds the placeholder as a LONG — not as the CLOB column it is assigned to — as soon
     * as the value outgrows VARCHAR2, and Oracle answers ORA-01461. Binary values answer to
     * a different limit; see {@link #maxInlineBinaryBindBytes()}.
     */
    default int maxInlineBindBytes() {
        return Integer.MAX_VALUE;
    }

    /**
     * Largest binary value this dialect can bind inline. Oracle's answer is 2000 — RAW's own
     * cap. Past it the driver switches to a LONG RAW, and a
     * {@code MERGE ... USING (SELECT ?)} projection keeps that type, so a BLOB column answers
     * ORA-01461 exactly as it does for oversized text. Dialects with a single ceiling
     * inherit their text one here.
     */
    default int maxInlineBinaryBindBytes() {
        return maxInlineBindBytes();
    }

    /**
     * Whether binary LOB values should be materialized and bound with {@code setBytes}
     * instead of the generic streamed LOB path.
     *
     * <p>Some PostgreSQL-family drivers (notably openGauss and the Huawei GaussDB driver)
     * reject the generic binary stream for {@code bytea} with
     * {@code incorrect binary data format in bind parameter N}, while accepting a real
     * {@code byte[]}. Plain pgjdbc streams fine, so this stays {@code false} by default and
     * only the dialects whose drivers need it opt in. The caller still gets a warning for
     * very large values; this only changes the wire representation.
     */
    default boolean bindsBinaryLobAsBytes() {
        return false;
    }

    /**
     * Whether a target column whose catalog type is the A-compatibility {@code blob} must
     * be bound through the driver's blob path ({@code setBlob}) instead of {@code setBytes}.
     *
     * <p>openGauss/GaussDB in A compatibility mode have a {@code blob} type that is distinct
     * from {@code bytea} ({@code blobMode} chooses which one a binary bind declares). A table
     * created by an external migration tool has whatever types the tool picked — typically
     * Oracle-flavoured {@code blob}/{@code clob} — so the write plan cannot assume the
     * PostgreSQL mapping ({@code bytea}) that a Jync-created table has. Binding bytes as
     * {@code bytea} into a {@code blob} column makes the server decode them as blob:
     * "incorrect binary data format in bind parameter N".
     *
     * <p>A dialect answering {@code true} also has the write path read the target table's
     * column type names, so only a column positively identified as {@code blob} takes the
     * blob path; anything else keeps its existing bind.
     */
    default boolean bindsACompatibilityBlobColumns() {
        return false;
    }

    /**
     * Whether numeric values must be bound with the target column's JDBC type rather than
     * the Java carrier's own type.
     *
     * <p>GaussDB's driver enables {@code batchMode} by default, and its proprietary batch
     * packet derives each column's type from the first row's bound value. A source
     * {@code Integer} written into a target {@code BIGINT} column (or the reverse) is then
     * encoded as int4 while the server decodes int8 — "incorrect binary data format in bind
     * parameter N" at bind time, with no bad SQL or data involved. Binding with the
     * column's type keeps the inference aligned and leaves the batch fast path usable.
     * Other targets keep the carrier type they always used.
     */
    default boolean bindsNumbersWithTargetType() {
        return false;
    }

    /**
     * Whether a table whose columns are all part of the primary key must be written through
     * the update-then-insert emulation.
     *
     * <p>openGauss/GaussDB's MySQL-flavoured {@code ON DUPLICATE KEY UPDATE} refuses to
     * assign a key column ("don't allow update on primary key or unique key", verified on a
     * real openGauss 5.0.0), so a key-only table has no valid native suffix at all. The
     * emulation's exists-probe turns the duplicate into a no-op, which is the idempotent
     * meaning this table shape actually has.
     */
    default boolean emulatesKeyOnlyUpsert() {
        return false;
    }

    /**
     * Whether a streamed LOB must first be copied into a server-side temporary LOB.
     * Oracle's MERGE projection binds the placeholder as a LONG, so
     * {@code setCharacterStream} fails the same way {@code setString} does;
     * {@code createClob()} + {@code setClob} is the only way to send a larger value.
     */
    default boolean requiresServerSideLob() {
        return false;
    }

    /**
     * Whether an empty string bound to a LOB column must be sent as an empty LOB rather than
     * an ordinary empty string. Oracle treats {@code ''} as NULL, so a NOT NULL CLOB column
     * would reject it with ORA-01400; an empty temporary CLOB keeps the value non-null.
     */
    default boolean bindsEmptyStringAsLob() {
        return false;
    }

    /**
     * Whether an empty {@code byte[]} bound to a binary LOB must be sent as an empty BLOB
     * rather than bytes. Oracle has no zero-length RAW: {@code setBytes(new byte[0])} lands
     * as NULL, so a non-null empty value would be lost (and a NOT NULL BLOB would reject
     * it). A zero-length temporary BLOB keeps it non-null.
     */
    default boolean bindsEmptyBinaryAsLob() {
        return false;
    }

    /**
     * Returns this dialect with the empty-string LOB rescue switched on or off, for
     * {@code sync.lob.oracle-empty-string-as-empty-clob}. Dialects that have no rescue
     * return themselves unchanged; the ones that do carry the choice into every instance
     * they derive (for example a version-specific copy rebuilt for a target server).
     */
    default SqlDialect withEmptyStringAsLob(boolean enabled) {
        return this;
    }

    /**
     * The JDBC type a value should be bound with for a column whose target type is
     * {@code effectiveType} (the mapped target type, not the source's). Dialects whose LOB
     * placeholders need to be typed override this; everyone else keeps the effective type.
     */
    default int bindJdbcType(ColumnMeta column, DatabaseType sourceType, int effectiveType) {
        return effectiveType;
    }

    /**
     * Whether a temporal target column must receive a real {@code java.sql} temporal value
     * instead of text. The row reader hands MySQL DATETIME over as the server's wall-clock
     * literal — Connector/J's {@code getTimestamp} would shift it across zones — and this
     * target products differ in what they can do with that text: PostgreSQL casts it
     * ({@code ?::timestamp}), MySQL/T-SQL/DB2 convert it implicitly, Oracle runs it through
     * the session's NLS format and rejects it (ORA-01843), and TDengine refuses the bind
     * outright (0x2303). Those answering {@code true} get the literal parsed into a
     * {@code java.time} temporal before binding.
     */
    default boolean requiresTypedTemporalBind() {
        return false;
    }

    /**
     * Whether a zone-less {@code LocalDateTime} must be bound as a {@code Timestamp} with an
     * explicit fixed-offset calendar instead of {@code setObject(idx, LocalDateTime)}.
     *
     * <p>Some drivers render a zone-less {@code java.time} value through the JVM's default
     * zone — Oracle's ojdbc8 21.5 does it for {@code setObject(LocalDateTime)} on DATE and
     * TIMESTAMP, and PgJDBC 42.x converts the value through {@link java.sql.Timestamp#valueOf}
     * for both {@code setObject} forms. Where the JVM zone's historical rules have no such
     * local time — Asia/Shanghai before 1949 has six — the value is moved forward an hour on
     * write. Binding the same fields through a UTC calendar hands the driver the wall clock
     * directly, so a pre-1949 {@code DATE}/{@code TIMESTAMP} lands unchanged.
     */
    default boolean bindsZoneLessTemporalThroughUtcCalendar() {
        return false;
    }

    /**
     * Statement that switches explicit-value inserts into an identity column for one table
     * ({@code SET IDENTITY_INSERT ... ON/OFF}); null when the product needs nothing. Only
     * SQL Server requires it — without it inserting the source's own id fails with error 544.
     */
    default String getSetIdentityInsertSql(String schema, String table, boolean on) {
        return null;
    }

    /**
     * Returns a dialect instance configured for the connected server's major version, or
     * {@code this} when the dialect's SQL is version-independent. The version comes from the
     * side the dialect serves — a target's identity syntax changed across releases (Oracle
     * 12c introduced AS IDENTITY), and a source's decides whether keys can be sampled.
     */
    default SqlDialect withServerMajorVersion(Integer majorVersion) {
        return this;
    }

    /**
     * Oracle-family only: preserve the source spelling (and quote it) instead of folding
     * bare identifiers to upper case. Other dialects ignore it.
     */
    default SqlDialect withPreserveIdentifierCase(boolean preserve) {
        return this;
    }

    /**
     * Target-side table/column/index identifier case policy. Only the target dialect gets
     * this setting; source dialects always preserve the metadata spelling.
     */
    default SqlDialect withTargetIdentifierCase(TargetIdentifierCase identifierCase) {
        return this;
    }

    /**
     * Quotes a schema name without applying the target table/column case policy. Schema
     * names are resolved separately and keep their configured/resolved spelling.
     */
    default String quoteSchemaIdentifier(String schema) {
        return quoteIdentifier(schema);
    }

    /**
     * Whether this dialect quotes identifiers exactly as the source spells them. Catalog
     * lookups must use the same rule: folding a preserved lower-case name to upper case
     * finds no object and makes an existing table look missing.
     */
    default boolean preservesIdentifierCase() {
        return false;
    }

    /**
     * Whether quoted target identifiers are case-sensitive in this product. PostgreSQL and
     * its derivatives preserve the case of every quoted identifier, so catalog lookups must
     * match exact names and two spellings differing only by case are two distinct tables.
     */
    default boolean quotedIdentifiersCaseSensitive() {
        return false;
    }

    /**
     * Resolves a target object name to the identifier the target actually stores: applies
     * the project's target case policy and the product's own bare-name folding (Oracle/
     * Dameng uppercase by default). Used for catalog/liveness comparisons, not for display.
     */
    default String resolveTargetIdentifier(String name) {
        return name;
    }

    /**
     * Pins one target object spelling exactly as the catalog stores it, bypassing the
     * dialect's bare-identifier folding for that name. Used when a case-folded target
     * already holds the table under a different spelling (for example a quoted lower-case
     * name) and Jync adopts that physical object instead of creating a case twin.
     */
    /**
     * A per-context dialect instance. Contexts pin adopted physical target spellings on
     * their dialect, so a Spring-managed shared dialect must not be mutated directly.
     */
    default SqlDialect isolatedCopy() {
        return this;
    }

    default void preserveExactTargetIdentifier(String name) {
    }

    /** Whether {@link #preserveExactTargetIdentifier(String)} pinned this exact spelling. */
    default boolean isExactTargetIdentifier(String name) {
        return false;
    }

    /**
     * Whether this dialect writes the column with the target's own auto-increment attribute
     * (DM8's {@code AUTO_INCREMENT}) rather than the sequence+trigger emulation. Callers use
     * it to decide that no post-load reseed is needed — after checking the target dictionary,
     * because tables created by an older build still carry the emulation.
     */
    default boolean hasNativeAutoIncrement(ColumnMeta column) {
        return false;
    }

    /**
     * Whether the connected server accepts window functions ({@code NTILE}, {@code ROW_NUMBER}),
     * which is how a full load splits a table into key ranges. MySQL 5.7 rejects the statement
     * with a syntax error, so every table of such a source would pay a failing query and fall
     * back to the sequential load; a dialect that knows its server's version answers false up
     * front. Unknown versions answer true: attempting once is cheaper than silently dropping
     * parallelism on a server that does support them.
     */
    default boolean supportsWindowFunctions() {
        return true;
    }

    /**
     * DDL that must run right after CREATE TABLE, one statement per list entry — e.g. the
     * sequence and trigger that emulate an identity column on products without native support.
     * Empty on every modern dialect.
     */
    default List<String> getPostCreateTableDdl(TableMeta table, String schema, String tableName,
                                               DatabaseType sourceType) {
        return List.of();
    }

    /**
     * DDL that must run after an ADD/MODIFY COLUMN, mirroring {@link #getPostCreateTableDdl}
     * for the single-column change path.
     */
    default List<String> getPostColumnChangeDdl(String schema, String table, ColumnMeta column,
                                                DatabaseType sourceType) {
        return List.of();
    }

    /**
     * Comment DDL for one column after an ADD/MODIFY. Kept separate from
     * {@link #getPostColumnChangeDdl} because a comment can be removed as well as set, and
     * MySQL carries the comment inline in the column definition instead.
     */
    default List<String> getColumnCommentDdl(String schema, String table, ColumnMeta column,
                                             DatabaseType sourceType) {
        return List.of();
    }

    /**
     * Table and column comment DDL for a table this cycle created. Separate from
     * {@link #getPostCreateTableDdl} because the latter also runs for existing tables (identity
     * companions), while reissuing every comment on every existing table would turn a large
     * structure sync into thousands of metadata-only statements.
     */
    default List<String> getCreatedTableCommentDdl(TableMeta table, String schema,
                                                   String tableName, DatabaseType sourceType) {
        return List.of();
    }

    /**
     * DDL that advances the column's value generator so the next omitted-value insert lands on
     * {@code nextValue} (typically MAX(column) + 1 after an initial load). Empty for dialects
     * without a generator. Statements are best-effort: a failure is logged, not fatal.
     */
    default List<String> getIdentityReseedDdl(String schema, String table, ColumnMeta column,
                                              long nextValue) {
        return List.of();
    }

    /** {@code SELECT MAX("col") FROM "schema"."table"} in this dialect's quoting. */
    default String getMaxValueSql(String schema, String table, String column) {
        return "SELECT MAX(" + quoteIdentifier(column) + ") FROM " + qualify(schema, table);
    }

    /**
     * Optional source-data validation before a full load. Most products enforce their key
     * columns as non-NULL at the source; Apache IoTDB TAG columns are nullable even though they
     * form the composite device key, so its dialect verifies no NULL TAG exists before the
     * keyset sampler can silently skip a row. The default is a no-op.
     */
    default void validateSourceTableData(Connection conn, String schema, TableMeta table)
            throws SQLException {
    }

    /**
     * The aggregate that yields a cycle's high-watermark upper bound over an
     * already-quoted column reference.
     *
     * <p>TDengine has no {@code MAX}/{@code MIN} over TIMESTAMP and answers with
     * "Invalid parameter data type"; its dialect substitutes {@code LAST} for that type,
     * while a numeric or string cursor keeps {@code MAX} — {@code LAST} returns the value
     * of the newest row by timestamp, not the largest value.
     *
     * @param jdbcType the cursor column's {@link java.sql.Types} type
     */
    default String highWatermarkMaxExpression(String columnRef, int jdbcType) {
        return "MAX(" + columnRef + ")";
    }

    /**
     * Whether an initial full load into a <em>confirmed-empty</em> target of this dialect may
     * write plain {@code INSERT} instead of the upsert. On an empty table the upsert's match
     * test can never fire, so it only adds per-row work; on a non-empty one the INSERT fails
     * with a unique violation, which is why the caller probes first and treats "could not
     * tell" as not empty.
     *
     * <p>True for the Oracle, MySQL and PostgreSQL families — the products whose upsert is a
     * per-row match/arbiter step a plain INSERT can skip.
     */
    default boolean supportsInsertFirstInitialLoad() {
        return false;
    }

    /**
     * One-row query that answers "does this target table have any rows?" for
     * {@link #supportsInsertFirstInitialLoad()}. The default LIMIT form fits the MySQL and
     * PostgreSQL families; products without LIMIT override it.
     */
    default String emptyTargetProbeSql(String schema, String table) {
        return "SELECT 1 FROM " + qualify(schema, table) + " LIMIT 1";
    }

    /** Wraps an identifier so reserved words and mixed case survive. */
    String quoteIdentifier(String name);

    /** {@code schema.name}, or just {@code name} when no schema applies. */
    String qualify(String schema, String name);

    /**
     * Bulk-load statement for the COPY fast path, or {@code null} when this dialect has no
     * bridged bulk protocol. PostgreSQL is the only family with one today (pgjdbc's
     * CopyManager over the COPY wire protocol); everyone else keeps batched writes.
     */
    /**
     * Whether this dialect's PostgreSQL-family parser accepts {@code INSERT ... ON CONFLICT}.
     * openGauss does not (it uses MERGE / ON DUPLICATE KEY UPDATE), while PostgreSQL,
     * Kingbase and HighGo do.
     */
    default boolean supportsOnConflictUpsert() {
        return false;
    }

    /**
     * Whether this dialect's upsert form is {@code INSERT ... ON DUPLICATE KEY UPDATE}
     * (MySQL/MariaDB, openGauss and GaussDB), which can also be applied to an
     * {@code INSERT ... SELECT} server-side statement.
     */
    default boolean supportsOnDuplicateKeyUpsert() {
        return false;
    }

    default String getCopyInSql(String schema, String table, List<String> columns) {
        return null;
    }

    /**
     * COPY statement for an already-qualified table name (the ETL path builds its qualified
     * name itself). {@code null} when this dialect has no bridged bulk protocol.
     */
    default String getCopyInSqlQualified(String qualifiedTable, List<String> columns) {
        return null;
    }

    /**
     * Decorates a plain batched INSERT so the server loads it through its direct-path (above
     * the high-water mark, buffer-cache bypassing) channel. Advisory by design: engines that
     * cannot honour the hint ignore it and keep the conventional path, so the decorated
     * statement never fails where the plain one would have worked. The default is a no-op.
     *
     * <p>Direct-path loading skips INSERT triggers and takes an exclusive table lock until
     * commit — acceptable on a first-pass baseline into a quiescent target, which is the
     * only shape this is ever applied to.
     */
    default String directPathInsertSql(String insertSql) {
        return insertSql;
    }

    /**
     * Translates a source column's type into this dialect.
     *
     * @param column     the source column, including size and scale
     * @param sourceType the product the column was read from, since some mappings are
     *                   only correct for a specific source (e.g. Oracle NUMBER)
     */
    String mapType(ColumnMeta column, DatabaseType sourceType);

    /**
     * Adapts a type declaration as produced by {@link #mapType} (a DDL column type) into a
     * type name legal inside {@code CAST(expr AS type)} for this product.
     *
     * <p>Most dialects accept the same type names in both positions. MySQL does not: its
     * CAST allowlist is CHAR/NCHAR (not VARCHAR), SIGNED/UNSIGNED (not INT/BIGINT),
     * DATETIME (not TIMESTAMP), BINARY (not VARBINARY) and so on. Returns {@code null} when
     * the declaration has no CAST form at all (e.g. ENUM, YEAR), so callers block instead
     * of emitting SQL the target rejects.
     */
    default String castType(String declaration) {
        return declaration;
    }

    String getCreateTableSql(TableMeta table, String targetSchema, String targetTable,
                             DatabaseType sourceType);

    /**
     * Same as {@link #getCreateTableSql} but without inheriting the source table's charset
     * and collation. MySQL targets retry with this when the server does not know the source
     * collation (for example an 8.0 {@code utf8mb4_0900_ai_ci} source into a 5.7 target).
     */
    default String getCreateTableSqlWithoutCharset(TableMeta table, String targetSchema,
                                                   String targetTable, DatabaseType sourceType) {
        return getCreateTableSql(table, targetSchema, targetTable, sourceType);
    }

    /** DDL to add one column to an existing table. */
    String getAddColumnSql(String schema, String table, ColumnMeta column, DatabaseType sourceType);

    /** Charset-free fallback for ADD COLUMN when the target rejects a source collation. */
    default String getAddColumnSqlWithoutCharset(String schema, String table, ColumnMeta column,
                                                  DatabaseType sourceType) {
        return getAddColumnSql(schema, table, column, sourceType);
    }

    /** Charset-free fallback for ADD COLUMN with a known source table. */
    default String getAddColumnSqlWithoutCharset(String schema, String table, ColumnMeta column,
                                                  DatabaseType sourceType,
                                                  TableMeta sourceTable) {
        return getAddColumnSql(schema, table, column, sourceType, sourceTable);
    }

    /**
     * {@code ADD COLUMN} for a column of a known source table, so a target with whole-table
     * constraints (MySQL's row-size budget) can keep using the plan the table was created
     * with instead of re-mapping the column in isolation.
     */
    default String getAddColumnSql(String schema, String table, ColumnMeta column,
                                   DatabaseType sourceType, TableMeta sourceTable) {
        return getAddColumnSql(schema, table, column, sourceType);
    }

    /** DDL to widen or otherwise change a column's type or nullability. */
    String getModifyColumnSql(String schema, String table, ColumnMeta column, DatabaseType sourceType);

    /** Charset-free fallback for MODIFY COLUMN when the target rejects a source collation. */
    default String getModifyColumnSqlWithoutCharset(String schema, String table,
                                                     ColumnMeta column, DatabaseType sourceType) {
        return getModifyColumnSql(schema, table, column, sourceType);
    }

    /** Charset-free fallback for MODIFY COLUMN with a known source table. */
    default String getModifyColumnSqlWithoutCharset(String schema, String table,
                                                     ColumnMeta column, DatabaseType sourceType,
                                                     TableMeta sourceTable) {
        return getModifyColumnSql(schema, table, column, sourceType, sourceTable);
    }

    /** {@link #getModifyColumnSql(String, String, ColumnMeta, DatabaseType)} with the table. */
    default String getModifyColumnSql(String schema, String table, ColumnMeta column,
                                      DatabaseType sourceType, TableMeta sourceTable) {
        return getModifyColumnSql(schema, table, column, sourceType);
    }

    String getDropColumnSql(String schema, String table, String columnName);

    /**
     * DDL that sets (or, with a null/blank comment, clears) an existing table's comment.
     *
     * <p>Null means the target cannot change a table comment without rebuilding the table,
     * or the product has no table comments at all; the caller then skips the update instead
     * of failing the whole structure sync over a cosmetic difference.
     */
    default String getAlterTableCommentSql(String schema, String table, String comment) {
        return null;
    }

    String getCreateIndexSql(IndexMeta index, String schema, String table);

    /**
     * {@code CREATE INDEX} for an index on a table whose columns may have been narrowed for
     * the target. Most products accept any column type in a key and ignore the table.
     *
     * <p>MySQL is the exception: a column this dialect narrowed to LONGTEXT needs a key
     * length, and only the table's shape says which columns those are — so the owning table
     * travels with the index.
     *
     * @return the DDL, or {@code null} when this target cannot create the index as the
     *         source defines it; the caller then skips the index instead of failing.
     */
    default String getCreateIndexSql(IndexMeta index, String schema, String table,
                                     TableMeta sourceTable, DatabaseType sourceType) {
        return getCreateIndexSql(index, schema, table);
    }

    /**
     * Whether this target can recreate a source partial index ({@code ... WHERE predicate}).
     * A dialect that cannot must skip the index instead of creating a stricter full unique
     * index that rejects rows the source allows.
     */
    default boolean supportsPartialIndexes(DatabaseType sourceType) {
        return false;
    }

    /** Whether this target dialect can recreate an index with the given access method. */
    default boolean supportsIndexAccessMethod(String method) {
        return false;
    }

    /** Whether this target dialect can express a UNIQUE index with NULLS NOT DISTINCT. */
    default boolean supportsNullsNotDistinctIndexes() {
        return false;
    }

    String getDropIndexSql(IndexMeta index, String schema, String table);

    /** {@code CREATE OR REPLACE VIEW} where supported, otherwise a drop-and-create pair. */
    List<String> getCreateViewSql(ViewMeta view, String schema, DatabaseType sourceType);

    /**
     * True when a view CREATE cannot replace an existing view here, so
     * {@link #getCreateViewSql} drops it first.
     *
     * <p>A DDL override runs verbatim, outside that sequence. Without the same drop, a retried
     * override fails with "already exists" on every cycle once the view is present — the
     * failure never converges because the snapshot that would retire it is never written.
     */
    default boolean dropsBeforeViewCreate() {
        return false;
    }

    List<String> getCreateProcedureSql(ProcedureMeta procedure, String schema, DatabaseType sourceType);

    /**
     * True when a routine CREATE cannot replace an existing routine here, so
     * {@link #getCreateProcedureSql} drops it first.
     *
     * <p>A DDL override runs verbatim, outside that sequence. Without the same drop, a retried
     * override fails with "already exists" on every cycle once its object is present — the
     * failure never converges because the snapshot that would retire it is never written.
     */
    default boolean dropsBeforeRoutineCreate() {
        return false;
    }

    String getDropTableSql(String schema, String table);

    String getDropViewSql(String schema, String view);

    /** Drop a view, optionally a materialized view (dialects without matviews ignore it). */
    default String getDropViewSql(String schema, String view, boolean materialized) {
        return getDropViewSql(schema, view);
    }

    String getDropProcedureSql(String schema, String procedure, boolean isFunction);

    /**
     * Whether this dialect's upsert can carry the "something really differs" condition that
     * makes an unchanged replayed row report zero affected rows. Dialects whose form has no
     * place for it (MySQL's {@code ON DUPLICATE KEY UPDATE}, openGauss's variant, Vastbase's
     * rejected trailing WHERE) answer {@code false}; the caller then skips the target-column
     * dictionary read that would otherwise decide an answer the dialect cannot use.
     */
    default boolean supportsUpsertGuard() {
        return true;
    }

    /**
     * Whether the engine should emulate the upsert as {@code UPDATE … WHERE key AND differs}
     * followed by an {@code INSERT} when a guarded incremental window is written, because the
     * dialect's native upsert has no place for that condition. Bulk loads and unguarded
     * windows keep the native statement.
     */
    default boolean emulatesUpsertGuard() {
        return false;
    }

    /**
     * {@code UPDATE … SET … WHERE key = ?}, used by the update-then-insert fallback. With
     * {@code guardUnchanged} the WHERE also requires a non-key value to differ, so a replayed
     * row reports zero affected rows. Returns null when every column is part of the key.
     */
    String getUpdateByPkSql(String schema, String table, List<String> columns,
                            List<String> pkColumns, boolean guardUnchanged);

    /** {@code SELECT 1 FROM t WHERE key = ?}, the existence probe of the fallback. */
    String getSelectByPkSql(String schema, String table, List<String> pkColumns);

    /**
     * An idempotent insert-or-update statement — the core of safe re-delivery.
     *
     * <p>Because the sync cursor is only advanced after a successful target commit, a crash
     * or an overlap window can cause the same row to be presented twice. This statement
     * must therefore converge to the same final state whether it runs once or many times.
     *
     * @param pkColumns key columns used to detect an existing row; when empty the dialect
     *                  falls back to a plain insert and the caller must not rely on
     *                  idempotency
     * @return SQL with {@code ?} placeholders; the binding order is defined by
     *         {@link #upsertBindOrder(List, List)}
     */
    String getUpsertSql(String schema, String table, List<String> columns, List<String> pkColumns);

    /**
     * Typed variant: {@code columnJdbcTypes} maps a column name to the JDBC type of the
     * column the bind lands in, so dialects that need one can render an explicit cast on
     * the placeholder (openGauss/PostgreSQL reject a varchar bind into a TIME column
     * without {@code ::time}). A null map means plain {@code ?} placeholders, exactly
     * like the untyped variant.
     */
    default String getUpsertSql(String schema, String table, List<String> columns,
                                List<String> pkColumns,
                                java.util.Map<String, Integer> columnJdbcTypes) {
        return getUpsertSql(schema, table, columns, pkColumns);
    }

    /**
     * As the typed variant, plus {@code guardUnchangedRows}: the caller has read the target
     * columns' real types and vouched that every non-key one can be compared with {@code =}
     * and {@code <>}. Dialects that rewrite a matched row should then add a "something really
     * differs" condition, so that a replayed row that is already identical reports zero
     * affected rows — the way MySQL's upsert does by itself. It matters because a cursor with
     * a safety margin replays its last second every cycle, and without the condition each
     * replay is booked as a change.
     *
     * <p>Callers must not pass {@code true} on a hunch: on Oracle comparing a CLOB fails the
     * whole statement (ORA-22848), which is worse than an extra log line. The default keeps
     * the plain upsert, so a dialect that has not implemented the condition stays correct.
     */
    default String getUpsertSql(String schema, String table, List<String> columns,
                                List<String> pkColumns,
                                java.util.Map<String, Integer> columnJdbcTypes,
                                boolean guardUnchangedRows) {
        return getUpsertSql(schema, table, columns, pkColumns, columnJdbcTypes);
    }

    /**
     * As the guarded typed variant, plus {@code columnTypeDeclarations}: a per-column DDL type
     * declaration as produced by {@link #mapType} (then {@link #castType}), which dialects that
     * type their parameter markers wrap each placeholder with, e.g.
     * {@code CAST(? AS VARCHAR(36))}.
     *
     * <p>DB2's MERGE feeds each {@code USING (VALUES ...)} marker to several consumers at once
     * (the ON predicate, WHEN MATCHED UPDATE and WHEN NOT MATCHED INSERT). An untyped marker is
     * resolved once per consumer, and when two resolutions disagree DB2 fails the statement with
     * SQL0418 / SQLSTATE 42610 ("&lt;column&gt; already resolved to different type"). The cast
     * pins the marker to one type. A null or missing declaration leaves that column's marker
     * untyped, which the other dialects want.
     */
    default String getUpsertSql(String schema, String table, List<String> columns,
                                List<String> pkColumns,
                                java.util.Map<String, Integer> columnJdbcTypes,
                                boolean guardUnchangedRows,
                                java.util.Map<String, String> columnTypeDeclarations) {
        return getUpsertSql(schema, table, columns, pkColumns, columnJdbcTypes,
                guardUnchangedRows);
    }

    /**
     * The order in which values must be bound to the statement from
     * {@link #getUpsertSql}. Dialects that repeat values (for example a MERGE that names
     * them in both the USING clause and the UPDATE clause) return a longer list.
     */
    List<String> upsertBindOrder(List<String> columns, List<String> pkColumns);

    /** {@code DELETE FROM t WHERE pk1 = ? AND pk2 = ?}. */
    String getDeleteByPkSql(String schema, String table, List<String> pkColumns);

    /** Paged read of a source table, used for the initial full load. */
    String getPaginationSql(String baseSql, long offset, int limit);

    /**
     * Whether {@link #getPaginationSql} can express a non-zero offset, which a keyless table's
     * OFFSET walk needs from its second page on. Dialects whose offset form needs a server
     * release they cannot verify at this point answer false: failing on page two — after page
     * one committed — is worse than keeping the classic single streamed read.
     */
    default boolean supportsOffsetPaging() {
        return true;
    }

    /**
     * Paged read that also projects exactly {@code columnRefs} in the pagination wrapper.
     *
     * <p>Most products page by appending {@code LIMIT/OFFSET} or {@code OFFSET/FETCH} to the
     * statement, so the default is {@link #getPaginationSql}. It matters only where the wrapper
     * adds a helper column that an outer {@code SELECT *} would surface: Oracle's ROWNUM form
     * does, and a leaked {@code RNUM_} column would enter the copy's INSERT column list and fail
     * every page with "column not found". Such dialects override this method.
     *
     * @param baseSql    statement selecting the same columns, already ordered
     * @param columnRefs quoted column references, in projection order
     */
    default String getProjectedPaginationSql(String baseSql, List<String> columnRefs,
                                             long offset, int limit) {
        return getPaginationSql(baseSql, offset, limit);
    }

    /** Statement that disables foreign key enforcement, or null when unsupported. */
    String getDisableConstraintsSql();

    String getEnableConstraintsSql();

    /**
     * Scoped variant toggling constraints only on the given target tables.
     *
     * <p>Default keeps the unscoped form for toggles that are connection-session scoped
     * (MySQL's {@code FOREIGN_KEY_CHECKS}). Dialects whose toggle is persistent DDL
     * (SQL Server) override it so unrelated tables in a shared database are untouched.
     * Returns null when the table list is empty.
     */
    default String getDisableConstraintsSql(String schema, List<String> tables) {
        return getDisableConstraintsSql();
    }

    default String getEnableConstraintsSql(String schema, List<String> tables) {
        return getEnableConstraintsSql();
    }

    /**
     * The scoped toggle as individual statements, to be executed one per table.
     *
     * <p>A driver aborts the rest of a multi-statement batch on the first failure. That is
     * tolerable for a session-scoped toggle (MySQL's flags die with the connection) but not
     * for SQL Server's, which is persistent table metadata: one table whose ALTER fails would
     * leave every table after it with checks still on — or, on the re-enable path, still off
     * and unenforced long after the connection is gone. SQL Server therefore overrides this
     * with one statement per table.
     */
    default List<String> getConstraintToggleStatements(String schema, List<String> tables,
                                                      boolean disable) {
        String sql = disable ? getDisableConstraintsSql(schema, tables)
                : getEnableConstraintsSql(schema, tables);
        return sql == null || sql.isBlank() ? List.of() : List.of(sql);
    }

    /**
     * Whether this dialect can switch foreign-key enforcement off for the duration of a load,
     * in either the session-scoped or the per-table form.
     *
     * <p>When it cannot (Oracle and its look-alikes, PostgreSQL, ...), the data phase loads
     * with the target's foreign keys enforced, so the engine must load parents before children
     * and therefore keeps reading the source foreign-key dictionary.
     */
    default boolean supportsConstraintToggle() {
        String sql = getDisableConstraintsSql();
        return sql != null && !sql.isBlank();
    }

    /**
     * The product's identifier length limit, or 0 when it is unknown or unlimited.
     *
     * <p>Used to refuse a name before the target rejects it mid-load with an error that names
     * neither the mapping that produced the name nor the limit it broke. The unit is the one
     * the product documents: see {@link #identifierLimitInBytes()}.
     */
    default int maxIdentifierBytes() {
        return 0;
    }

    /**
     * Whether {@link #maxIdentifierBytes()} counts bytes rather than characters.
     *
     * <p>Oracle and PostgreSQL count bytes; MySQL and SQL Server document a character limit.
     * Measuring every product in bytes would refuse a legal multi-byte name — 22 CJK
     * characters already exceed MySQL's 64 "bytes" — and a false refusal blocks a table that
     * used to sync.
     */
    default boolean identifierLimitInBytes() {
        return true;
    }

    /**
     * The same dialect, told which product it serves.
     *
     * <p>Only a dialect shared by several products with different limits has anything to say
     * here: the Oracle dialect also speaks 达梦 and 崖山, whose identifier limits are not
     * Oracle's. Everything else returns itself.
     */
    default SqlDialect forProduct(DatabaseType type) {
        return this;
    }

    /**
     * Placeholder for a value the SQL <em>compares</em> a column against, such as the
     * watermark in {@code cursor <= ?}. Plain {@code ?} unless the driver cannot infer the
     * parameter's type from the comparison alone.
     *
     * <p>PostgreSQL is the case that matters: a fractional TIME cursor is persisted and
     * re-bound as text (ruling R5), and pgjdbc sends a bare {@code ?} against a {@code time}
     * column as VARCHAR, which the server rejects with "operator does not exist: time
     * without time zone > character varying". The cast is not needed where the value is
     * written into a column (the type comes from the INSERT), only where it bounds a
     * predicate.
     */
    default String comparisonPlaceholder(Integer jdbcType) {
        return "?";
    }

    /**
     * Value-aware form of {@link #comparisonPlaceholder(Integer)}: a special literal cursor
     * (PostgreSQL's {@code '-infinity'}) needs an explicit cast that the type alone cannot
     * justify — the bare placeholder exists precisely for the ordinary bound values. The
     * default keeps the type-only decision.
     */
    default String comparisonPlaceholder(Integer jdbcType, Object value) {
        return comparisonPlaceholder(jdbcType);
    }

    String getTruncateSql(String schema, String table);

    /**
     * Truncate variant carrying the source's {@code RESTART IDENTITY} flag. Dialects that
     * cannot express it keep the plain form; PostgreSQL-family targets append the clause.
     */
    default String getTruncateSql(String schema, String table, boolean restartIdentity) {
        return getTruncateSql(schema, table);
    }

    /** Renders a literal for a DEFAULT clause, quoting only when the type needs it. */
    String renderDefaultValue(ColumnMeta column);

    /**
     * Visible notes for column defaults that will be omitted on this target (incompatible
     * with the mapped type, non-portable expression, etc.). Returns an empty list when every
     * source default can be carried over; callers surface the notes in change logs/precheck.
     *
     * @param columnNames null/empty means all columns of the table; otherwise only the named
     *                    columns (case-insensitive) are inspected
     */
    default List<String> omittedDefaultNotices(TableMeta table, DatabaseType sourceType,
                                               java.util.Collection<String> columnNames) {
        return List.of();
    }

    /** True when this dialect can express the change as ALTER rather than a table rebuild. */
    boolean supportsAlterColumnType();
}
