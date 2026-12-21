package com.qqmu.jync.service.etl;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyInt;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.ArgumentMatchers.isNull;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import java.sql.Connection;
import java.sql.DatabaseMetaData;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.ResultSetMetaData;
import java.sql.SQLException;
import java.util.List;

import org.junit.jupiter.api.Test;

/**
 * Whether the target enforces uniqueness on exactly the configured upsert key.
 *
 * <p>{@code INSERT ... ON DUPLICATE KEY UPDATE} only converges when a unique index on exactly
 * the key columns exists: a unique index on more columns, a non-unique one, or one belonging
 * to a table whose name merely matches the LIKE pattern cannot make a repeated key collide.
 */
class EtlUpsertIndexesTest {

    @Test
    void aUniqueIndexOnExactlyTheKeysCoversThem() throws SQLException {
        Connection target = target(new IndexRow("PRIMARY", "ID", "dst", true));

        assertThat(EtlUpsertIndexes.coversKeys(target, "dst", List.of("id"))).isTrue();
    }

    @Test
    void theMatchIgnoresCase() throws SQLException {
        Connection target = target(new IndexRow("UK_ID", "id", "dst", true));

        assertThat(EtlUpsertIndexes.coversKeys(target, "dst", List.of("ID"))).isTrue();
    }

    @Test
    void anIndexOnMoreColumnsThanTheKeysDoesNotCoverThem() throws SQLException {
        // A key that is only unique together with a second column can repeat with another
        // value of it — ON DUPLICATE KEY would then insert instead of update.
        Connection target = target(new IndexRow("UK_ID_NAME", "ID", "dst", true),
                new IndexRow("UK_ID_NAME", "NAME", "dst", true));

        assertThat(EtlUpsertIndexes.coversKeys(target, "dst", List.of("id"))).isFalse();
    }

    @Test
    void anIndexOnFewerColumnsThanTheKeysDoesNotCoverThem() throws SQLException {
        Connection target = target(new IndexRow("UK_ID", "ID", "dst", true));

        assertThat(EtlUpsertIndexes.coversKeys(target, "dst", List.of("id", "name")))
                .isFalse();
    }

    @Test
    void aNonUniqueIndexDoesNotCover() throws SQLException {
        Connection target = target(new IndexRow("IDX_ID", "ID", "dst", false));

        assertThat(EtlUpsertIndexes.coversKeys(target, "dst", List.of("id"))).isFalse();
    }

    @Test
    void anIndexOfATableWhoseNameMerelyMatchesThePatternDoesNotAnswer() throws SQLException {
        // The table argument is a LIKE pattern: asking for dst also returns dst_old.
        Connection target = target(new IndexRow("PRIMARY", "ID", "dst_old", true));

        assertThat(EtlUpsertIndexes.coversKeys(target, "dst", List.of("id"))).isFalse();
    }

    @Test
    void aFunctionalKeyPartDisqualifiesTheWholeIndex() throws SQLException {
        // MySQL reports a null COLUMN_NAME for an expression part, e.g. UNIQUE
        // ((lower(name)), id): dropping only that part would make the index look like a
        // unique index on the configured keys, which it is not.
        Connection target = target(new IndexRow("UK_NAME_EXPR", "NAME", "dst", true),
                new IndexRow("UK_NAME_EXPR", null, "dst", true));

        assertThat(EtlUpsertIndexes.coversKeys(target, "dst", List.of("name"))).isFalse();
    }

    @Test
    void aPrefixIndexPartDoesNotCoverTheWholeColumn() throws SQLException {
        // UNIQUE KEY uk_email (email(32)) matches only the first 32 characters: two distinct
        // addresses that share that prefix must not be treated as the same key, or the
        // native upsert silently overwrites one with the other.
        Connection target = target(new IndexRow("UK_EMAIL", "EMAIL", "dst", true, 32));

        assertThat(EtlUpsertIndexes.coversKeys(target, "dst", List.of("email"))).isFalse();
    }

    @Test
    void aSecondUniqueIndexOnOtherColumnsDisqualifiesTheNativeUpsert() throws SQLException {
        // MySQL fires ON DUPLICATE KEY UPDATE on ANY unique index. With a primary key on the
        // configured id and a second UNIQUE(email), a source row whose email already exists
        // under another id updates THAT row instead of inserting id — silent corruption.
        Connection target = target(new IndexRow("PRIMARY", "ID", "dst", true),
                new IndexRow("UK_EMAIL", "EMAIL", "dst", true));

        assertThat(EtlUpsertIndexes.coversKeys(target, "dst", List.of("id"))).isFalse();
    }

    @Test
    void aSupersetUniqueIndexDoesNotDisqualifyTheNativeUpsert() throws SQLException {
        // Every part of the key is in this index, so a conflict on it always names a row with
        // the same key; the primary key on the keys guarantees equal keys collide.
        Connection target = target(new IndexRow("PRIMARY", "ID", "dst", true),
                new IndexRow("UK_ID_NAME", "ID", "dst", true),
                new IndexRow("UK_ID_NAME", "NAME", "dst", true));

        assertThat(EtlUpsertIndexes.coversKeys(target, "dst", List.of("id"))).isTrue();
    }

    @Test
    void aPrefixOnlyUniqueIndexDisqualifiesEvenWhenAFullIndexExists() throws SQLException {
        // UNIQUE(email(16)) can collide between two distinct addresses that share a prefix,
        // so the native upsert could land on a row with a different key.
        Connection target = target(new IndexRow("UK_EMAIL_PREFIX", "EMAIL", "dst", true, 16),
                new IndexRow("UK_EMAIL_FULL", "EMAIL", "dst", true, null));

        assertThat(EtlUpsertIndexes.coversKeys(target, "dst", List.of("email"))).isFalse();
    }

    @Test
    void aDriverWithoutSubPartStillRecognisesTheKeyIndex() throws SQLException {
        // SUB_PART is a Connector/J extension. SQL Server's getIndexInfo has no such
        // column and throws "列名 SUB_PART 无效" when it is read, which used to abort the
        // probe and force every SQL Server target into the row-by-row emulation (much
        // slower than the native MERGE). The key index must still be recognised.
        Connection target = connectionWith(indexRowsWithoutSubPart(
                new IndexRow("PK_ST_ONLINE_ZQ", "ID", "ST_Online_ZQ", true)));

        assertThat(EtlUpsertIndexes.coversKeys(target, "ST_Online_ZQ", List.of("id")))
                .isTrue();
    }

    @Test
    void unreadableMetadataIsNotACover() throws SQLException {
        Connection target = mock(Connection.class);
        when(target.getMetaData()).thenThrow(new SQLException("dictionary unavailable"));

        // Guessing "covered" would duplicate rows on every run; the emulation is always safe.
        assertThat(EtlUpsertIndexes.coversKeys(target, "dst", List.of("id"))).isFalse();
    }

    /**
     * With no schema argument, a driver reports {@code dst}'s indexes in EVERY schema of the
     * database. The unqualified target resolves in the connection's own schema, so another
     * schema's same-named table must not answer for it: the native upsert would then run
     * against a table that carries no such constraint (PostgreSQL rejects it outright).
     */
    @Test
    void aSameNamedTableInAnotherSchemaDoesNotAnswerForAnUnqualifiedTarget() throws SQLException {
        Connection target = mock(Connection.class);
        DatabaseMetaData metadata = mock(DatabaseMetaData.class);
        when(target.getMetaData()).thenReturn(metadata);
        when(target.getCatalog()).thenReturn("APP");
        when(target.getSchema()).thenReturn("PUBLIC");
        ResultSet otherSchema = indexRows(new IndexRow("PRIMARY", "ID", "dst", true));
        ResultSet ownSchema = indexRows();
        when(metadata.getIndexInfo(eq("APP"), isNull(), eq("dst"), eq(true), eq(true)))
                .thenReturn(otherSchema);
        when(metadata.getIndexInfo(eq("APP"), eq("PUBLIC"), eq("dst"), eq(true), eq(true)))
                .thenReturn(ownSchema);

        assertThat(EtlUpsertIndexes.coversKeys(target, "dst", List.of("id"))).isFalse();
    }

    /**
     * A qualified target ({@code ODS.dst}) is probed in its own schema. The qualifier of a
     * non-MySQL target is a schema, not the JDBC catalog, so it belongs in the schema
     * argument; without it the answer could come from a same-named table elsewhere.
     */
    @Test
    void aQualifiedTargetIsProbedInItsOwnSchema() throws SQLException {
        Connection target = mock(Connection.class);
        DatabaseMetaData metadata = mock(DatabaseMetaData.class);
        when(target.getMetaData()).thenReturn(metadata);
        when(target.getCatalog()).thenReturn("APP");
        when(target.getSchema()).thenReturn("PUBLIC");
        ResultSet anywhere = indexRows();
        ResultSet odsSchema = indexRows(new IndexRow("PRIMARY", "ID", "dst", true));
        when(metadata.getIndexInfo(any(), any(), eq("dst"), eq(true), eq(true)))
                .thenReturn(anywhere);
        when(metadata.getIndexInfo(eq("APP"), eq("ODS"), eq("dst"), eq(true), eq(true)))
                .thenReturn(odsSchema);

        assertThat(EtlUpsertIndexes.coversKeys(target, "ODS.dst", List.of("id"))).isTrue();
    }

    /**
     * MySQL has no schemas: a qualified target {@code OTHER.dst} lives in another database,
     * so the catalog argument must be OTHER, not the connection's current database. Reading
     * the current database's same-named table could falsely report a unique key and make the
     * native upsert duplicate rows in OTHER.
     */
    @Test
    void mysqlQualifiedTargetIsProbedInItsNamedDatabase() throws SQLException {
        Connection target = mock(Connection.class);
        DatabaseMetaData metadata = mock(DatabaseMetaData.class);
        when(target.getMetaData()).thenReturn(metadata);
        when(target.getCatalog()).thenReturn("APP");
        ResultSet wrongDatabase = indexRows(new IndexRow("uk_id", "ID", "dst", true));
        ResultSet targetDatabase = indexRows();
        when(metadata.getIndexInfo(eq("APP"), isNull(), eq("dst"), eq(true), eq(true)))
                .thenReturn(wrongDatabase);
        when(metadata.getIndexInfo(eq("OTHER"), isNull(), eq("dst"), eq(true), eq(true)))
                .thenReturn(targetDatabase);

        assertThat(EtlUpsertIndexes.coversKeys(target, "OTHER.dst", List.of("id"),
                com.qqmu.jync.model.DatabaseType.MYSQL)).isFalse();
    }

    @Test
    void aPartialUniqueIndexDoesNotCoverTheKeys() throws SQLException {
        Connection target = mock(Connection.class);
        DatabaseMetaData metadata = mock(DatabaseMetaData.class);
        when(target.getMetaData()).thenReturn(metadata);
        when(target.getCatalog()).thenReturn("APP");
        ResultSet rs = mock(ResultSet.class);
        ResultSetMetaData shape = mock(ResultSetMetaData.class);
        String[] columns = {"TYPE", "INDEX_NAME", "TABLE_NAME", "NON_UNIQUE",
                "COLUMN_NAME", "FILTER_CONDITION"};
        when(rs.getMetaData()).thenReturn(shape);
        when(shape.getColumnCount()).thenReturn(columns.length);
        when(shape.getColumnLabel(anyInt()))
                .thenAnswer(inv -> columns[inv.<Integer>getArgument(0) - 1]);
        when(shape.getColumnName(anyInt()))
                .thenAnswer(inv -> columns[inv.<Integer>getArgument(0) - 1]);
        when(metadata.getIndexInfo(any(), any(), anyString(), eq(true), eq(true)))
                .thenReturn(rs);
        when(rs.next()).thenReturn(true, false);
        when(rs.getShort("TYPE")).thenReturn(DatabaseMetaData.tableIndexOther);
        when(rs.getString("INDEX_NAME")).thenReturn("uq_partial");
        when(rs.getString("TABLE_NAME")).thenReturn("dst");
        when(rs.getString("COLUMN_NAME")).thenReturn("id");
        when(rs.getString("FILTER_CONDITION")).thenReturn("active");
        when(rs.getBoolean("NON_UNIQUE")).thenReturn(false);

        assertThat(EtlUpsertIndexes.coversKeys(target, "dst", List.of("id"))).isFalse();
    }

    @Test
    void aQualifiedSchemaNamedLikeTheDatabaseStillScopesTheIndexLookup() throws SQLException {
        Connection target = mock(Connection.class);
        DatabaseMetaData metadata = mock(DatabaseMetaData.class);
        when(target.getMetaData()).thenReturn(metadata);
        when(target.getCatalog()).thenReturn("app");
        when(target.getSchema()).thenReturn("public");
        ResultSet otherSchema = indexRows(new IndexRow("UK_PUBLIC", "ID", "dst", true));
        ResultSet ownSchema = indexRows();
        when(metadata.getIndexInfo(eq("app"), isNull(), eq("dst"), eq(true), eq(true)))
                .thenReturn(otherSchema);
        when(metadata.getIndexInfo(eq("app"), eq("app"), eq("dst"), eq(true), eq(true)))
                .thenReturn(ownSchema);

        assertThat(EtlUpsertIndexes.coversKeys(target, "app.dst", List.of("id"),
                com.qqmu.jync.model.DatabaseType.POSTGRESQL)).isFalse();
    }

    @Test
    void aPostgresDeferrableUniqueIndexDoesNotCoverTheKey() throws SQLException {
        Connection target = postgresTargetWithIndex(false);

        assertThat(EtlUpsertIndexes.coverage(target, "dst", List.of("id"),
                com.qqmu.jync.model.DatabaseType.POSTGRESQL))
                .isEqualTo(EtlUpsertIndexes.KeyCoverage.DEFERRABLE);
        assertThat(EtlUpsertIndexes.coversKeys(target, "dst", List.of("id"),
                com.qqmu.jync.model.DatabaseType.POSTGRESQL)).isFalse();
    }

    @Test
    void anImmediatePostgresUniqueIndexStillCoversTheKey() throws SQLException {
        Connection target = postgresTargetWithIndex(true);

        assertThat(EtlUpsertIndexes.coverage(target, "dst", List.of("id"),
                com.qqmu.jync.model.DatabaseType.POSTGRESQL))
                .isEqualTo(EtlUpsertIndexes.KeyCoverage.COVERED);
    }

    private static Connection postgresTargetWithIndex(boolean immediate) throws SQLException {
        Connection target = mock(Connection.class);
        DatabaseMetaData metadata = mock(DatabaseMetaData.class);
        when(target.getMetaData()).thenReturn(metadata);
        when(target.getCatalog()).thenReturn("app");
        when(target.getSchema()).thenReturn("public");
        ResultSet indexRows = indexRows(new IndexRow("uk_id", "id", "dst", true));
        when(metadata.getIndexInfo(eq("app"), eq("public"), eq("dst"), eq(true), eq(true)))
                .thenReturn(indexRows);
        PreparedStatement catalog = mock(PreparedStatement.class);
        when(target.prepareStatement(anyString())).thenReturn(catalog);
        ResultSet rows = mock(ResultSet.class);
        when(catalog.executeQuery()).thenReturn(rows);
        when(rows.next()).thenReturn(true, false);
        when(rows.getString(1)).thenReturn("uk_id");
        when(rows.getBoolean(2)).thenReturn(immediate);
        return target;
    }

    // --- harness ------------------------------------------------------------------------

    private static Connection target(IndexRow... rows) throws SQLException {
        return connectionWith(indexRows(rows));
    }

    private static Connection connectionWith(ResultSet indexRows) throws SQLException {
        Connection connection = mock(Connection.class);
        DatabaseMetaData metadata = mock(DatabaseMetaData.class);
        when(connection.getMetaData()).thenReturn(metadata);
        when(connection.getCatalog()).thenReturn("APP");
        when(metadata.getIndexInfo(any(), any(), anyString(), eq(true), eq(true)))
                .thenReturn(indexRows);
        return connection;
    }

    /** A ResultSet over {@code rows}, as {@link DatabaseMetaData#getIndexInfo} returns one. */
    private static ResultSet indexRows(IndexRow... rows) throws SQLException {
        return indexRows(true, rows);
    }

    /**
     * The same rows as a driver without Connector/J's SUB_PART extension: the column is
     * absent from the result shape, and asking for it throws the vendor error.
     */
    private static ResultSet indexRowsWithoutSubPart(IndexRow... rows) throws SQLException {
        return indexRows(false, rows);
    }

    private static ResultSet indexRows(boolean withSubPart, IndexRow... rows)
            throws SQLException {
        ResultSet indexRows = mock(ResultSet.class);
        // Build the shape before opening the getMetaData() stubbing: stubbing inside a
        // when(...) argument is nested stubbing and Mockito rejects it.
        ResultSetMetaData meta = indexMeta(withSubPart);
        when(indexRows.getMetaData()).thenReturn(meta);
        int[] cursor = {-1};
        when(indexRows.next()).thenAnswer(invocation -> ++cursor[0] < rows.length);
        when(indexRows.getShort("TYPE")).thenReturn(DatabaseMetaData.tableIndexOther);
        when(indexRows.getString(anyString())).thenAnswer(invocation -> {
            String field = invocation.getArgument(0);
            if (!withSubPart && "SUB_PART".equals(field)) {
                throw new SQLException("列名 SUB_PART 无效。");
            }
            IndexRow row = rows[cursor[0]];
            return switch (field) {
                case "INDEX_NAME" -> row.index();
                case "COLUMN_NAME" -> row.column();
                case "TABLE_NAME" -> row.table();
                case "SUB_PART" -> row.subPart() == null ? null : row.subPart().toString();
                default -> null;
            };
        });
        when(indexRows.getBoolean("NON_UNIQUE")).thenAnswer(invocation -> !rows[cursor[0]].unique());
        return indexRows;
    }

    /** The result shape, optionally carrying Connector/J's SUB_PART extension. */
    private static ResultSetMetaData indexMeta(boolean withSubPart) throws SQLException {
        String[] columns = withSubPart
                ? new String[] {"TYPE", "INDEX_NAME", "TABLE_NAME", "NON_UNIQUE",
                        "COLUMN_NAME", "SUB_PART"}
                : new String[] {"TYPE", "INDEX_NAME", "TABLE_NAME", "NON_UNIQUE",
                        "COLUMN_NAME"};
        ResultSetMetaData meta = mock(ResultSetMetaData.class);
        when(meta.getColumnCount()).thenReturn(columns.length);
        when(meta.getColumnLabel(anyInt()))
                .thenAnswer(invocation -> columns[invocation.<Integer>getArgument(0) - 1]);
        when(meta.getColumnName(anyInt()))
                .thenAnswer(invocation -> columns[invocation.<Integer>getArgument(0) - 1]);
        return meta;
    }

    private record IndexRow(String index, String column, String table, boolean unique,
                            Integer subPart) {
        IndexRow(String index, String column, String table, boolean unique) {
            this(index, column, table, unique, null);
        }
    }
}
