package com.qqmu.jync.service.metadata;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyBoolean;
import static org.mockito.ArgumentMatchers.contains;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import java.sql.Connection;
import java.sql.DatabaseMetaData;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.util.List;
import java.util.Set;

import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;

import com.qqmu.jync.dto.meta.IndexMeta;
import com.qqmu.jync.dto.meta.TableMeta;
import com.qqmu.jync.service.converter.PostgresDialect;

/**
 * The PostgreSQL family's discovery contract.
 *
 * <p>pgjdbc maps each JDBC table type to exactly one {@code pg_class.relkind}: "TABLE" is
 * 'r' only, "VIEW" is 'v' only. Asking for those alone hides declarative partitioned
 * tables ('p') and materialized views ('m') from the object picker and from the legacy
 * "all tables" mode, so they silently never sync. {@code getColumns} already accepts
 * both kinds, so widening the listing is the whole fix.
 */
class PostgresMetadataReaderTest {

    private final PostgresMetadataReader reader = new PostgresMetadataReader();

    private Connection connectionReturningNoRows() throws Exception {
        Connection conn = mock(Connection.class);
        DatabaseMetaData md = mock(DatabaseMetaData.class);
        when(conn.getMetaData()).thenReturn(md);
        ResultSet empty = mock(ResultSet.class);
        when(empty.next()).thenReturn(false);
        when(md.getTables(any(), any(), eq("%"), any(String[].class))).thenReturn(empty);
        return conn;
    }

    @Test
    void listsDeclarativePartitionedTablesAlongsidePlainOnes() throws Exception {
        Connection conn = connectionReturningNoRows();

        reader.listTableNames(conn, "public");

        ArgumentCaptor<String[]> types = ArgumentCaptor.forClass(String[].class);
        verify(conn.getMetaData()).getTables(any(), any(), eq("%"), types.capture());
        assertThat(types.getValue())
                .as("pgjdbc maps 'TABLE' to relkind 'r' only; partitioned parents need "
                        + "'PARTITIONED TABLE'")
                .contains("TABLE", "PARTITIONED TABLE");
    }

    @Test
    void listsMaterializedViewsAlongsidePlainViews() throws Exception {
        Connection conn = connectionReturningNoRows();

        reader.listViewNames(conn, "public");

        ArgumentCaptor<String[]> types = ArgumentCaptor.forClass(String[].class);
        verify(conn.getMetaData()).getTables(any(), any(), eq("%"), types.capture());
        assertThat(types.getValue())
                .as("pgjdbc maps 'VIEW' to relkind 'v' only; materialized views need "
                        + "'MATERIALIZED VIEW'")
                .contains("VIEW", "MATERIALIZED VIEW");
    }

    /**
     * The comment is read by a second {@code getTables} call inside {@code readTable}, and that
     * call hardcoded {@code "TABLE"} — the very narrow list this reader widened for discovery.
     * A partitioned parent is therefore listed, read for its columns, and still arrives with a
     * null comment, so the target DDL drops its {@code COMMENT ON TABLE}.
     */
    @Test
    void readsAPartitionedTablesCommentThroughTheSameWidenedTypeList() throws Exception {
        Connection conn = mock(Connection.class);
        DatabaseMetaData md = mock(DatabaseMetaData.class);
        when(conn.getMetaData()).thenReturn(md);

        ResultSet comment = mock(ResultSet.class);
        when(comment.next()).thenReturn(true, false);
        when(comment.getString("TABLE_NAME")).thenReturn("orders");
        when(comment.getString("TABLE_SCHEM")).thenReturn("public");
        when(comment.getString("REMARKS")).thenReturn("orders by month");

        ResultSet none = emptyResultSet();
        // pgjdbc behaviour: relkind 'p' only answers when "PARTITIONED TABLE" is asked for.
        when(md.getTables(any(), any(), anyString(), any(String[].class))).thenAnswer(inv -> {
            String[] types = inv.getArgument(3);
            return java.util.Arrays.asList(types).contains("PARTITIONED TABLE") ? comment : none;
        });
        when(md.getPrimaryKeys(any(), any(), anyString())).thenReturn(none);
        when(md.getIndexInfo(any(), any(), anyString(), anyBoolean(), anyBoolean())).thenReturn(none);
        when(md.getImportedKeys(any(), any(), anyString())).thenReturn(none);
        when(md.getColumns(any(), any(), anyString(), anyString())).thenReturn(none);

        TableMeta table = reader.readTable(conn, "public", "orders", false, false);

        assertThat(table.getRemarks()).isEqualTo("orders by month");
    }

    /**
     * Widening the comment lookup must not cost a fork its table reads: a driver that rejects
     * {@code "PARTITIONED TABLE"} fails the whole {@code readTable} call, taking the columns,
     * the primary key and the sync itself with it — far worse than the comment this lookup
     * was meant to recover. The plain type answers instead, exactly as discovery does.
     */
    @Test
    void aDriverRejectingTheWiderTypeNamesStillReadsAPlainTablesComment() throws Exception {
        Connection conn = mock(Connection.class);
        DatabaseMetaData md = mock(DatabaseMetaData.class);
        when(conn.getMetaData()).thenReturn(md);

        ResultSet comment = mock(ResultSet.class);
        when(comment.next()).thenReturn(true, false);
        when(comment.getString("TABLE_NAME")).thenReturn("orders");
        when(comment.getString("TABLE_SCHEM")).thenReturn("public");
        when(comment.getString("REMARKS")).thenReturn("plain comment");

        ResultSet none = emptyResultSet();
        when(md.getTables(any(), any(), anyString(), any(String[].class))).thenAnswer(inv -> {
            String[] types = inv.getArgument(3);
            if (java.util.Arrays.asList(types).contains("PARTITIONED TABLE")) {
                throw new java.sql.SQLException("unsupported table type");
            }
            return comment;
        });
        when(md.getPrimaryKeys(any(), any(), anyString())).thenReturn(none);
        when(md.getIndexInfo(any(), any(), anyString(), anyBoolean(), anyBoolean())).thenReturn(none);
        when(md.getImportedKeys(any(), any(), anyString())).thenReturn(none);
        when(md.getColumns(any(), any(), anyString(), anyString())).thenReturn(none);

        TableMeta table = reader.readTable(conn, "public", "orders", false, false);

        assertThat(table.getRemarks()).isEqualTo("plain comment");
    }

    private ResultSet emptyResultSet() throws Exception {
        ResultSet rs = mock(ResultSet.class);
        when(rs.next()).thenReturn(false);
        return rs;
    }

    @Test
    void aDriverRejectingTheWiderTypeNamesFallsBackToPlainTables() throws Exception {
        // The reader is shared with pgjdbc-derived forks (OpenGauss, KingBase, Oscar, …).
        // A fork whose getTables() rejects an unknown type name must not lose discovery
        // entirely: the widened call fails, the classic listing still answers.
        Connection conn = mock(Connection.class);
        DatabaseMetaData md = mock(DatabaseMetaData.class);
        when(conn.getMetaData()).thenReturn(md);
        ResultSet plain = mock(ResultSet.class);
        when(plain.next()).thenReturn(true, false);
        when(plain.getString("TABLE_NAME")).thenReturn("orders");
        when(plain.getString("TABLE_CAT")).thenReturn(null);
        when(plain.getString("TABLE_SCHEM")).thenReturn("public");
        when(md.getTables(any(), any(), eq("%"), any(String[].class)))
                .thenThrow(new java.sql.SQLException("unsupported table type"))
                .thenReturn(plain);

        assertThat(reader.listTableNames(conn, "public")).containsExactly("orders");
    }
    @Test
    void readsAPartialUniqueIndexPredicateAndKeepsItInCreateSql() throws Exception {
        Connection conn = indexedConnection("deleted = false");
        List<IndexMeta> indexes = reader.readIndexes(conn, "public", "t", Set.of("ID"));
        assertThat(indexes).hasSize(1);
        IndexMeta index = indexes.get(0);
        assertThat(index.getName()).isEqualTo("uq_drug_partial");
        assertThat(index.isUnique()).isTrue();
        assertThat(index.getPredicate()).isEqualTo("deleted = false");
        assertThat(index.isDefinitionUnavailable()).isFalse();

        String sql = new PostgresDialect().getCreateIndexSql(index, "public", "t");
        assertThat(sql).contains("CREATE UNIQUE INDEX").contains("WHERE deleted = false");
    }

    @Test
    void readsIncludeColumnsAccessMethodAndNullsNotDistinctFromCatalog() throws Exception {
        Connection conn = mock(Connection.class);
        DatabaseMetaData md = mock(DatabaseMetaData.class);
        when(conn.getMetaData()).thenReturn(md);
        when(md.getURL()).thenReturn("jdbc:postgresql://test/db");
        when(conn.getCatalog()).thenReturn("db");
        ResultSet indexRows = mock(ResultSet.class);
        when(indexRows.next()).thenReturn(true, true, false);
        when(indexRows.getShort("TYPE")).thenReturn((short) DatabaseMetaData.tableIndexOther);
        when(indexRows.getString("TABLE_NAME")).thenReturn("t");
        when(indexRows.getString("TABLE_SCHEM")).thenReturn("public");
        when(indexRows.getString("INDEX_NAME")).thenReturn("uq_t");
        when(indexRows.getString("COLUMN_NAME")).thenReturn("key", "inc");
        when(indexRows.getBoolean("NON_UNIQUE")).thenReturn(false);
        when(md.getIndexInfo(any(), any(), eq("t"), eq(false), eq(true))).thenReturn(indexRows);
        PreparedStatement ps = mock(PreparedStatement.class);
        ResultSet catalogRows = mock(ResultSet.class);
        when(catalogRows.next()).thenReturn(true, false);
        when(catalogRows.getString(1)).thenReturn("uq_t");
        when(catalogRows.getString(2)).thenReturn("t");
        when(catalogRows.getString(3)).thenReturn("deleted = false");
        when(catalogRows.getBoolean(4)).thenReturn(false);
        when(catalogRows.getInt(5)).thenReturn(1);
        when(catalogRows.getString(6)).thenReturn("btree");
        when(catalogRows.getBoolean(7)).thenReturn(true);
        when(ps.executeQuery()).thenReturn(catalogRows);
        when(conn.prepareStatement(anyString())).thenReturn(ps);

        IndexMeta index = reader.readIndexes(conn, "public", "t", Set.of()).get(0);

        assertThat(index.getColumns()).containsExactly("key");
        assertThat(index.getIncludeColumns()).containsExactly("inc");
        assertThat(index.isNullsNotDistinct()).isTrue();
    }

    @Test
    void anUnreadableIndexCatalogMarksIndexesUnavailableInsteadOfDroppingThePredicate()
            throws Exception {
        Connection conn = indexedConnection(null);
        when(conn.prepareStatement(anyString()))
                .thenThrow(new SQLException("permission denied for table pg_index"));
        List<IndexMeta> indexes = reader.readIndexes(conn, "public", "t", Set.of("ID"));
        assertThat(indexes).hasSize(1);
        assertThat(indexes.get(0).isDefinitionUnavailable())
                .as("a full unique index must not be created when the partial predicate is unknown")
                .isTrue();
    }

    private static Connection indexedConnection(String predicate) throws Exception {
        return indexedConnection(predicate, "uq_drug_partial");
    }

    private static Connection indexedConnection(String predicate, String indexName)
            throws Exception {
        Connection conn = mock(Connection.class);
        DatabaseMetaData md = mock(DatabaseMetaData.class);
        when(conn.getMetaData()).thenReturn(md);
        when(md.getURL()).thenReturn("jdbc:postgresql://test/db");
        when(conn.getCatalog()).thenReturn("db");
        ResultSet indexRows = mock(ResultSet.class);
        when(indexRows.next()).thenReturn(true, false);
        when(indexRows.getShort("TYPE")).thenReturn((short) DatabaseMetaData.tableIndexOther);
        when(indexRows.getString("TABLE_NAME")).thenReturn("t");
        when(indexRows.getString("TABLE_SCHEM")).thenReturn("public");
        when(indexRows.getString("INDEX_NAME")).thenReturn(indexName);
        when(indexRows.getString("COLUMN_NAME")).thenReturn("apply_id");
        when(indexRows.getBoolean("NON_UNIQUE")).thenReturn(false);
        when(md.getIndexInfo(any(), any(), eq("t"), eq(false), eq(true))).thenReturn(indexRows);

        PreparedStatement ps = mock(PreparedStatement.class);
        ResultSet catalogRows = mock(ResultSet.class);
        when(catalogRows.next()).thenReturn(true, false);
        when(catalogRows.getString(1)).thenReturn(indexName);
        when(catalogRows.getString(2)).thenReturn("t");
        when(catalogRows.getString(3)).thenReturn(predicate);
        when(catalogRows.getBoolean(4)).thenReturn(false);
        when(ps.executeQuery()).thenReturn(catalogRows);
        when(conn.prepareStatement(anyString())).thenReturn(ps);
        return conn;
    }

    @Test
    void aRecreatedPartialIndexIsReadAgainWithoutStaleCatalogData() throws Exception {
        // First pass: table has the partial index.
        Connection first = indexedConnection("deleted = false");
        List<IndexMeta> before = reader.readIndexes(first, "public", "t", Set.of("ID"));
        assertThat(before.get(0).getPredicate()).isEqualTo("deleted = false");

        // A later DDL recreates the index under Jync's prefixed name; a cache that outlived
        // the first read would not find the new name and silently drop the WHERE predicate.
        Connection second = indexedConnection("deleted = false", "t_jync_partial_uq");
        List<IndexMeta> after = reader.readIndexes(second, "public", "t", Set.of("ID"));
        assertThat(after).hasSize(1);
        assertThat(after.get(0).getName()).isEqualTo("t_jync_partial_uq");
        assertThat(after.get(0).getPredicate()).isEqualTo("deleted = false");
        assertThat(after.get(0).isDefinitionUnavailable()).isFalse();
    }

    @Test
    void overloadedRoutineReadsTheDeterministicFirstSignature() throws Exception {
        Connection conn = mock(Connection.class);
        DatabaseMetaData md = mock(DatabaseMetaData.class);
        when(conn.getMetaData()).thenReturn(md);
        ResultSet params = mock(ResultSet.class);
        when(params.next()).thenReturn(false);
        when(md.getProcedureColumns(any(), any(), any(), any())).thenReturn(params);
        PreparedStatement ps = mock(PreparedStatement.class);
        ResultSet rows = mock(ResultSet.class);
        when(rows.next()).thenReturn(true, true, false);
        when(rows.getString("routine_type")).thenReturn("FUNCTION");
        when(rows.getString("result_type")).thenReturn("integer");
        when(rows.getString("full_def")).thenReturn("CREATE FUNCTION f(int) ...");
        when(rows.getString("prosrc")).thenReturn("body");
        when(ps.executeQuery()).thenReturn(rows);
        when(conn.prepareStatement(contains("pg_proc"))).thenReturn(ps);

        var proc = reader.readProcedure(conn, "public", "f");

        assertThat(proc.getDefinition()).isEqualTo("CREATE FUNCTION f(int) ...");
        ArgumentCaptor<String> sql = ArgumentCaptor.forClass(String.class);
        verify(conn).prepareStatement(sql.capture());
        assertThat(sql.getValue()).contains("ORDER BY p.oid LIMIT 2");
    }

    @Test
    void kingbaseExtensionViewsAreExcludedFromTheObjectListing() throws Exception {
        Connection conn = mock(Connection.class);
        DatabaseMetaData md = mock(DatabaseMetaData.class);
        when(conn.getMetaData()).thenReturn(md);
        when(md.getDatabaseProductName()).thenReturn("KingbaseES");
        ResultSet views = mock(ResultSet.class);
        when(views.next()).thenReturn(true, true, false);
        when(views.getString("TABLE_NAME")).thenReturn("sys_stat_statements", "orders_v");
        when(views.getString("TABLE_SCHEM")).thenReturn("public", "public");
        when(views.getString("TABLE_CAT")).thenReturn((String) null);
        when(md.getTables(any(), any(), eq("%"), any(String[].class))).thenReturn(views);

        PreparedStatement relations = mock(PreparedStatement.class);
        ResultSet relationRows = mock(ResultSet.class);
        when(relationRows.next()).thenReturn(true, false);
        when(relationRows.getString(1)).thenReturn("sys_stat_statements");
        when(relationRows.getString(2)).thenReturn("v");
        when(relations.executeQuery()).thenReturn(relationRows);
        when(conn.prepareStatement(contains("pg_class"))).thenReturn(relations);

        PreparedStatement routines = mock(PreparedStatement.class);
        ResultSet routineRows = mock(ResultSet.class);
        when(routineRows.next()).thenReturn(false);
        when(routines.executeQuery()).thenReturn(routineRows);
        when(conn.prepareStatement(contains("pg_proc"))).thenReturn(routines);

        assertThat(reader.listViewNames(conn, "public")).containsExactly("orders_v");
    }

}
