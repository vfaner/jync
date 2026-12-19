package com.qqmu.jync.service.metadata;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyBoolean;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import java.sql.Connection;
import java.sql.DatabaseMetaData;
import java.sql.ResultSet;
import java.util.List;

import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;

import com.qqmu.jync.dto.meta.DatabaseMeta;
import com.qqmu.jync.dto.meta.TableMeta;

/**
 * The name arguments of getTables/getColumns are JDBC <em>patterns</em>: an underscore
 * matches any single character. A driver therefore answers a request for {@code user_info}
 * with {@code user-info}'s rows too, and merging those would silently give the table a
 * column it does not have.
 */
class GenericMetadataReaderTest {

    private final GenericMetadataReader reader = new GenericMetadataReader();

    /**
     * A dialect whose listing covers the whole schema (owner or schema-wide grant). The
     * plain generic reader is deliberately conservative — see
     * {@link #aMissingTableIsNotCalledDroppedWhenTheAccountCannotSeeTheWholeSchema()} — so
     * the drop-detection tests must pin the permissive side of the contract explicitly.
     */
    private static final class CompleteListingReader extends GenericMetadataReader {
        @Override
        public boolean schemaListingIsComplete(Connection conn, String schema) {
            return true;
        }
    }

    private final CompleteListingReader completeReader = new CompleteListingReader();

    @Test
    void longMetadataColumnsAreReadBeforeTheOthers() throws Exception {
        // Oracle 23.x/26ai + ojdbc 23.26 closes the LONG COLUMN_DEF stream with ORA-17027
        // when another column of the prefetched row was read first. Reading the LONG pair
        // first is the fix; this mock fails the old order exactly like the driver did.
        Connection conn = mock(Connection.class);
        DatabaseMetaData md = mock(DatabaseMetaData.class);
        when(conn.getMetaData()).thenReturn(md);
        when(conn.getCatalog()).thenReturn(null);
        ResultSet none = emptyResultSet();
        when(md.getTables(any(), any(), anyString(), any(String[].class))).thenReturn(none);
        when(md.getPrimaryKeys(any(), any(), anyString())).thenReturn(none);
        when(md.getIndexInfo(any(), any(), anyString(), anyBoolean(), anyBoolean())).thenReturn(none);
        when(md.getImportedKeys(any(), any(), anyString())).thenReturn(none);

        java.util.concurrent.atomic.AtomicBoolean otherColumnRead =
                new java.util.concurrent.atomic.AtomicBoolean();
        ResultSet columns = mock(ResultSet.class);
        when(columns.next()).thenReturn(true, false);
        when(columns.getString("COLUMN_DEF")).thenAnswer(invocation -> {
            if (otherColumnRead.get()) {
                throw new java.sql.SQLException("ORA-17027: stream has been closed");
            }
            return "'x'";
        });
        when(columns.getString("REMARKS")).thenReturn("note");
        when(columns.getString("TABLE_NAME")).thenAnswer(invocation -> {
            otherColumnRead.set(true);
            return "t";
        });
        when(columns.getString("TABLE_SCHEM")).thenReturn("S");
        when(columns.getString("COLUMN_NAME")).thenReturn("id");
        when(columns.getString("TYPE_NAME")).thenReturn("NUMBER");
        when(columns.getInt("DATA_TYPE")).thenReturn(java.sql.Types.NUMERIC);
        when(columns.getInt("COLUMN_SIZE")).thenReturn(10);
        when(columns.getInt("CHAR_OCTET_LENGTH")).thenReturn(10);
        when(columns.getInt("DECIMAL_DIGITS")).thenReturn(0);
        when(columns.getInt("NULLABLE")).thenReturn(DatabaseMetaData.columnNullable);
        when(columns.getInt("ORDINAL_POSITION")).thenReturn(1);
        when(md.getColumns(any(), any(), anyString(), anyString())).thenReturn(columns);

        TableMeta table = reader.readTable(conn, "S", "t");

        assertThat(table.getColumns()).singleElement().satisfies(column -> {
            assertThat(column.getDefaultValue()).isEqualTo("'x'");
            assertThat(column.getRemarks()).isEqualTo("note");
        });
    }

    @Test
    void columnsFromWildcardNameCollisionsAreFilteredOut() throws Exception {
        Connection conn = mock(Connection.class);
        DatabaseMetaData md = mock(DatabaseMetaData.class);
        when(conn.getMetaData()).thenReturn(md);
        when(conn.getCatalog()).thenReturn(null);

        ResultSet none = emptyResultSet();
        when(md.getTables(any(), any(), anyString(), any(String[].class))).thenReturn(none);
        when(md.getPrimaryKeys(any(), any(), anyString())).thenReturn(none);
        when(md.getIndexInfo(any(), any(), anyString(), anyBoolean(), anyBoolean())).thenReturn(none);
        when(md.getImportedKeys(any(), any(), anyString())).thenReturn(none);

        // One row for the requested table, one for a name that only matches it as a pattern.
        ResultSet columns = mock(ResultSet.class);
        when(columns.next()).thenReturn(true, true, false);
        when(columns.getString("TABLE_NAME")).thenReturn("user_info", "user-info");
        when(columns.getString("TABLE_SCHEM")).thenReturn((String) null, (String) null);
        when(columns.getString("COLUMN_NAME")).thenReturn("id", "evil");
        when(columns.getString("TYPE_NAME")).thenReturn("BIGINT", "VARCHAR");
        when(columns.getInt("DATA_TYPE")).thenReturn(java.sql.Types.BIGINT, java.sql.Types.VARCHAR);
        when(columns.getInt("ORDINAL_POSITION")).thenReturn(1, 1);
        when(md.getColumns(any(), any(), anyString(), anyString())).thenReturn(columns);

        TableMeta table = reader.readTable(conn, null, "user_info");

        assertThat(table.getColumns()).extracting(c -> c.getName()).containsExactly("id");
    }

    @Test
    void aReportedSchemaThatDiffersFromTheRequestedOneIsFilteredOut() throws Exception {
        Connection conn = mock(Connection.class);
        DatabaseMetaData md = mock(DatabaseMetaData.class);
        when(conn.getMetaData()).thenReturn(md);
        when(conn.getCatalog()).thenReturn(null);

        ResultSet none = emptyResultSet();
        when(md.getTables(any(), any(), anyString(), any(String[].class))).thenReturn(none);
        when(md.getPrimaryKeys(any(), any(), anyString())).thenReturn(none);
        when(md.getIndexInfo(any(), any(), anyString(), anyBoolean(), anyBoolean())).thenReturn(none);
        when(md.getImportedKeys(any(), any(), anyString())).thenReturn(none);

        ResultSet columns = mock(ResultSet.class);
        when(columns.next()).thenReturn(true, true, false);
        // Same name in two schemas; only the requested one may survive. A driver that
        // reports no schema at all (MySQL) must not be filtered — that is the other test.
        when(columns.getString("TABLE_NAME")).thenReturn("orders", "orders");
        when(columns.getString("TABLE_SCHEM")).thenReturn("sales", "audit");
        when(columns.getString("COLUMN_NAME")).thenReturn("id", "id");
        when(columns.getString("TYPE_NAME")).thenReturn("BIGINT", "BIGINT");
        when(columns.getInt("DATA_TYPE")).thenReturn(java.sql.Types.BIGINT, java.sql.Types.BIGINT);
        when(columns.getInt("ORDINAL_POSITION")).thenReturn(1, 1);
        when(md.getColumns(any(), any(), anyString(), anyString())).thenReturn(columns);

        TableMeta table = reader.readTable(conn, "sales", "orders");

        assertThat(table.getColumns()).hasSize(1);
    }

    @Test
    void primaryKeyIndexAndFkRowsFromWildcardNameCollisionsAreFilteredOut() throws Exception {
        Connection conn = mock(Connection.class);
        DatabaseMetaData md = mock(DatabaseMetaData.class);
        when(conn.getMetaData()).thenReturn(md);
        when(conn.getCatalog()).thenReturn(null);

        ResultSet none = emptyResultSet();
        ResultSet columnsNone = emptyResultSet();
        when(md.getTables(any(), any(), anyString(), any(String[].class))).thenReturn(none);
        when(md.getColumns(any(), any(), anyString(), anyString())).thenReturn(columnsNone);

        // getPrimaryKeys: the intruder row (name only matching as a LIKE pattern) would
        // overwrite the real key column, since both sit at KEY_SEQ 1.
        ResultSet pks = mock(ResultSet.class);
        when(pks.next()).thenReturn(true, true, false);
        when(pks.getString("TABLE_NAME")).thenReturn("user_info", "userXinfo");
        when(pks.getString("TABLE_SCHEM")).thenReturn((String) null, (String) null);
        when(pks.getShort("KEY_SEQ")).thenReturn((short) 1, (short) 1);
        when(pks.getString("COLUMN_NAME")).thenReturn("id", "evil");
        when(md.getPrimaryKeys(any(), any(), anyString())).thenReturn(pks);

        // getIndexInfo: one real index and one belonging to the pattern-matched table.
        ResultSet indexes = mock(ResultSet.class);
        when(indexes.next()).thenReturn(true, true, false);
        when(indexes.getShort("TYPE")).thenReturn(
                (short) DatabaseMetaData.tableIndexOther,
                (short) DatabaseMetaData.tableIndexOther);
        when(indexes.getString("TABLE_NAME")).thenReturn("user_info", "userXinfo");
        when(indexes.getString("TABLE_SCHEM")).thenReturn((String) null, (String) null);
        when(indexes.getString("INDEX_NAME")).thenReturn("idx_a", "idx_evil");
        when(indexes.getString("COLUMN_NAME")).thenReturn("id", "evil");
        when(md.getIndexInfo(any(), any(), anyString(), anyBoolean(), anyBoolean()))
                .thenReturn(indexes);

        // getImportedKeys: match is on the FKTABLE_* columns.
        ResultSet fks = mock(ResultSet.class);
        when(fks.next()).thenReturn(true, true, false);
        when(fks.getString("FKTABLE_NAME")).thenReturn("user_info", "userXinfo");
        when(fks.getString("FKTABLE_SCHEM")).thenReturn((String) null, (String) null);
        when(fks.getString("FK_NAME")).thenReturn("fk_a", "fk_evil");
        when(fks.getString("FKCOLUMN_NAME")).thenReturn("id", "evil");
        when(md.getImportedKeys(any(), any(), anyString())).thenReturn(fks);

        TableMeta table = reader.readTable(conn, null, "user_info");

        assertThat(table.getPrimaryKeys()).containsExactly("id");
        assertThat(table.getIndexes()).extracting(i -> i.getName()).containsExactly("idx_a");
        assertThat(table.getForeignKeys()).extracting(f -> f.getName()).containsExactly("fk_a");
    }

    @Test
    void theCountFallbackRunsAtMostOncePerTtlWindow() throws Exception {
        // 统计信息不可用时 estimateRowCount 兜底走 SELECT COUNT(*) —— 全表扫描。
        // 轮询周期以秒计，兜底结果必须在 TTL 窗口内复用，否则大表每 2 秒被全扫一次。
        Connection conn = mock(Connection.class);
        DatabaseMetaData md = mock(DatabaseMetaData.class);
        when(conn.getMetaData()).thenReturn(md);
        when(md.getURL()).thenReturn("jdbc:mock:db");
        when(md.getIdentifierQuoteString()).thenReturn("\"");
        java.sql.Statement st = mock(java.sql.Statement.class);
        when(conn.createStatement()).thenReturn(st);
        ResultSet rs = mock(ResultSet.class);
        when(st.executeQuery(anyString())).thenReturn(rs);
        when(rs.next()).thenReturn(true);
        when(rs.getLong(1)).thenReturn(42L);

        assertThat(reader.estimateRowCount(conn, "S", "T")).isEqualTo(42L);
        assertThat(reader.estimateRowCount(conn, "S", "T")).isEqualTo(42L);

        org.mockito.Mockito.verify(st, org.mockito.Mockito.times(1)).executeQuery(anyString());
    }

    @Test
    void businessTablesWhoseNamesStartWithSysOrPgAreNotSystemObjects() {
        // RuoYi 等框架的业务表普遍叫 sys_user / sys_role / sys_menu；PG_ 前缀同理。
        // 旧逻辑按表名前缀过滤，既漏同步，又在 allowDrop 下把目标端这些表 DROP 掉。
        assertThat(reader.isSystemObject(null, "ruoyi", "sys_user")).isFalse();
        assertThat(reader.isSystemObject(null, "ruoyi", "sys_role")).isFalse();
        assertThat(reader.isSystemObject(null, "ruoyi", "sys_menu")).isFalse();
        assertThat(reader.isSystemObject(null, "public", "pg_jobs")).isFalse();
        assertThat(reader.isSystemObject(null, "app", "system_config")).isFalse();
    }

    @Test
    void engineOwnedSchemasAndCatalogsAreSystemObjects() {
        // Oracle SYS/SYSTEM owner, SQL Server sys schema, PG pg_catalog, 标准 information_schema.
        assertThat(reader.isSystemObject(null, "SYS", "USER$")).isTrue();
        assertThat(reader.isSystemObject(null, "sys", "databases")).isTrue();
        assertThat(reader.isSystemObject(null, "pg_catalog", "pg_class")).isTrue();
        assertThat(reader.isSystemObject(null, "information_schema", "tables")).isTrue();
        assertThat(reader.isSystemObject(null, "pg_temp_3", "x")).isTrue();
        assertThat(reader.isSystemObject(null, "pg_toast", "x")).isTrue();
        assertThat(reader.isSystemObject(null, "SYSIBM", "SYSTABLES")).isTrue();
        // MySQL-family: the engine owns the catalog, schema is reported null.
        assertThat(reader.isSystemObject("mysql", null, "user")).isTrue();
        assertThat(reader.isSystemObject("information_schema", null, "tables")).isTrue();
        assertThat(reader.isSystemObject(null, "APEX_030200", "wwv_flow_users")).isTrue();
    }

    @Test
    void engineOwnedSchemasStayFilteredUnderATurkishDefaultLocale() {
        // tr-TR 的默认大写把 'i' 映射为 'İ'，information_schema 就匹配不上常量表，
        // 引擎自带的系统表会被当成业务表列进同步清单。
        java.util.Locale previous = java.util.Locale.getDefault();
        java.util.Locale.setDefault(java.util.Locale.forLanguageTag("tr-TR"));
        try {
            assertThat(reader.isSystemObject(null, "information_schema", "tables")).isTrue();
            assertThat(reader.isSystemObject("information_schema", null, "columns")).isTrue();
            assertThat(reader.isSystemObject("main", "app", "sqlite_sequence")).isTrue();
        } finally {
            java.util.Locale.setDefault(previous);
        }
    }

    @Test
    void recycleBinAndEngineGeneratedNamesAreSystemObjectsWhereverTheyLive() {
        // Oracle 内部对象只在 Oracle 系阅读器里按名字识别；SQLite 内部表通用过滤。
        OracleMetadataReader oracle = new OracleMetadataReader();
        assertThat(oracle.isSystemObject(null, "APP", "BIN$abc==$0")).isTrue();
        assertThat(oracle.isSystemObject(null, "APP", "MLOG$_T1")).isTrue();
        assertThat(oracle.isSystemObject(null, "APP", "RUPD$_T1")).isTrue();
        assertThat(oracle.isSystemObject(null, "APP", "MVIEW$_123")).isTrue();
        assertThat(reader.isSystemObject(null, "APP", "BIN$abc==$0")).isFalse();
        assertThat(reader.isSystemObject(null, "main", "sqlite_sequence")).isTrue();
    }

    @Test
    void listTableNamesKeepsRuoYiTablesAndDropsEngineSchemas() throws Exception {
        Connection conn = mock(Connection.class);
        DatabaseMetaData md = mock(DatabaseMetaData.class);
        when(conn.getMetaData()).thenReturn(md);
        when(conn.getCatalog()).thenReturn("ruoyi");

        ResultSet rs = mock(ResultSet.class);
        when(rs.next()).thenReturn(true, true, true, false);
        when(rs.getString("TABLE_NAME")).thenReturn("sys_user", "sys_role", "biz_order");
        when(rs.getString("TABLE_CAT")).thenReturn(null, null, null);
        when(rs.getString("TABLE_SCHEM")).thenReturn("ruoyi", "ruoyi", "ruoyi");
        when(md.getTables(any(), any(), anyString(), any(String[].class))).thenReturn(rs);

        assertThat(reader.listTableNames(conn, "ruoyi"))
                .containsExactly("biz_order", "sys_role", "sys_user");
    }

    @Test
    void theGenericListingAsksForPlainTablesOnly() throws Exception {
        // 只有 PostgreSQL 家族需要放宽类型名(分区表/物化视图);其它驱动维持原契约,
        // 避免把不认识的类型名递给第三方 getTables()。
        Connection conn = mock(Connection.class);
        DatabaseMetaData md = mock(DatabaseMetaData.class);
        when(conn.getMetaData()).thenReturn(md);
        ResultSet empty = mock(ResultSet.class);
        when(empty.next()).thenReturn(false);
        when(md.getTables(any(), any(), anyString(), any(String[].class))).thenReturn(empty);

        reader.listTableNames(conn, "app");

        ArgumentCaptor<String[]> types = ArgumentCaptor.forClass(String[].class);
        verify(md).getTables(any(), any(), anyString(), types.capture());
        assertThat(types.getValue()).containsExactly("TABLE");
    }

    @Test
    void anEmptySelectionReadsNoObjectsInsteadOfListingEverything() throws Exception {
        // null 一直是"全部";空列表必须是"一个都不要",否则"全不选"在引擎里又被翻回"全同步"。
        Connection conn = mock(Connection.class);
        DatabaseMetaData md = mock(DatabaseMetaData.class);
        when(conn.getMetaData()).thenReturn(md);

        DatabaseMeta meta = reader.readAll(conn, null,
                List.of(), List.of(), List.of(), true, true);

        assertThat(meta.getTables()).isEmpty();
        assertThat(meta.getViews()).isEmpty();
        assertThat(meta.getProcedures()).isEmpty();
        // 显式空选择连列举查询都不该发:那正是"全部"才需要的代价。
        verify(md, never()).getTables(any(), any(), any(), any());
        verify(md, never()).getProcedures(any(), any(), any());
    }

    // ── 显式清单模式下确认"表真的被删了"：逐表读取对已删除的表只返回零列，必须靠一次
    //    非空的表名清单核对；清单为空或读取失败都属于歧义，绝不作删除判定。 ──

    private Connection connectionWithListing(ResultSet listing) throws Exception {
        Connection conn = mock(Connection.class);
        DatabaseMetaData md = mock(DatabaseMetaData.class);
        when(conn.getMetaData()).thenReturn(md);
        when(conn.getCatalog()).thenReturn(null);
        if (listing == null) {
            when(md.getTables(any(), any(), eq("%"), any(String[].class)))
                    .thenThrow(new java.sql.SQLException("dictionary unavailable"));
        } else {
            when(md.getTables(any(), any(), eq("%"), any(String[].class))).thenReturn(listing);
        }
        ResultSet none = emptyResultSet();
        when(md.getTables(any(), any(), eq("orders"), any(String[].class))).thenReturn(none);
        when(md.getPrimaryKeys(any(), any(), anyString())).thenReturn(none);
        when(md.getIndexInfo(any(), any(), anyString(), anyBoolean(), anyBoolean())).thenReturn(none);
        when(md.getImportedKeys(any(), any(), anyString())).thenReturn(none);
        when(md.getColumns(any(), any(), anyString(), anyString())).thenReturn(none);
        return conn;
    }

    @Test
    void aSelectedTableMissingFromANonEmptyListingIsRecordedAsAbsent() throws Exception {
        ResultSet listing = mock(ResultSet.class);
        when(listing.next()).thenReturn(true, false);
        when(listing.getString("TABLE_NAME")).thenReturn("other");

        DatabaseMeta meta = completeReader.readAll(connectionWithListing(listing), null,
                List.of("orders"), null, null, false, false);

        assertThat(meta.getAbsentTables()).containsExactly("ORDERS");
    }

    @Test
    void aMissingTableIsNotCalledDroppedWhenTheAccountCannotSeeTheWholeSchema() throws Exception {
        // 单表授权被收回：读回零列、又从清单里消失，与真正删表同形。账户看不到整库时
        // 清单不构成删除证据(目标表保留)，连这次清单查询都不必发。
        ResultSet listing = mock(ResultSet.class);
        when(listing.next()).thenReturn(true, false);
        when(listing.getString("TABLE_NAME")).thenReturn("other");
        Connection conn = connectionWithListing(listing);

        DatabaseMeta meta = reader.readAll(conn, null,
                List.of("orders"), null, null, false, false);

        assertThat(meta.getAbsentTables()).isEmpty();
        verify(conn.getMetaData(), never()).getTables(any(), any(), eq("%"), any(String[].class));
    }

    @Test
    void aSelectedTableFoundAgainInTheListingIsNotRecordedAsAbsent() throws Exception {
        ResultSet listing = mock(ResultSet.class);
        when(listing.next()).thenReturn(true, false);
        when(listing.getString("TABLE_NAME")).thenReturn("ORDERS");

        DatabaseMeta meta = completeReader.readAll(connectionWithListing(listing), null,
                List.of("orders"), null, null, false, false);

        assertThat(meta.getAbsentTables()).isEmpty();
    }

    @Test
    void anEmptyListingIsAmbiguousAndRecordsNothing() throws Exception {
        // 整库表都没了，与 schema 改名/权限被收回同形，无法区分：这一轮不做任何删除判定。
        DatabaseMeta meta = completeReader.readAll(connectionWithListing(emptyResultSet()), null,
                List.of("orders"), null, null, false, false);

        assertThat(meta.getAbsentTables()).isEmpty();
    }

    @Test
    void aFailedListingLeavesDropDetectionConservative() throws Exception {
        DatabaseMeta meta = completeReader.readAll(connectionWithListing(null), null,
                List.of("orders"), null, null, false, false);

        assertThat(meta.getAbsentTables()).isEmpty();
    }

    @Test
    void aHealthySelectionNeedsNoExtraListingQuery() throws Exception {
        // 核对只在「某张表读回来是零列」时才有意义——零列才分不清"被删"和"读不到"。
        // 每张表都读到了列还去列一遍整库表名，就是每个轮询周期(默认 2 秒)白付一次
        // schema 级元数据查询:大库上这是最贵的一类查询之一。
        Connection conn = mock(Connection.class);
        DatabaseMetaData md = mock(DatabaseMetaData.class);
        when(conn.getMetaData()).thenReturn(md);
        when(conn.getCatalog()).thenReturn(null);

        ResultSet none = emptyResultSet();
        ResultSet listing = emptyResultSet();
        when(md.getTables(any(), any(), eq("%"), any(String[].class))).thenReturn(listing);
        when(md.getTables(any(), any(), eq("orders"), any(String[].class))).thenReturn(none);
        when(md.getPrimaryKeys(any(), any(), anyString())).thenReturn(none);
        when(md.getIndexInfo(any(), any(), anyString(), anyBoolean(), anyBoolean())).thenReturn(none);
        when(md.getImportedKeys(any(), any(), anyString())).thenReturn(none);

        ResultSet columns = mock(ResultSet.class);
        when(columns.next()).thenReturn(true, false);
        when(columns.getString("TABLE_NAME")).thenReturn("orders");
        when(columns.getString("COLUMN_NAME")).thenReturn("id");
        when(columns.getString("TYPE_NAME")).thenReturn("BIGINT");
        when(columns.getInt("DATA_TYPE")).thenReturn(java.sql.Types.BIGINT);
        when(columns.getInt("ORDINAL_POSITION")).thenReturn(1);
        when(md.getColumns(any(), any(), anyString(), anyString())).thenReturn(columns);

        DatabaseMeta meta = reader.readAll(conn, null,
                List.of("orders"), null, null, false, false);

        assertThat(meta.getAbsentTables()).isEmpty();
        // "%" 是整库表名清单;逐表读取用的是精确表名,不能把两者混为一谈。
        verify(md, never()).getTables(any(), any(), eq("%"), any(String[].class));
    }

    private ResultSet emptyResultSet() throws Exception {
        ResultSet rs = mock(ResultSet.class);
        when(rs.next()).thenReturn(false);
        return rs;
    }
}
