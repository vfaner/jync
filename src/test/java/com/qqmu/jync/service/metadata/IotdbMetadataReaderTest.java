package com.qqmu.jync.service.metadata;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import java.sql.Connection;
import java.sql.DatabaseMetaData;
import java.sql.ResultSet;
import java.sql.Statement;
import java.sql.Types;
import java.util.List;

import org.junit.jupiter.api.Test;
import org.mockito.stubbing.OngoingStubbing;

import com.qqmu.jync.dto.meta.ColumnMeta;
import com.qqmu.jync.dto.meta.TableMeta;
import com.qqmu.jync.model.DatabaseType;
import com.qqmu.jync.service.converter.MySqlDialect;

class IotdbMetadataReaderTest {

    private static final IotdbMetadataReader READER = new IotdbMetadataReader();

    @Test
    void claimsOnlyIotdb() {
        assertThat(READER.supports(DatabaseType.IOTDB)).isTrue();
        assertThat(READER.supports(DatabaseType.TDENGINE)).isFalse();
    }

    @Test
    void listsTablesFromTheConfiguredDatabase() throws Exception {
        ResultSet tables = mock(ResultSet.class);
        when(tables.next()).thenReturn(true, true, false);
        when(tables.getString(1)).thenReturn("meters", "events");
        Statement statement = mock(Statement.class);
        when(statement.executeQuery(anyString())).thenReturn(tables);
        Connection conn = mock(Connection.class);
        when(conn.createStatement()).thenReturn(statement);

        assertThat(READER.listTableNames(conn, "iot")).containsExactly("events", "meters");
        verify(statement).executeQuery("SHOW TABLES FROM \"iot\"");
    }

    @Test
    void readsTheTimeColumnAndTagsAsTheCompositeKey() throws Exception {
        TableMeta table = read("events",
                row("time", "TIMESTAMP", "TIME"),
                row("region", "STRING", "TAG"),
                row("device_id", "STRING", "TAG"),
                row("temperature", "FLOAT", "FIELD"),
                row("note", "TEXT", "FIELD"));

        assertThat(table.getPrimaryKeys()).containsExactly("time", "region", "device_id");
        assertThat(table.getColumns()).filteredOn(ColumnMeta::isPrimaryKey)
                .extracting(ColumnMeta::getName)
                .containsExactly("time", "region", "device_id");
        assertThat(column(table, "time").isNullable()).isFalse();
        assertThat(column(table, "temperature").getJdbcType()).isEqualTo(Types.REAL);
        assertThat(column(table, "note").getJdbcType()).isEqualTo(Types.VARCHAR);
        assertThat(column(table, "device_id").getJdbcType()).isEqualTo(Types.VARCHAR);
        // The two TAGs share the 240-character key budget.
        assertThat(column(table, "region").getSize()).isEqualTo(120);
        assertThat(column(table, "device_id").getSize()).isEqualTo(120);
        assertThat(column(table, "note").getSize()).isNull();
    }

    @Test
    void readsACustomTimeColumnFirstEvenWhenItIsNotTheFirstPhysicalColumn() throws Exception {
        TableMeta table = read("events",
                row("site", "STRING", "TAG"),
                row("ts", "TIMESTAMP", "TIME"),
                row("value", "DOUBLE", "FIELD"));

        assertThat(table.getPrimaryKeys()).containsExactly("ts", "site");
        assertThat(column(table, "site").getSize()).isEqualTo(240);
    }

    @Test
    void mapsEveryTableModelType() throws Exception {
        TableMeta table = read("types",
                row("time", "TIMESTAMP", "TIME"),
                row("b", "BOOLEAN", "FIELD"),
                row("i32", "INT32", "FIELD"),
                row("i64", "INT64", "FIELD"),
                row("f", "FLOAT", "FIELD"),
                row("d", "DOUBLE", "FIELD"),
                row("s", "STRING", "TAG"),
                row("t", "TEXT", "FIELD"),
                row("day", "DATE", "FIELD"),
                row("bin", "BLOB", "FIELD"));

        assertThat(column(table, "b").getJdbcType()).isEqualTo(Types.BOOLEAN);
        assertThat(column(table, "i32").getJdbcType()).isEqualTo(Types.INTEGER);
        assertThat(column(table, "i64").getJdbcType()).isEqualTo(Types.BIGINT);
        assertThat(column(table, "f").getJdbcType()).isEqualTo(Types.REAL);
        assertThat(column(table, "d").getJdbcType()).isEqualTo(Types.DOUBLE);
        assertThat(column(table, "s").getJdbcType()).isEqualTo(Types.VARCHAR);
        assertThat(column(table, "t").getJdbcType()).isEqualTo(Types.VARCHAR);
        assertThat(column(table, "day").getJdbcType()).isEqualTo(Types.DATE);
        assertThat(column(table, "bin").getJdbcType()).isEqualTo(Types.BLOB);
        assertThat(table.getColumns()).extracting(ColumnMeta::getName)
                .containsExactly("time", "b", "i32", "i64", "f", "d", "s", "t", "day", "bin");
    }

    @Test
    void keyTagGetsABoundedMySqlPrimaryKeyColumn() throws Exception {
        TableMeta table = read("events",
                row("time", "TIMESTAMP", "TIME"),
                row("sn", "STRING", "TAG"),
                row("val", "DOUBLE", "FIELD"));

        String ddl = new MySqlDialect().getCreateTableSql(table, "tgt", "events",
                DatabaseType.IOTDB);

        assertThat(ddl)
                .contains("`sn` VARCHAR(240)")
                .contains("PRIMARY KEY (`time`, `sn`)")
                .doesNotContain("`sn` LONGTEXT");
    }

    @Test
    void allKeyTagsShareTheBoundedKeyBudget() throws Exception {
        TableMeta table = read("wide_events",
                row("time", "TIMESTAMP", "TIME"),
                row("a", "STRING", "TAG"),
                row("b", "STRING", "TAG"),
                row("c", "STRING", "TAG"),
                row("d", "STRING", "TAG"),
                row("value", "DOUBLE", "FIELD"));

        assertThat(table.column("a").orElseThrow().getSize()).isEqualTo(60);
        assertThat(table.column("b").orElseThrow().getSize()).isEqualTo(60);
        assertThat(table.column("c").orElseThrow().getSize()).isEqualTo(60);
        assertThat(table.column("d").orElseThrow().getSize()).isEqualTo(60);
        assertThat(new MySqlDialect().getCreateTableSql(table, "tgt", "wide_events",
                DatabaseType.IOTDB))
                .contains("PRIMARY KEY (`time`, `a`, `b`, `c`, `d`)")
                .doesNotContain("`a` LONGTEXT")
                .doesNotContain("`b` LONGTEXT")
                .doesNotContain("`c` LONGTEXT")
                .doesNotContain("`d` LONGTEXT");
    }

    @Test
    void readAllRejectsMicrosecondPrecisionBeforeReadingTables() throws Exception {
        ResultSet vars = mock(ResultSet.class);
        when(vars.next()).thenReturn(true, false);
        when(vars.getString(1)).thenReturn("TimestampPrecision");
        when(vars.getString(2)).thenReturn("us");
        Statement statement = mock(Statement.class);
        when(statement.executeQuery("SHOW VARIABLES")).thenReturn(vars);
        Connection conn = mock(Connection.class);
        when(conn.createStatement()).thenReturn(statement);

        assertThatThrownBy(() -> READER.readAll(conn, "iot", List.of(), List.of(), List.of(),
                false, false))
                .isInstanceOf(java.sql.SQLException.class)
                .hasMessageContaining("timestamp_precision=us")
                .hasMessageContaining("millisecond");
    }

    @Test
    void readAllAcceptsMillisecondPrecision() throws Exception {
        ResultSet vars = mock(ResultSet.class);
        when(vars.next()).thenReturn(true, false);
        when(vars.getString(1)).thenReturn("TimestampPrecision");
        when(vars.getString(2)).thenReturn("ms");
        Statement statement = mock(Statement.class);
        when(statement.executeQuery("SHOW VARIABLES")).thenReturn(vars);
        Connection conn = mock(Connection.class);
        when(conn.createStatement()).thenReturn(statement);

        assertThat(READER.readAll(conn, "iot", List.of(), List.of(), List.of(), false, false))
                .isNotNull();
    }

    @Test
    void resolvesTheDefaultDatabaseFromShowCurrentDatabase() throws Exception {
        ResultSet rs = mock(ResultSet.class);
        when(rs.next()).thenReturn(true);
        when(rs.getString(1)).thenReturn("iot");
        Statement statement = mock(Statement.class);
        when(statement.executeQuery("SHOW CURRENT_DATABASE")).thenReturn(rs);
        Connection conn = mock(Connection.class);
        when(conn.createStatement()).thenReturn(statement);

        assertThat(READER.resolveDefaultSchema(conn)).isEqualTo("iot");
    }

    @Test
    void theRowCountProbeQualifiesTheDatabaseAndTable() throws Exception {
        Connection conn = mock(Connection.class);
        DatabaseMetaData md = mock(DatabaseMetaData.class);
        when(conn.getMetaData()).thenReturn(md);
        when(md.getURL()).thenReturn("jdbc:iotdb://count-cache/it?sql_dialect=table");
        Statement statement = mock(Statement.class);
        when(conn.createStatement()).thenReturn(statement);
        ResultSet rs = mock(ResultSet.class);
        when(statement.executeQuery(anyString())).thenReturn(rs);
        when(rs.next()).thenReturn(true);
        when(rs.getLong(1)).thenReturn(42L);

        assertThat(READER.estimateRowCount(conn, "iot", "events")).isEqualTo(42L);

        verify(statement).executeQuery("SELECT COUNT(*) FROM \"iot\".\"events\"");
    }

    // --- helpers --------------------------------------------------------------------

    private record Row(String name, String type, String category) {
    }

    private static Row row(String name, String type, String category) {
        return new Row(name, type, category);
    }

    private static ColumnMeta column(TableMeta table, String name) {
        return table.column(name).orElseThrow();
    }

    private static TableMeta read(String table, Row... rows) throws Exception {
        ResultSet describe = mock(ResultSet.class);
        OngoingStubbing<Boolean> next = when(describe.next());
        for (int i = 0; i < rows.length; i++) {
            next = next.thenReturn(true);
        }
        next.thenReturn(false);

        OngoingStubbing<String> names = when(describe.getString(1));
        for (Row row : rows) {
            names = names.thenReturn(row.name());
        }
        OngoingStubbing<String> types = when(describe.getString(2));
        for (Row row : rows) {
            types = types.thenReturn(row.type());
        }
        OngoingStubbing<String> categories = when(describe.getString(3));
        for (Row row : rows) {
            categories = categories.thenReturn(row.category());
        }

        Statement statement = mock(Statement.class);
        when(statement.executeQuery(anyString())).thenAnswer(inv -> {
            String sql = inv.getArgument(0);
            if (sql.contains("SHOW VARIABLES")) {
                ResultSet vars = mock(ResultSet.class);
                when(vars.next()).thenReturn(true, false);
                when(vars.getString(1)).thenReturn("TimestampPrecision");
                when(vars.getString(2)).thenReturn("ms");
                return vars;
            }
            return describe;
        });
        Connection conn = mock(Connection.class);
        when(conn.createStatement()).thenReturn(statement);
        return READER.readTable(conn, "iot", table);
    }

    @Test
    void readAllUsesOneSchemaWideColumnQueryInsteadOfDescPerTable() throws Exception {
        ResultSet vars = mock(ResultSet.class);
        when(vars.next()).thenReturn(true, false);
        when(vars.getString(1)).thenReturn("TimestampPrecision");
        when(vars.getString(2)).thenReturn("ms");
        ResultSet columns = mock(ResultSet.class);
        when(columns.next()).thenReturn(true, true, true, false);
        when(columns.getString(1)).thenReturn("events", "events", "events");
        when(columns.getString(2)).thenReturn("time", "site", "val");
        when(columns.getString(3)).thenReturn("TIMESTAMP", "STRING", "DOUBLE");
        when(columns.getString(4)).thenReturn("TIME", "TAG", "FIELD");
        Statement statement = mock(Statement.class);
        when(statement.executeQuery(anyString())).thenAnswer(inv -> {
            String sql = inv.getArgument(0);
            if (sql.contains("SHOW VARIABLES")) {
                return vars;
            }
            if (sql.contains("information_schema.columns")) {
                return columns;
            }
            throw new AssertionError("unexpected query: " + sql);
        });
        Connection conn = mock(Connection.class);
        when(conn.createStatement()).thenReturn(statement);

        com.qqmu.jync.dto.meta.DatabaseMeta meta = READER.readAll(conn, "iot",
                List.of("events"), List.of(), List.of(), false, false);

        assertThat(meta.getTables()).hasSize(1);
        TableMeta table = meta.getTables().get(0);
        assertThat(table.getPrimaryKeys()).containsExactly("time", "site");
        assertThat(table.getColumns()).extracting(ColumnMeta::getName)
                .containsExactly("time", "site", "val");
        verify(statement, org.mockito.Mockito.never())
                .executeQuery(org.mockito.ArgumentMatchers.contains("DESC"));
    }

    @Test
    void readTableRejectsMicrosecondPrecisionBeforeDesc() throws Exception {
        ResultSet vars = mock(ResultSet.class);
        when(vars.next()).thenReturn(true, false);
        when(vars.getString(1)).thenReturn("TimestampPrecision");
        when(vars.getString(2)).thenReturn("us");
        Statement statement = mock(Statement.class);
        when(statement.executeQuery("SHOW VARIABLES")).thenReturn(vars);
        Connection conn = mock(Connection.class);
        when(conn.createStatement()).thenReturn(statement);

        assertThatThrownBy(() -> READER.readTable(conn, "iot", "events"))
                .isInstanceOf(java.sql.SQLException.class)
                .hasMessageContaining("timestamp_precision=us");
        verify(statement, org.mockito.Mockito.never())
                .executeQuery(org.mockito.ArgumentMatchers.contains("DESC"));
    }
}
