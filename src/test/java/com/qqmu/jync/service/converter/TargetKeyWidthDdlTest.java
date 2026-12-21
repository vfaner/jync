package com.qqmu.jync.service.converter;

import static org.assertj.core.api.Assertions.assertThat;

import java.sql.Types;
import java.util.ArrayList;
import java.util.List;

import org.junit.jupiter.api.Test;

import com.qqmu.jync.dto.meta.ColumnMeta;
import com.qqmu.jync.dto.meta.TableMeta;
import com.qqmu.jync.model.DatabaseType;

/** Target key-width fitting for wide text primary keys (Oracle / SQL Server / MySQL). */
class TargetKeyWidthDdlTest {

    private static ColumnMeta text(String name, int size) {
        ColumnMeta c = new ColumnMeta();
        c.setName(name);
        c.setJdbcType(Types.VARCHAR);
        c.setTypeName("VARCHAR");
        c.setSize(size);
        return c;
    }

    @Test
    void oraclePrimaryKeyOverTheInlineLimitStaysAnIndexableVarchar2() {
        TableMeta table = new TableMeta();
        table.setName("T");
        ColumnMeta code = text("CODE", 1500);
        code.setPrimaryKey(true);
        table.getColumns().add(code);
        table.getPrimaryKeys().add("CODE");

        String sql = new OracleDialect().getCreateTableSql(table, "S", "T", DatabaseType.POSTGRESQL);
        assertThat(sql).contains("\"CODE\" VARCHAR2(1000 CHAR)");
        assertThat(sql).doesNotContain("CLOB");
    }

    @Test
    void sqlServerPrimaryKeyOverTheClusteredLimitIsNarrowed() {
        TableMeta table = new TableMeta();
        table.setName("T");
        ColumnMeta code = text("CODE", 500);
        code.setPrimaryKey(true);
        table.getColumns().add(code);
        table.getPrimaryKeys().add("CODE");

        String sql = new SqlServerDialect().getCreateTableSql(table, "dbo", "T",
                DatabaseType.POSTGRESQL);
        // 500 NVARCHAR = 1000 bytes > the 900-byte clustered key limit -> 450 chars.
        assertThat(sql).contains("[CODE] NVARCHAR(450)");
        assertThat(sql).doesNotContain("NVARCHAR(500)");
    }

    @Test
    void sqlServerCompositeTextPrimaryKeyFitsTheSharedKeyBudget() {
        TableMeta table = new TableMeta();
        table.setName("T");
        ColumnMeta a = text("A", 400);
        ColumnMeta b = text("B", 400);
        a.setPrimaryKey(true);
        b.setPrimaryKey(true);
        table.getColumns().addAll(List.of(a, b));
        table.setPrimaryKeys(new ArrayList<>(List.of("A", "B")));

        String sql = new SqlServerDialect().getCreateTableSql(table, "dbo", "T",
                DatabaseType.POSTGRESQL);
        // Two NVARCHAR columns must share 900 bytes -> <=450 characters total.
        java.util.regex.Matcher m = java.util.regex.Pattern.compile("NVARCHAR\\((\\d+)\\)")
                .matcher(sql);
        int chars = 0;
        while (m.find()) {
            chars += Integer.parseInt(m.group(1));
        }
        assertThat(chars).isLessThanOrEqualTo(450);
        assertThat(sql).contains("PRIMARY KEY");
    }
}
