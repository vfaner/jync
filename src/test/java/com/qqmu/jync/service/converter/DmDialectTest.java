package com.qqmu.jync.service.converter;

import static org.assertj.core.api.Assertions.assertThat;

import java.sql.Types;
import java.util.ArrayList;
import java.util.List;

import org.junit.jupiter.api.Test;

import com.qqmu.jync.dto.meta.ColumnMeta;
import com.qqmu.jync.dto.meta.TableMeta;
import com.qqmu.jync.model.DatabaseType;

/**
 * 达梦目标使用原生 DDL 风格：INT/BIGINT/VARCHAR 而不是 NUMBER/VARCHAR2；Oracle 目标保持
 * Oracle 写法；工厂与链式配置不会把 DmDialect 降级回 OracleDialect。
 */
class DmDialectTest {

    private static final String TABLE = "T";

    @Test
    void dmRendersItsOwnIntegerAndStringSpellings() {
        SqlDialect dm = new OracleDialect().forProduct(DatabaseType.DM);
        String ddl = dm.getCreateTableSql(table(), null, TABLE, DatabaseType.MYSQL);

        assertThat(ddl).contains("\"BIG\" BIGINT")
                .contains("\"N\" INT")
                .contains("\"S\" SMALLINT")
                .contains("\"T1\" TINYINT")
                .contains("\"NAME\" VARCHAR(50 CHAR)")
                .doesNotContain("NUMBER")
                .doesNotContain("VARCHAR2");
    }

    @Test
    void aWideColumnStillBecomesClob() {
        SqlDialect dm = new OracleDialect().forProduct(DatabaseType.DM);
        TableMeta table = table();
        ColumnMeta wide = column("wide", Types.VARCHAR, "VARCHAR", 4000, 0, false);
        table.getColumns().add(wide);
        table.getColumns().removeIf(c -> c.getName().equals("name"));

        String ddl = dm.getCreateTableSql(table, null, TABLE, DatabaseType.MYSQL);

        assertThat(ddl).contains("\"WIDE\" CLOB");
    }

    @Test
    void oracleKeepsTheOracleSpellings() {
        SqlDialect oracle = new OracleDialect().forProduct(DatabaseType.ORACLE);
        String ddl = oracle.getCreateTableSql(table(), null, TABLE, DatabaseType.MYSQL);

        assertThat(ddl).contains("\"BIG\" NUMBER(19)")
                .contains("\"N\" NUMBER(10)")
                .contains("\"NAME\" VARCHAR2(50 CHAR)");
    }

    @Test
    void theFactoryAndChainingKeepTheDmDialect() {
        SqlDialectFactory factory = new SqlDialectFactory(
                List.of(new OracleDialect(), new GenericSqlDialect()), new GenericSqlDialect());

        SqlDialect dm = factory.forType(DatabaseType.DM, 11);

        assertThat(dm).isInstanceOf(DmDialect.class);
        assertThat(dm.withServerMajorVersion(11)).isInstanceOf(DmDialect.class);
        assertThat(dm.withPreserveIdentifierCase(true)).isInstanceOf(DmDialect.class);
        assertThat(dm.withEmptyStringAsLob(false)).isInstanceOf(DmDialect.class);
        assertThat(dm.forProduct(DatabaseType.DM)).isInstanceOf(DmDialect.class);
    }

    private static TableMeta table() {
        TableMeta table = new TableMeta();
        table.setName(TABLE);
        List<ColumnMeta> columns = new ArrayList<>();
        columns.add(column("big", Types.BIGINT, "BIGINT", 19, 0, true));
        columns.add(column("n", Types.INTEGER, "INT", 10, 0, false));
        columns.add(column("s", Types.SMALLINT, "SMALLINT", 5, 0, false));
        columns.add(column("t1", Types.TINYINT, "TINYINT", 3, 0, false));
        columns.add(column("name", Types.VARCHAR, "VARCHAR", 50, 0, false));
        table.setColumns(columns);
        table.setPrimaryKeys(List.of("big"));
        return table;
    }

    private static ColumnMeta column(String name, int jdbcType, String typeName, int size,
                                     int scale, boolean primaryKey) {
        ColumnMeta column = new ColumnMeta();
        column.setName(name);
        column.setJdbcType(jdbcType);
        column.setTypeName(typeName);
        column.setSize(size);
        column.setDecimalDigits(scale);
        column.setNullable(!primaryKey);
        column.setPrimaryKey(primaryKey);
        return column;
    }
}
