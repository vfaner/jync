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
 * 崖山目标使用原生 DDL 风格：INT/BIGINT/VARCHAR 而不是 NUMBER/VARCHAR2；Oracle 目标不变；
 * 工厂与链式配置不会把 YashanDialect 降级回 OracleDialect。
 */
class YashanDialectTest {

    private static final String TABLE = "T";

    @Test
    void yashanRendersItsOwnIntegerAndStringSpellings() {
        SqlDialect yashan = new OracleDialect().forProduct(DatabaseType.YASHANDB);
        String ddl = yashan.getCreateTableSql(table(), null, TABLE, DatabaseType.MYSQL);

        assertThat(ddl).contains("\"BIG\" BIGINT")
                .contains("\"N\" INT")
                .contains("\"S\" SMALLINT")
                .contains("\"T1\" TINYINT")
                .contains("\"NAME\" VARCHAR(50 CHAR)")
                .doesNotContain("NUMBER")
                .doesNotContain("VARCHAR2");
    }

    @Test
    void theFactoryAndChainingKeepTheYashanDialect() {
        SqlDialectFactory factory = new SqlDialectFactory(
                List.of(new OracleDialect(), new GenericSqlDialect()), new GenericSqlDialect());

        SqlDialect yashan = factory.forType(DatabaseType.YASHANDB, 11);

        assertThat(yashan).isInstanceOf(YashanDialect.class);
        assertThat(yashan.withServerMajorVersion(11)).isInstanceOf(YashanDialect.class);
        assertThat(yashan.withPreserveIdentifierCase(true)).isInstanceOf(YashanDialect.class);
        assertThat(yashan.withEmptyStringAsLob(false)).isInstanceOf(YashanDialect.class);
        assertThat(yashan.forProduct(DatabaseType.YASHANDB)).isInstanceOf(YashanDialect.class);
    }

    @Test
    void oracleKeepsTheOracleSpellings() {
        SqlDialect oracle = new OracleDialect().forProduct(DatabaseType.ORACLE);
        String ddl = oracle.getCreateTableSql(table(), null, TABLE, DatabaseType.MYSQL);

        assertThat(ddl).contains("\"BIG\" NUMBER(19)")
                .contains("\"N\" NUMBER(10)")
                .contains("\"NAME\" VARCHAR2(50 CHAR)");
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
