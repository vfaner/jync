package com.qqmu.jync.service.cdc;

import static org.assertj.core.api.Assertions.assertThat;

import java.sql.Types;

import org.junit.jupiter.api.Test;

import com.qqmu.jync.dto.meta.ColumnMeta;
import com.qqmu.jync.dto.meta.TableMeta;
import com.qqmu.jync.model.DatabaseType;
import com.qqmu.jync.service.converter.OracleDialect;

/**
 * CDC replay binds through the same type map as the polling path, so it needs the same
 * canonicalization: a SQL Server geometry column's -157 would otherwise reach the Oracle
 * driver's setNull and fail with ORA-17004.
 */
class CdcTableBindingBindTypeTest {

    @Test
    void replayBindsUseTheCanonicalVendorType() {
        ColumnMeta geo = new ColumnMeta();
        geo.setName("GEO");
        geo.setJdbcType(-157);
        geo.setTypeName("geometry");
        TableMeta table = new TableMeta();
        table.setName("T");
        table.getColumns().add(geo);

        CdcTableBinding binding = CdcTableBinding.of("db", "t", table, "T", null);

        assertThat(binding.typeByColumn(new OracleDialect(), DatabaseType.SQLSERVER))
                .containsEntry("GEO", Types.BLOB);
    }

    /**
     * CDC must apply the same width/vendor refinements as the full load before the target
     * dialect maps the type. Without them a bit(4) value was bound as BOOLEAN (10 → true),
     * a BIT(8) byte[] as bytes into an integer column, and a YEAR NULL as a DATE NULL.
     */
    @Test
    void widthAndVendorRefinementsPrecedeTheDialectMapping() {
        TableMeta table = new TableMeta();
        table.setName("T");
        table.getColumns().add(column("B8", Types.BIT, "BIT", 8));
        table.getColumns().add(column("Y", Types.DATE, "YEAR", null));
        table.getColumns().add(column("U", Types.BIGINT, "BIGINT UNSIGNED", 20));

        CdcTableBinding binding = CdcTableBinding.of("db", "t", table, "T", null);

        assertThat(binding.typeByColumn(new OracleDialect(), DatabaseType.MYSQL))
                .containsEntry("B8", Types.SMALLINT)
                .containsEntry("Y", Types.SMALLINT)
                .containsEntry("U", Types.DECIMAL);
    }

    @Test
    void postgresBitWidthIsRefinedToo() {
        TableMeta table = new TableMeta();
        table.setName("T");
        table.getColumns().add(column("B4", Types.BIT, "bit", 4));

        CdcTableBinding binding = CdcTableBinding.of("db", "t", table, "T", null);

        assertThat(binding.typeByColumn(new OracleDialect(), DatabaseType.POSTGRESQL))
                .containsEntry("B4", Types.SMALLINT);
    }

    private static ColumnMeta column(String name, int jdbcType, String typeName, Integer size) {
        ColumnMeta column = new ColumnMeta();
        column.setName(name);
        column.setJdbcType(jdbcType);
        column.setTypeName(typeName);
        column.setSize(size);
        return column;
    }
}
