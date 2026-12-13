package com.qqmu.jync.service.sync;

import static org.assertj.core.api.Assertions.assertThat;

import java.sql.Types;
import java.util.LinkedHashMap;
import java.util.Map;

import org.junit.jupiter.api.Test;

import com.qqmu.jync.dto.meta.ColumnMeta;
import com.qqmu.jync.model.DatabaseType;
import com.qqmu.jync.service.converter.SqlServerDialect;

/**
 * Gates for the two bulk fast paths that are easy to get subtly wrong:
 * <ul>
 *   <li>mssql-jdbc's bulk stream has no encoder for CLOB/BLOB/OTHER/ARRAY, so a table
 *       whose bind type is one of those must not enter the path at all — otherwise every
 *       20k-row segment materializes its LOBs, fails, rolls back and falls back.</li>
 *   <li>The TDS column metadata carries precision/scale verbatim; an unconstrained
 *       numeric (Oracle NUMBER 0/-127, PostgreSQL numeric 0/0) must use the target DDL's
 *       shape or the stream is rejected / the fraction is rounded away.</li>
 * </ul>
 */
class DataSyncServiceBulkGateTest {

    @Test
    void bulkCopyIsRefusedForBindTypesTheDriverCannotEncode() {
        assertThat(DataSyncService.bulkCopyEncodable(Map.of(
                "a", Types.INTEGER, "b", Types.NVARCHAR, "c", Types.VARBINARY)))
                .isTrue();
        for (int type : new int[]{Types.CLOB, Types.NCLOB, Types.BLOB, Types.OTHER,
                Types.ARRAY, Types.SQLXML, Types.STRUCT, Types.BOOLEAN, Types.DISTINCT,
                Types.REF}) {
            assertThat(DataSyncService.bulkCopyEncodable(Map.of("c", type)))
                    .as("bind type %s", type)
                    .isFalse();
        }
    }

    @Test
    void unconstrainedNumericUsesTheTargetDeclarationsShape() {
        ColumnMeta column = new ColumnMeta();
        column.setName("amount");
        column.setTypeName("numeric");
        column.setJdbcType(Types.NUMERIC);

        // Oracle NUMBER with no precision/scale: precision 0, scale -127.
        assertThat(DataSyncService.bulkPrecisionScale(new SqlServerDialect(), column,
                DatabaseType.ORACLE, Types.NUMERIC, 0, -127))
                .containsExactly(38, 10);
        // pgjdbc reports an unconstrained numeric as precision 131089 / scale 0.
        assertThat(DataSyncService.bulkPrecisionScale(new SqlServerDialect(), column,
                DatabaseType.POSTGRESQL, Types.NUMERIC, 131089, 0))
                .containsExactly(38, 10);
        // Defensive: a driver that answers 0/0 lands on the same DDL shape.
        assertThat(DataSyncService.bulkPrecisionScale(new SqlServerDialect(), column,
                DatabaseType.POSTGRESQL, Types.NUMERIC, 0, 0))
                .containsExactly(38, 10);
    }

    @Test
    void aDeclaredNumericKeepsItsOwnShape() {
        ColumnMeta column = new ColumnMeta();
        column.setName("amount");
        column.setTypeName("numeric");
        column.setJdbcType(Types.NUMERIC);

        assertThat(DataSyncService.bulkPrecisionScale(new SqlServerDialect(), column,
                DatabaseType.POSTGRESQL, Types.NUMERIC, 12, 4))
                .containsExactly(12, 4);
    }

    @Test
    void nonNumericColumnsKeepTheirSourceMetadataVerbatim() {
        // varchar's precision is its length and datetime2's scale matters; neither is
        // rewritten by the numeric fix.
        assertThat(DataSyncService.bulkPrecisionScale(new SqlServerDialect(), null,
                DatabaseType.POSTGRESQL, Types.VARCHAR, 0, 0))
                .containsExactly(0, 0);
        assertThat(DataSyncService.bulkPrecisionScale(new SqlServerDialect(), null,
                DatabaseType.POSTGRESQL, Types.TIMESTAMP, 27, 7))
                .containsExactly(27, 7);
    }

    @Test
    void aMapWithNoColumnsIsEncodable() {
        assertThat(DataSyncService.bulkCopyEncodable(new LinkedHashMap<>())).isTrue();
    }

    @Test
    void sqlServerTextAndBinaryLobsUseTheirBulkEncodableForms() {
        // The values are already Strings/byte[]; naming CLOB/BLOB would disable BulkCopy.
        assertThat(DataSyncService.sqlServerBulkBindType(Types.CLOB)).isEqualTo(Types.NVARCHAR);
        assertThat(DataSyncService.sqlServerBulkBindType(Types.NCLOB)).isEqualTo(Types.NVARCHAR);
        assertThat(DataSyncService.sqlServerBulkBindType(Types.BLOB)).isEqualTo(Types.VARBINARY);
        assertThat(DataSyncService.sqlServerBulkBindType(Types.INTEGER)).isEqualTo(Types.INTEGER);
    }
}
