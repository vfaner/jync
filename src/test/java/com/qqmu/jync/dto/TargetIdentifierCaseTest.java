package com.qqmu.jync.dto;

import static org.assertj.core.api.Assertions.assertThat;

import java.sql.Types;
import java.util.List;

import org.junit.jupiter.api.Test;

import com.qqmu.jync.model.TargetIdentifierCase;
import com.qqmu.jync.dto.meta.ColumnMeta;
import com.qqmu.jync.dto.meta.TableMeta;

class TargetIdentifierCaseTest {

    private static TableMeta table(String name, String... columns) {
        TableMeta meta = new TableMeta();
        meta.setName(name);
        for (String column : columns) {
            ColumnMeta col = new ColumnMeta();
            col.setName(column);
            col.setJdbcType(Types.VARCHAR);
            meta.getColumns().add(col);
        }
        return meta;
    }

    @Test
    void legacyPreserveFlagMapsToKeepAndNullMapsToAuto() {
        SyncConfig legacy = new SyncConfig();
        legacy.setPreserveTargetIdentifierCase(true);
        assertThat(legacy.effectiveTargetIdentifierCase()).isEqualTo(TargetIdentifierCase.KEEP);

        SyncConfig auto = new SyncConfig();
        assertThat(auto.effectiveTargetIdentifierCase()).isEqualTo(TargetIdentifierCase.AUTO);

        SyncConfig explicit = new SyncConfig();
        explicit.setTargetIdentifierCase(TargetIdentifierCase.LOWER);
        assertThat(explicit.targetTableName("Orders")).isEqualTo("orders");
        assertThat(explicit.targetColumnName("OrderID")).isEqualTo("orderid");
    }

    @Test
    void tableMappingIsConvertedAfterTheExplicitMapping() {
        SyncConfig config = new SyncConfig();
        config.setTargetIdentifierCase(TargetIdentifierCase.UPPER);
        config.setTableNameMapping(new java.util.LinkedHashMap<>(
                java.util.Map.of("orders", "archive_orders")));
        assertThat(config.targetTableName("orders")).isEqualTo("ARCHIVE_ORDERS");
        assertThat(config.targetTableName("customers")).isEqualTo("CUSTOMERS");
    }

    @Test
    void collisionsAfterCaseConversionAreReported() {
        SyncConfig config = new SyncConfig();
        config.setTargetIdentifierCase(TargetIdentifierCase.UPPER);
        config.setObjectSelectionExplicit(true);
        config.setTables(new java.util.LinkedHashSet<>(List.of("t", "a", "A")));

        List<String> conflicts = config.targetColumnConflicts(List.of(
                table("a", "id", "ID"),
                table("t", "id", "name"),
                table("A", "id", "name")));

        assertThat(conflicts).hasSize(1);
        assertThat(conflicts.get(0)).contains("a").contains("id").contains("ID");
    }

    @Test
    void tableMappingConflictsAccountForCaseConversion() {
        SyncConfig config = new SyncConfig();
        config.setTargetIdentifierCase(TargetIdentifierCase.LOWER);
        config.setTableNameMapping(new java.util.LinkedHashMap<>(
                java.util.Map.of("A", "Users", "a", "users")));
        assertThat(config.tableMappingConflicts(List.of("A", "a"))).hasSize(1);
    }
}
