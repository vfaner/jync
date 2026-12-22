package com.qqmu.jync.service.sync;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.Statement;
import java.sql.Types;
import java.util.List;

import org.junit.jupiter.api.Test;

import com.qqmu.jync.dto.ChangeEvent;
import com.qqmu.jync.dto.SyncConfig;
import com.qqmu.jync.dto.meta.ColumnMeta;
import com.qqmu.jync.dto.meta.TableMeta;
import com.qqmu.jync.model.ChangeType;
import com.qqmu.jync.model.DatabaseType;
import com.qqmu.jync.model.ObjectType;
import com.qqmu.jync.model.Project;
import com.qqmu.jync.model.TargetIdentifierCase;
import com.qqmu.jync.service.converter.PostgresDialect;
import com.qqmu.jync.service.converter.SqlBodyConverter;
import com.qqmu.jync.service.metadata.MetadataReader;

/** A case-converted target must not gain a second table beside an existing case variant. */
class StructureSyncServiceCaseVariantTest {

    private static TableMeta sourceTable() {
        TableMeta table = new TableMeta();
        table.setName("ORDERS");
        ColumnMeta id = new ColumnMeta();
        id.setName("id");
        id.setJdbcType(Types.BIGINT);
        id.setPrimaryKey(true);
        table.getColumns().add(id);
        table.setPrimaryKeys(List.of("id"));
        return table;
    }

    private static SyncContext context(MetadataReader reader) {
        Project project = new Project();
        project.setId(77L);
        project.setName("case-variant");
        SyncConfig config = new SyncConfig();
        config.setTargetIdentifierCase(TargetIdentifierCase.LOWER);
        config.setTables(new java.util.LinkedHashSet<>(List.of("ORDERS")));
        config.setObjectSelectionExplicit(true);
        config.setSyncStructure(false);
        return SyncContext.builder()
                .project(project)
                .config(config)
                .targetType(DatabaseType.POSTGRESQL)
                .targetFamily(DatabaseType.DialectFamily.POSTGRES)
                .targetSchema("PUBLIC")
                .targetDialect(new PostgresDialect().withTargetIdentifierCase(TargetIdentifierCase.LOWER))
                .targetReader(reader)
                .build();
    }

    @Test
    void adoptsAnExistingTableDifferingOnlyByCaseInsteadOfCreatingATwin() throws Exception {
        Connection target = mock(Connection.class);
        MetadataReader reader = mock(MetadataReader.class);
        when(reader.listTableNames(target, "PUBLIC")).thenReturn(List.of("ORDERS"));
        SyncContext ctx = context(reader);
        StructureSyncService structure = new StructureSyncService(new SqlBodyConverter());

        StructureSyncService.ApplyOutcome outcome = structure.apply(target,
                ChangeEvent.of(ObjectType.TABLE, ChangeType.CREATE, "ORDERS", "create",
                        sourceTable()), ctx);

        assertThat(outcome.applied).isTrue();
        assertThat(outcome.error).isNull();
        assertThat(outcome.detail).contains("Table already present").contains("ORDERS");
        assertThat(ctx.getConfig().targetTableName("ORDERS")).isEqualTo("ORDERS");
        assertThat(ctx.targetPreservesIdentifierCase("ORDERS")).isTrue();
    }

    @Test
    void oracleAutoFoldingAdoptsAQuotedLowerCaseVariant() throws Exception {
        Connection target = mock(Connection.class);
        MetadataReader reader = mock(MetadataReader.class);
        when(reader.listTableNames(target, "PUBLIC")).thenReturn(List.of("orders"));
        Project project = new Project();
        project.setId(78L);
        project.setName("oracle-auto");
        SyncConfig config = new SyncConfig();
        config.setTables(new java.util.LinkedHashSet<>(List.of("orders")));
        config.setObjectSelectionExplicit(true);
        config.setSyncStructure(false);
        SyncContext ctx = SyncContext.builder()
                .project(project)
                .config(config)
                .targetType(DatabaseType.ORACLE)
                .targetFamily(DatabaseType.DialectFamily.ORACLE)
                .targetSchema("PUBLIC")
                .targetDialect(new com.qqmu.jync.service.converter.OracleDialect())
                .targetReader(reader)
                .build();
        TableMeta source = sourceTable();
        source.setName("orders");
        StructureSyncService structure = new StructureSyncService(new SqlBodyConverter());

        StructureSyncService.ApplyOutcome outcome = structure.apply(target,
                ChangeEvent.of(ObjectType.TABLE, ChangeType.CREATE, "orders", "create", source),
                ctx);

        assertThat(outcome.applied).isTrue();
        assertThat(outcome.error).isNull();
        assertThat(outcome.detail).contains("orders");
        assertThat(ctx.getConfig().targetTableName("orders")).isEqualTo("orders");
        assertThat(ctx.targetPreservesIdentifierCase("orders")).isTrue();
        assertThat(ctx.targetTableKey("orders")).isEqualTo("orders");
        assertThat(ctx.getTargetDialect().quoteIdentifier("orders")).isEqualTo("\"orders\"");
    }

    @Test
    void createsTheTableWhenTheExactNameIsAbsent() throws Exception {
        Connection target = DriverManager.getConnection(
                "jdbc:h2:mem:case_variant_create;DB_CLOSE_DELAY=-1", "sa", "");
        try (Statement st = target.createStatement()) {
            st.execute("DROP ALL OBJECTS");
        }
        MetadataReader reader = mock(MetadataReader.class);
        when(reader.listTableNames(target, "PUBLIC")).thenReturn(List.of("OTHER"));
        SyncContext ctx = context(reader);
        StructureSyncService structure = new StructureSyncService(new SqlBodyConverter());

        StructureSyncService.ApplyOutcome outcome = structure.apply(target,
                ChangeEvent.of(ObjectType.TABLE, ChangeType.CREATE, "ORDERS", "create",
                        sourceTable()), ctx);

        assertThat(outcome.applied).isTrue();
        assertThat(outcome.error).isNull();
        target.close();
    }
}
