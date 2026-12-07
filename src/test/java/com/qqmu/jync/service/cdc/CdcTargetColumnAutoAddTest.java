package com.qqmu.jync.service.cdc;

import static org.assertj.core.api.Assertions.assertThat;

import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.sql.Types;
import java.util.List;
import java.util.Map;

import org.junit.jupiter.api.Test;

import com.qqmu.jync.dto.SyncConfig;
import com.qqmu.jync.dto.meta.ColumnMeta;
import com.qqmu.jync.dto.meta.TableMeta;
import com.qqmu.jync.model.DatabaseConfig;
import com.qqmu.jync.model.DatabaseType;
import com.qqmu.jync.model.Project;
import com.qqmu.jync.model.SyncTargetKind;
import com.qqmu.jync.service.converter.PostgresDialect;
import com.qqmu.jync.service.sync.SyncContext;

/**
 * The source column a DDL-less CDC engine (PG logical decoding, SQL Server CDC, YStream)
 * discovers through metadata must be added to the target when the project switch allows it.
 * Otherwise the applier projects the column away forever and the switch looks broken.
 */
class CdcTargetColumnAutoAddTest {

    @Test
    void addsANullableColumnTheTargetLacks() throws SQLException {
        String url = database();
        createTarget(url);
        SyncContext ctx = context(url, true, false);

        CdcTargetColumnAutoAdd.addMissingNullableColumns(ctx, binding(true), null);

        assertThat(hasColumn(url, "EXTRA")).isTrue();
    }

    @Test
    void doesNothingWhenTheProjectSwitchIsOff() throws SQLException {
        String url = database();
        createTarget(url);
        SyncContext ctx = context(url, false, false);

        CdcTargetColumnAutoAdd.addMissingNullableColumns(ctx, binding(true), null);

        assertThat(hasColumn(url, "EXTRA")).isFalse();
    }

    @Test
    void refusesToAddAMandatoryColumn() throws SQLException {
        // Existing target rows have nothing to fill a NOT NULL column with; the projection
        // must keep the stream alive and leave the table to the operator.
        String url = database();
        createTarget(url);
        SyncContext ctx = context(url, true, false);

        CdcTargetColumnAutoAdd.addMissingNullableColumns(ctx, binding(false), null);

        assertThat(hasColumn(url, "EXTRA")).isFalse();
    }

    @Test
    void fanOutTargetsStayManual() throws SQLException {
        // One source, many targets: the same rule the DDL task uses. A target may have a
        // different shape by design, so this never edits them on its own.
        String url = database();
        createTarget(url);
        SyncContext ctx = context(url, true, true);

        CdcTargetColumnAutoAdd.addMissingNullableColumns(ctx, binding(true), null);

        assertThat(hasColumn(url, "EXTRA")).isFalse();
    }

    // --- harness ------------------------------------------------------------------------

    private static String database() {
        return "jdbc:h2:mem:cdcadd_" + System.nanoTime()
                + ";DATABASE_TO_LOWER=TRUE;DB_CLOSE_DELAY=-1";
    }

    private static void createTarget(String url) throws SQLException {
        try (Connection c = DriverManager.getConnection(url);
             Statement s = c.createStatement()) {
            s.execute("CREATE TABLE dst (id INT PRIMARY KEY)");
        }
    }

    private static boolean hasColumn(String url, String column) throws SQLException {
        try (Connection c = DriverManager.getConnection(url);
             ResultSet rs = c.getMetaData().getColumns(null, "public", "dst", "%")) {
            while (rs.next()) {
                if (column.equalsIgnoreCase(rs.getString("COLUMN_NAME"))) {
                    return true;
                }
            }
        }
        return false;
    }

    private static SyncContext context(String url, boolean enabled, boolean fanout) {
        Project project = new Project();
        project.setTargetKind(SyncTargetKind.JDBC);
        SyncConfig config = new SyncConfig();
        config.setCdcAutoAddColumns(enabled);
        if (fanout) {
            config.setFanoutTargetDbIds(List.of(2L));
        }
        return SyncContext.builder()
                .project(project)
                .config(config)
                .targetConfig(new DatabaseConfig())
                .targetType(DatabaseType.POSTGRESQL)
                .sourceType(DatabaseType.POSTGRESQL)
                .targetSchema("public")
                .targetDialect(new PostgresDialect())
                .connectionProvider(cfg -> DriverManager.getConnection(url))
                .build();
    }

    private static CdcTableBinding binding(boolean extraNullable) {
        TableMeta meta = new TableMeta();
        meta.setName("dst");
        ColumnMeta id = new ColumnMeta();
        id.setName("ID");
        id.setTypeName("INTEGER");
        id.setJdbcType(Types.INTEGER);
        id.setNullable(false);
        id.setPrimaryKey(true);
        ColumnMeta extra = new ColumnMeta();
        extra.setName("EXTRA");
        extra.setTypeName("VARCHAR");
        extra.setJdbcType(Types.VARCHAR);
        extra.setSize(50);
        extra.setNullable(extraNullable);
        meta.setColumns(List.of(id, extra));
        meta.setPrimaryKeys(List.of("ID"));
        return CdcTableBinding.of("public", "dst", meta, "dst", Map.of());
    }
}
