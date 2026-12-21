package com.qqmu.jync.service.sync;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import java.sql.Connection;
import java.sql.ResultSet;
import java.sql.Statement;
import java.util.List;

import org.junit.jupiter.api.Test;

import com.qqmu.jync.model.DatabaseType;

/**
 * The COPY bridge is reflection-based, so its two decisions must be pinned without a live
 * server: which target products may take the path, and whether a given connection really
 * exposes the same copy API under its driver's package.
 */
class PgCopyBridgeFamilyTest {

    @Test
    void onlyTheValidatedPostgresFamilyPresetsMayUseCopy() {
        assertThat(List.of(DatabaseType.POSTGRESQL, DatabaseType.KINGBASE, DatabaseType.HIGHGO,
                        DatabaseType.OPENGAUSS, DatabaseType.VASTBASE))
                .allMatch(PgCopyBridge::familySupported);
        // RaseSQL/SeaboxSQL and the other families have not passed the live probe yet,
        // so they must stay off until validated.
        assertThat(List.of(DatabaseType.RASESQL, DatabaseType.SEABOXSQL,
                        DatabaseType.MYSQL, DatabaseType.MARIADB, DatabaseType.ORACLE,
                        DatabaseType.SQLSERVER, DatabaseType.DB2, DatabaseType.DM,
                        DatabaseType.OCEANBASE, DatabaseType.MONGODB_NATIVE))
                .noneMatch(PgCopyBridge::familySupported);
        assertThat(PgCopyBridge.familySupported(null)).isFalse();
    }

    @Test
    void aBundledForkDriverIsDetectedThroughItsOwnCopyApi() throws Exception {
        Connection conn = mock(Connection.class);
        when(conn.isWrapperFor(any())).thenAnswer(inv ->
                ((Class<?>) inv.getArgument(0)).getName().equals("com.kingbase8.core.BaseConnection"));

        // The kingbase jar is on the test classpath (runtime scope); resolving its
        // CopyManager/CopyIn reflection is part of what this asserts.
        assertThat(PgCopyBridge.available(conn)).isTrue();
    }

    @Test
    void anUnrelatedConnectionKeepsTheBatchPath() throws Exception {
        Connection conn = mock(Connection.class);
        assertThat(PgCopyBridge.available(conn)).isFalse();
    }

    /**
     * A preset may carry a "vendor driver" override that opens a different fork. Only the
     * driver named by the preset was verified to parse the CSV faithfully, so the declared
     * type and the live driver must agree.
     */
    @Test
    void theDeclaredFamilyAndTheLiveDriverMustAgree() throws Exception {
        Connection openGauss = mock(Connection.class);
        when(openGauss.isWrapperFor(any())).thenAnswer(inv -> ((Class<?>) inv.getArgument(0))
                .getName().equals("org.opengauss.core.BaseConnection"));
        stubOpenGaussMode(openGauss, "PG");

        assertThat(PgCopyBridge.available(openGauss)).isTrue();
        assertThat(PgCopyBridge.available(openGauss, DatabaseType.POSTGRESQL)).isFalse();
        assertThat(PgCopyBridge.available(openGauss, DatabaseType.KINGBASE)).isFalse();
        assertThat(PgCopyBridge.available(openGauss, DatabaseType.OPENGAUSS)).isTrue();
        assertThat(PgCopyBridge.available(openGauss, DatabaseType.HIGHGO)).isFalse();
        assertThat(PgCopyBridge.availableForBinaryCopy(openGauss, DatabaseType.OPENGAUSS))
                .isTrue();

        Connection pg = mock(Connection.class);
        when(pg.isWrapperFor(any())).thenAnswer(inv -> ((Class<?>) inv.getArgument(0))
                .getName().equals("org.postgresql.core.BaseConnection"));
        assertThat(PgCopyBridge.available(pg, DatabaseType.POSTGRESQL)).isTrue();
        assertThat(PgCopyBridge.available(pg, DatabaseType.KINGBASE)).isFalse();
    }

    @Test
    void openGaussACompatibilityKeepsTheBatchPath() throws Exception {
        Connection openGauss = mock(Connection.class);
        when(openGauss.isWrapperFor(any())).thenAnswer(inv -> ((Class<?>) inv.getArgument(0))
                .getName().equals("org.opengauss.core.BaseConnection"));
        stubOpenGaussMode(openGauss, "A");

        assertThat(PgCopyBridge.available(openGauss, DatabaseType.OPENGAUSS)).isFalse();
        assertThat(PgCopyBridge.availableForCopyOut(openGauss, DatabaseType.OPENGAUSS))
                .isFalse();
        assertThat(PgCopyBridge.availableForBinaryCopy(openGauss, DatabaseType.OPENGAUSS))
                .isTrue();
        assertThat(PgCopyBridge.copyInSqlWithFormat(
                "COPY t (a) FROM STDIN CSV", true))
                .isEqualTo("COPY t (a) FROM STDIN BINARY");
        assertThat(PgCopyBridge.copyInSqlWithFormat(
                "COPY t (a) FROM STDIN CSV", false))
                .isEqualTo("COPY t (a) FROM STDIN CSV");
    }

    private static void stubOpenGaussMode(Connection conn, String mode) throws Exception {
        Statement stmt = mock(Statement.class);
        ResultSet rs = mock(ResultSet.class);
        when(stmt.executeQuery(any())).thenReturn(rs);
        when(rs.next()).thenReturn(true);
        when(rs.getString(1)).thenReturn(mode);
        when(conn.createStatement()).thenReturn(stmt);
    }

    @Test
    void binaryColumnsAreRecognizedForTheNonNativeForks() {
        assertThat(PgCopyBridge.hasBinaryType(List.of(java.sql.Types.INTEGER,
                java.sql.Types.VARBINARY))).isTrue();
        assertThat(PgCopyBridge.hasBinaryType(List.of(java.sql.Types.INTEGER,
                java.sql.Types.VARCHAR, java.sql.Types.TIMESTAMP))).isFalse();
        assertThat(PgCopyBridge.hasBinaryType(List.of(java.sql.Types.BLOB))).isTrue();
    }
}
