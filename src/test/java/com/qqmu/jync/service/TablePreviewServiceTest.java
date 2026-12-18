package com.qqmu.jync.service;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.ResultSetMetaData;
import java.sql.SQLException;
import java.sql.SQLTimeoutException;
import java.sql.Statement;
import java.sql.Types;
import java.util.List;
import java.util.Optional;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import tools.jackson.databind.ObjectMapper;
import com.qqmu.jync.dto.TablePreview;
import com.qqmu.jync.dto.TablePreviewCheck;
import com.qqmu.jync.dto.TableRowCount;
import com.qqmu.jync.model.DatabaseConfig;
import com.qqmu.jync.model.DatabaseType;
import com.qqmu.jync.model.Project;
import com.qqmu.jync.repository.DatabaseConfigRepository;
import com.qqmu.jync.repository.ProjectRepository;
import com.qqmu.jync.service.connection.DataSourceManager;
import com.qqmu.jync.service.converter.GenericSqlDialect;
import com.qqmu.jync.service.converter.SqlDialect;
import com.qqmu.jync.service.converter.SqlDialectFactory;
import com.qqmu.jync.service.metadata.MetadataReader;
import com.qqmu.jync.service.metadata.MetadataReaderFactory;

/**
 * Read-only preview of a table on either side of a project.
 *
 * <p>Runs against a real in-memory H2 connection: what is under test is the generated
 * SELECT and how its result set is shaped for the browser, neither of which a mocked
 * ResultSet would prove.
 */
class TablePreviewServiceTest {

    private Connection connection;
    private DatabaseConfig source;
    private DatabaseConfig target;
    private Project project;
    private final ProjectRepository projectRepository = mock(ProjectRepository.class);
    private final DatabaseConfigRepository databaseConfigRepository =
            mock(DatabaseConfigRepository.class);
    private final DataSourceManager dataSourceManager = mock(DataSourceManager.class);
    private TablePreviewService service;

    @BeforeEach
    void setUp() throws SQLException {
        connection = open();
        try (Statement st = connection.createStatement()) {
            st.execute("DROP ALL OBJECTS");
        }

        source = new DatabaseConfig();
        source.setId(10L);
        source.setName("Source DB");
        source.setType(DatabaseType.H2);
        source.setSchemaName("PUBLIC");

        target = new DatabaseConfig();
        target.setId(20L);
        target.setName("Target DB");
        target.setType(DatabaseType.H2);
        target.setSchemaName("PUBLIC");

        project = new Project();
        project.setId(1L);
        project.setName("Preview project");
        project.setSourceDbId(10L);
        project.setTargetDbId(20L);
        project.setSyncConfig("{}");
        when(projectRepository.findById(1L)).thenReturn(Optional.of(project));
        when(databaseConfigRepository.findById(10L)).thenReturn(Optional.of(source));
        when(databaseConfigRepository.findById(20L)).thenReturn(Optional.of(target));
        // The service closes the connection it borrows (the pool recycles it in production),
        // so hand out a fresh one per call instead of letting the setup connection die.
        when(dataSourceManager.getConnection(source)).thenAnswer(inv -> open());
        when(dataSourceManager.getConnection(target)).thenAnswer(inv -> open());

        service = new TablePreviewService(projectRepository, databaseConfigRepository,
                dataSourceManager, new MetadataReaderFactory(List.of()),
                new SqlDialectFactory(List.of(), new GenericSqlDialect()), new ObjectMapper());
    }

    @AfterEach
    void tearDown() throws SQLException {
        try (Connection conn = open(); Statement st = conn.createStatement()) {
            st.execute("DROP ALL OBJECTS");
        }
        connection.close();
    }

    private static Connection open() throws SQLException {
        return DriverManager.getConnection("jdbc:h2:mem:table_preview;DB_CLOSE_DELAY=-1", "sa", "");
    }

    private void createOrders(int rows) throws SQLException {
        try (Statement st = connection.createStatement()) {
            st.execute("CREATE TABLE orders (id BIGINT PRIMARY KEY, name VARCHAR(64))");
        }
        try (PreparedStatement ps = connection.prepareStatement(
                "INSERT INTO orders (id, name) VALUES (?, ?)")) {
            for (int i = 1; i <= rows; i++) {
                ps.setLong(1, i);
                ps.setString(2, "order-" + i);
                ps.addBatch();
            }
            ps.executeBatch();
        }
    }

    @Test
    void capsThePreviewAtTheRowLimitAndFlagsTheTruncation() throws SQLException {
        createOrders(TablePreviewService.ROW_LIMIT + 50);

        TablePreview preview = service.preview(1L, "orders", TablePreviewService.Side.SOURCE);

        assertThat(preview.columns()).containsExactly("ID", "NAME");
        assertThat(preview.rows()).hasSize(TablePreviewService.ROW_LIMIT);
        assertThat(preview.rows().get(0)).containsExactly("1", "order-1");
        assertThat(preview.truncated()).isTrue();
    }

    @Test
    void ordersBothPreviewsByPrimaryKeyInsteadOfLeavingItToTheStorageEngine() throws SQLException {
        try (Statement st = connection.createStatement()) {
            st.execute("CREATE TABLE orders (id BIGINT PRIMARY KEY, name VARCHAR(64))");
            st.execute("INSERT INTO orders (id, name) VALUES (3, 'third'),"
                    + " (1, 'first'), (2, 'second')");
        }

        TablePreview preview = service.preview(1L, "orders", TablePreviewService.Side.SOURCE);

        assertThat(preview.rows()).extracting(row -> row.get(0))
                .containsExactly("1", "2", "3");
    }

    @Test
    void previewCheckComparesTheFirstRowsAndReportsTheColumnCounts() throws SQLException {
        createOrders(3);

        TablePreviewCheck check = service.checkPreview(1L, "orders");

        assertThat(check.status()).isEqualTo(TablePreviewCheck.Status.OK);
        assertThat(check.sourceColumns()).isEqualTo(2);
        assertThat(check.targetColumns()).isEqualTo(2);
        assertThat(check.sampledRows()).isEqualTo(3);
        assertThat(check.matchedRows()).isEqualTo(3);
        assertThat(check.mismatchedRows()).isZero();
    }

    @Test
    void previewCheckReportsAValueDifferenceAndAMissingColumn() throws SQLException {
        createOrders(2);
        try (Connection targetDb = DriverManager.getConnection(
                "jdbc:h2:mem:preview_target_mismatch;DB_CLOSE_DELAY=-1", "sa", "");
             Statement st = targetDb.createStatement()) {
            st.execute("CREATE TABLE orders (id BIGINT PRIMARY KEY, name VARCHAR(64),"
                    + " EXTRA VARCHAR(16))");
            st.execute("INSERT INTO orders (id, name, EXTRA) VALUES (1, 'target-old', 'x'),"
                    + " (2, 'order-2', 'y')");
            when(dataSourceManager.getConnection(target)).thenReturn(targetDb);

            TablePreviewCheck check = service.checkPreview(1L, "orders");

            assertThat(check.status()).isEqualTo(TablePreviewCheck.Status.MISMATCH);
            assertThat(check.columnCountMatch()).isFalse();
            assertThat(check.mismatchColumns()).containsExactly("NAME");
        }
    }

    @Test
    void previewCheckHonoursTheSelectedRowBudget() throws SQLException {
        createOrders(5);

        TablePreviewCheck check = service.checkPreview(1L, "orders", 2);

        assertThat(check.sampledRows()).isEqualTo(2);
        assertThat(check.matchedRows()).isEqualTo(2);
    }

    @Test
    void previewCheckReportsExtraTargetRowsAsDifferencesNotMissingRows() throws SQLException {
        createOrders(2);
        try (Connection targetDb = DriverManager.getConnection(
                "jdbc:h2:mem:preview_target_extra;DB_CLOSE_DELAY=-1", "sa", "");
             Statement st = targetDb.createStatement()) {
            st.execute("CREATE TABLE orders (id BIGINT PRIMARY KEY, name VARCHAR(64))");
            st.execute("INSERT INTO orders (id, name) VALUES (1, 'order-1'),"
                    + " (2, 'order-2'), (3, 'extra')");
            when(dataSourceManager.getConnection(target)).thenReturn(targetDb);

            TablePreviewCheck check = service.checkPreview(1L, "orders");

            assertThat(check.status()).isEqualTo(TablePreviewCheck.Status.MISMATCH);
            assertThat(check.missingRows()).isZero();
            assertThat(check.mismatchedRows()).isEqualTo(1);
        }
    }

    @Test
    void previewCheckSkipsRowComparisonForAKeylessTable() throws SQLException {
        try (Statement st = connection.createStatement()) {
            st.execute("CREATE TABLE nokey (name VARCHAR(64))");
            st.execute("INSERT INTO nokey (name) VALUES ('a'), ('b')");
        }

        TablePreviewCheck check = service.checkPreview(1L, "nokey");

        assertThat(check.status()).isEqualTo(TablePreviewCheck.Status.SKIPPED);
        assertThat(check.detail()).isEqualTo("unordered");
        assertThat(check.sampledRows()).isZero();
    }

    @Test
    void previewCheckSkipsWhenNeitherSideHasRows() throws SQLException {
        createOrders(0);

        TablePreviewCheck check = service.checkPreview(1L, "orders");

        assertThat(check.status()).isEqualTo(TablePreviewCheck.Status.SKIPPED);
        assertThat(check.detail()).isEqualTo("no-rows");
    }

    @Test
    void usesTheMetadataSpellingOfTheTableSoAnUnquotedNameStillFindsIt() throws SQLException {
        createOrders(1);

        TablePreview preview = service.preview(1L, "orders", TablePreviewService.Side.SOURCE);

        assertThat(preview.table()).isEqualTo("ORDERS");
        assertThat(preview.rows()).hasSize(1);
    }

    @Test
    void refusesANameThatIsNotInTheMetadata() throws SQLException {
        createOrders(1);

        assertThatThrownBy(() -> service.preview(1L, "orders; DROP TABLE orders",
                TablePreviewService.Side.SOURCE))
                .isInstanceOf(IllegalStateException.class)
                .hasMessage("error.preview.table.unknown");
    }

    @Test
    void targetPreviewWithoutATargetConnectionIsRejectedWithAnI18nKey() {
        project.setTargetDbId(null);

        assertThatThrownBy(() -> service.preview(1L, "orders",
                TablePreviewService.Side.TARGET))
                .isInstanceOf(IllegalStateException.class)
                .hasMessage("error.project.target.required");
    }

    @Test
    void aCustomConnectionIsPreviewedThroughItsDeclaredFamilysReaderAndDialect() throws SQLException {
        // A CUSTOM connection carries GENERIC on its type; the factory and the schema folding
        // must use the family the user declared, or the preview reads with the generic reader
        // and an unfolded (lower-case) schema name that does not exist in the dictionary.
        createOrders(1);
        source.setType(DatabaseType.CUSTOM);
        source.setDialectFamily(DatabaseType.DialectFamily.ORACLE);
        source.setSchemaName("public");
        source.setCustomUrl("jdbc:h2:mem:table_preview");

        MetadataReader familyReader = mock(MetadataReader.class);
        when(familyReader.supports(DatabaseType.ORACLE)).thenReturn(true);
        when(familyReader.listTableNames(any(Connection.class), eq("PUBLIC")))
                .thenReturn(List.of("ORDERS"));
        when(familyReader.listViewNames(any(Connection.class), eq("PUBLIC")))
                .thenReturn(List.of());
        SqlDialect familyDialect = mock(SqlDialect.class);
        when(familyDialect.family()).thenReturn(DatabaseType.DialectFamily.ORACLE);
        when(familyDialect.explicitType()).thenReturn(null);
        when(familyDialect.withServerMajorVersion(null)).thenReturn(familyDialect);
        when(familyDialect.forProduct(any())).thenReturn(familyDialect);
        when(familyDialect.qualify("PUBLIC", "ORDERS"))
                .thenReturn("\"PUBLIC\".\"ORDERS\"");

        service = new TablePreviewService(projectRepository, databaseConfigRepository,
                dataSourceManager, new MetadataReaderFactory(List.of(familyReader)),
                new SqlDialectFactory(List.of(familyDialect), new GenericSqlDialect()),
                new ObjectMapper());

        TablePreview preview = service.preview(1L, "orders", TablePreviewService.Side.SOURCE);

        assertThat(preview.schema()).isEqualTo("PUBLIC");
        assertThat(preview.rows()).containsExactly(List.of("1", "order-1"));
        verify(familyReader).listTableNames(any(Connection.class), eq("PUBLIC"));
        verify(familyDialect).qualify("PUBLIC", "ORDERS");
    }

    /**
     * DB2 folds unquoted identifiers upper case exactly like Oracle. The reader already folds
     * the schema for its catalog lookup, but the preview SELECT is built by the dialect, which
     * quotes the schema verbatim — an unfolded lower-case name would address a case-sensitive
     * twin that DB2 does not have.
     */
    @Test
    void aDb2ConnectionFoldsItsSchemaBeforeQuotingThePreviewSql() throws SQLException {
        createOrders(1);
        source.setType(DatabaseType.CUSTOM);
        source.setDialectFamily(DatabaseType.DialectFamily.DB2);
        source.setSchemaName("public");
        source.setCustomUrl("jdbc:h2:mem:table_preview");

        MetadataReader familyReader = mock(MetadataReader.class);
        when(familyReader.supports(DatabaseType.DB2)).thenReturn(true);
        when(familyReader.listTableNames(any(Connection.class), eq("PUBLIC")))
                .thenReturn(List.of("ORDERS"));
        when(familyReader.listViewNames(any(Connection.class), eq("PUBLIC")))
                .thenReturn(List.of());
        SqlDialect familyDialect = mock(SqlDialect.class);
        when(familyDialect.family()).thenReturn(DatabaseType.DialectFamily.DB2);
        when(familyDialect.explicitType()).thenReturn(null);
        when(familyDialect.withServerMajorVersion(null)).thenReturn(familyDialect);
        when(familyDialect.forProduct(any())).thenReturn(familyDialect);
        when(familyDialect.qualify("PUBLIC", "ORDERS"))
                .thenReturn("\"PUBLIC\".\"ORDERS\"");

        service = new TablePreviewService(projectRepository, databaseConfigRepository,
                dataSourceManager, new MetadataReaderFactory(List.of(familyReader)),
                new SqlDialectFactory(List.of(familyDialect), new GenericSqlDialect()),
                new ObjectMapper());

        TablePreview preview = service.preview(1L, "orders", TablePreviewService.Side.SOURCE);

        assertThat(preview.schema()).isEqualTo("PUBLIC");
        verify(familyDialect).qualify("PUBLIC", "ORDERS");
    }

    @Test
    void formatsNullBinaryAndLongCellsForTransport() throws SQLException {
        try (Statement st = connection.createStatement()) {
            st.execute("CREATE TABLE samples (id BIGINT, note CLOB, payload BLOB)");
        }
        try (PreparedStatement ps = connection.prepareStatement(
                "INSERT INTO samples (id, note, payload) VALUES (?, ?, ?)")) {
            ps.setLong(1, 1);
            ps.setString(2, null);
            ps.setBytes(3, new byte[]{1, 2});
            ps.addBatch();
            ps.setLong(1, 2);
            ps.setString(2, "a".repeat(600));
            ps.setBytes(3, new byte[0]);
            ps.addBatch();
            ps.executeBatch();
        }

        TablePreview preview = service.preview(1L, "samples",
                TablePreviewService.Side.SOURCE);

        assertThat(preview.rows().get(0)).containsExactly("1", null, "<binary 2 bytes>");
        assertThat(preview.rows().get(1).get(1)).hasSize(501).endsWith("…");
        assertThat(preview.rows().get(1).get(2)).isEqualTo("<binary 0 bytes>");
    }

    @Test
    void elapsedTimeCoversTheQueryNotOnlyTheLookups() throws Exception {
        // The modal shows this figure as how long the preview took. Measuring it before the
        // SELECT runs reports ~0 ms for every table, however slow the read itself is.
        Connection slow = mock(Connection.class);
        PreparedStatement ps = mock(PreparedStatement.class);
        ResultSet rs = mock(ResultSet.class);
        ResultSetMetaData md = mock(ResultSetMetaData.class);
        when(slow.prepareStatement(any(String.class))).thenReturn(ps);
        when(ps.executeQuery()).thenAnswer(inv -> {
            Thread.sleep(250);
            return rs;
        });
        when(rs.getMetaData()).thenReturn(md);
        when(md.getColumnCount()).thenReturn(0);
        when(rs.next()).thenReturn(false);
        when(dataSourceManager.getConnection(source)).thenReturn(slow);

        source.setType(DatabaseType.CUSTOM);
        source.setDialectFamily(DatabaseType.DialectFamily.ORACLE);
        source.setCustomUrl("jdbc:h2:mem:table_preview");
        MetadataReader familyReader = mock(MetadataReader.class);
        when(familyReader.supports(DatabaseType.ORACLE)).thenReturn(true);
        when(familyReader.listTableNames(slow, "PUBLIC")).thenReturn(List.of("ORDERS"));
        when(familyReader.listViewNames(slow, "PUBLIC")).thenReturn(List.of());
        SqlDialect familyDialect = mock(SqlDialect.class);
        when(familyDialect.family()).thenReturn(DatabaseType.DialectFamily.ORACLE);
        when(familyDialect.explicitType()).thenReturn(null);
        when(familyDialect.withServerMajorVersion(null)).thenReturn(familyDialect);
        when(familyDialect.forProduct(any())).thenReturn(familyDialect);
        when(familyDialect.qualify("PUBLIC", "ORDERS")).thenReturn("\"PUBLIC\".\"ORDERS\"");
        service = new TablePreviewService(projectRepository, databaseConfigRepository,
                dataSourceManager, new MetadataReaderFactory(List.of(familyReader)),
                new SqlDialectFactory(List.of(familyDialect), new GenericSqlDialect()),
                new ObjectMapper());

        TablePreview preview = service.preview(1L, "orders", TablePreviewService.Side.SOURCE);

        assertThat(preview.elapsedMs()).isGreaterThanOrEqualTo(250);
    }

    @Test
    void previewsTheMappedTargetTableForTheTargetSide() throws SQLException {
        createOrders(1);
        try (Statement st = connection.createStatement()) {
            st.execute("CREATE TABLE orders_copy (id BIGINT PRIMARY KEY, name VARCHAR(64))");
            st.execute("INSERT INTO orders_copy VALUES (900, 'on-the-target')");
        }
        project.setSyncConfig("{\"tableNameMapping\":{\"orders\":\"orders_copy\"}}");

        TablePreview preview = service.preview(1L, "orders",
                TablePreviewService.Side.TARGET);

        assertThat(preview.side()).isEqualTo("target");
        assertThat(preview.connection()).isEqualTo("Target DB");
        assertThat(preview.table()).isEqualTo("ORDERS_COPY");
        assertThat(preview.rows()).containsExactly(List.of("900", "on-the-target"));
    }

    @Test
    void targetPreviewPrefersTheExactCaseTableWhenCaseVariantsExist() throws SQLException {
        try (Statement st = connection.createStatement()) {
            st.execute("CREATE TABLE \"orders\" (\"id\" BIGINT PRIMARY KEY,"
                    + " \"name\" VARCHAR(16))");
            st.execute("INSERT INTO \"orders\" VALUES (1, 'lower')");
            st.execute("CREATE TABLE \"ORDERS\" (\"ID\" BIGINT PRIMARY KEY,"
                    + " \"NAME\" VARCHAR(16))");
            st.execute("INSERT INTO \"ORDERS\" VALUES (2, 'upper')");
        }
        project.setSyncConfig("{\"targetIdentifierCase\":\"LOWER\"}");

        TablePreview preview = service.preview(1L, "ORDERS", TablePreviewService.Side.TARGET);

        assertThat(preview.table()).isEqualTo("orders");
        assertThat(preview.columns()).containsExactly("id", "name");
        assertThat(preview.rows()).containsExactly(List.of("1", "lower"));
    }

    @Test
    void rowCountComparesBothSidesAndReturnsTheirExactCounts() throws SQLException {
        createOrders(3);
        try (Statement st = connection.createStatement()) {
            st.execute("CREATE SCHEMA IF NOT EXISTS TARGET_SIDE");
            st.execute("CREATE TABLE TARGET_SIDE.ORDERS (id BIGINT PRIMARY KEY, name VARCHAR(64))");
            st.execute("INSERT INTO TARGET_SIDE.ORDERS (id, name) VALUES (1, 'order-1')");
        }
        target.setSchemaName("TARGET_SIDE");

        TableRowCount counts = service.rowCount(1L, "orders");

        assertThat(counts.source().status()).isEqualTo(TableRowCount.Status.OK);
        assertThat(counts.source().count()).isEqualTo(3L);
        assertThat(counts.target().status()).isEqualTo(TableRowCount.Status.OK);
        assertThat(counts.target().count()).isEqualTo(1L);
    }

    @Test
    void estimatedRowCountMarksBothSidesAsApproximate() throws SQLException {
        createOrders(3);
        try (Statement st = connection.createStatement()) {
            st.execute("CREATE SCHEMA IF NOT EXISTS TARGET_SIDE");
            st.execute("CREATE TABLE TARGET_SIDE.ORDERS (id BIGINT PRIMARY KEY, name VARCHAR(64))");
            st.execute("INSERT INTO TARGET_SIDE.ORDERS (id, name) VALUES (1, 'order-1')");
        }
        target.setSchemaName("TARGET_SIDE");

        TableRowCount counts = service.rowCount(1L, "orders", false);

        assertThat(counts.source().status()).isEqualTo(TableRowCount.Status.OK);
        assertThat(counts.source().approximate()).isTrue();
        assertThat(counts.target().status()).isEqualTo(TableRowCount.Status.OK);
        assertThat(counts.target().approximate()).isTrue();
    }

    @Test
    void rowCountReportsAMissingTargetTableWithoutFailingTheSourceSide() throws SQLException {
        createOrders(2);
        try (Statement st = connection.createStatement()) {
            st.execute("CREATE SCHEMA IF NOT EXISTS EMPTY_TARGET");
        }
        target.setSchemaName("EMPTY_TARGET");

        TableRowCount counts = service.rowCount(1L, "orders");

        assertThat(counts.source().status()).isEqualTo(TableRowCount.Status.OK);
        assertThat(counts.source().count()).isEqualTo(2L);
        assertThat(counts.target().status()).isEqualTo(TableRowCount.Status.MISSING_TABLE);
        assertThat(counts.target().count()).isNull();
    }

    @Test
    void rowCountCountsTheMappedTargetTableRatherThanTheSourceName() throws SQLException {
        createOrders(2);
        try (Statement st = connection.createStatement()) {
            st.execute("CREATE TABLE orders_copy (id BIGINT PRIMARY KEY, name VARCHAR(64))");
            st.execute("INSERT INTO orders_copy VALUES (1, 'a'), (2, 'b')");
        }
        project.setSyncConfig("{\"tableNameMapping\":{\"orders\":\"orders_copy\"}}");

        TableRowCount counts = service.rowCount(1L, "orders");

        assertThat(counts.source().count()).isEqualTo(2L);
        assertThat(counts.target().status()).isEqualTo(TableRowCount.Status.OK);
        assertThat(counts.target().count()).isEqualTo(2L);
    }

    @Test
    void anAlreadyCancelledRowCountJobDoesNotOpenEitherConnection() {
        RowCountControl control = new RowCountControl();
        control.cancel();

        TableRowCount counts = service.rowCount(1L, "orders", true, 60, control);

        assertThat(counts.source().status()).isEqualTo(TableRowCount.Status.ERROR);
        assertThat(counts.target().status()).isEqualTo(TableRowCount.Status.ERROR);
    }

    @Test
    void rowCountMapsAStatementTimeoutToTheTimeoutStatus() throws SQLException {
        createOrders(1);
        Connection slow = mock(Connection.class);
        PreparedStatement ps = mock(PreparedStatement.class);
        when(slow.prepareStatement(any(String.class))).thenReturn(ps);
        when(ps.executeQuery()).thenThrow(new SQLTimeoutException("timed out"));
        when(dataSourceManager.getConnection(source)).thenReturn(slow);

        source.setType(DatabaseType.CUSTOM);
        source.setDialectFamily(DatabaseType.DialectFamily.ORACLE);
        source.setCustomUrl("jdbc:h2:mem:table_preview");
        MetadataReader familyReader = mock(MetadataReader.class);
        when(familyReader.supports(DatabaseType.ORACLE)).thenReturn(true);
        when(familyReader.listTableNames(slow, "PUBLIC")).thenReturn(List.of("ORDERS"));
        when(familyReader.listViewNames(slow, "PUBLIC")).thenReturn(List.of());
        SqlDialect familyDialect = mock(SqlDialect.class);
        when(familyDialect.family()).thenReturn(DatabaseType.DialectFamily.ORACLE);
        when(familyDialect.explicitType()).thenReturn(null);
        when(familyDialect.withServerMajorVersion(null)).thenReturn(familyDialect);
        when(familyDialect.forProduct(any())).thenReturn(familyDialect);
        when(familyDialect.qualify("PUBLIC", "ORDERS")).thenReturn("\"PUBLIC\".\"ORDERS\"");
        service = new TablePreviewService(projectRepository, databaseConfigRepository,
                dataSourceManager, new MetadataReaderFactory(List.of(familyReader)),
                new SqlDialectFactory(List.of(familyDialect), new GenericSqlDialect()),
                new ObjectMapper());

        TableRowCount counts = service.rowCount(1L, "orders");

        assertThat(counts.source().status()).isEqualTo(TableRowCount.Status.TIMEOUT);
        assertThat(counts.source().count()).isNull();
        // A slow source must not hide the target count that did succeed.
        assertThat(counts.target().status()).isEqualTo(TableRowCount.Status.OK);
        assertThat(counts.target().count()).isEqualTo(1L);
    }

    @Test
    void aTdengineTextColumnIsPreviewedAsTextNotAsBytes() throws Exception {
        // The TDengine driver reports VARCHAR (and BINARY) as jdbcType 12 and answers
        // getObject with byte[], so a text column would otherwise render as
        // "<binary N bytes>" in the preview modal.
        source.setType(DatabaseType.TDENGINE);
        source.setSchemaName("iot");
        Connection conn = mock(Connection.class);
        PreparedStatement ps = mock(PreparedStatement.class);
        ResultSet rs = mock(ResultSet.class);
        ResultSetMetaData md = mock(ResultSetMetaData.class);
        when(conn.prepareStatement("SELECT * FROM `iot`.`EVENTS`")).thenReturn(ps);
        when(ps.executeQuery()).thenReturn(rs);
        when(rs.getMetaData()).thenReturn(md);
        when(md.getColumnCount()).thenReturn(1);
        when(md.getColumnLabel(1)).thenReturn("NOTE");
        when(md.getColumnType(1)).thenReturn(Types.VARCHAR);
        when(rs.next()).thenReturn(true, false);
        when(rs.getObject(1)).thenReturn("hello".getBytes());
        when(rs.getString(1)).thenReturn("hello");
        when(dataSourceManager.getConnection(source)).thenReturn(conn);

        MetadataReader tdengineReader = mock(MetadataReader.class);
        when(tdengineReader.supports(DatabaseType.TDENGINE)).thenReturn(true);
        when(tdengineReader.listTableNames(conn, "iot")).thenReturn(List.of("EVENTS"));
        when(tdengineReader.listViewNames(conn, "iot")).thenReturn(List.of());
        SqlDialect dialect = mock(SqlDialect.class);
        when(dialect.explicitType()).thenReturn(DatabaseType.TDENGINE);
        when(dialect.family()).thenReturn(DatabaseType.DialectFamily.GENERIC);
        when(dialect.withServerMajorVersion(null)).thenReturn(dialect);
        when(dialect.forProduct(any())).thenReturn(dialect);
        when(dialect.qualify("iot", "EVENTS")).thenReturn("`iot`.`EVENTS`");
        service = new TablePreviewService(projectRepository, databaseConfigRepository,
                dataSourceManager, new MetadataReaderFactory(List.of(tdengineReader)),
                new SqlDialectFactory(List.of(dialect), new GenericSqlDialect()),
                new ObjectMapper());

        TablePreview preview = service.preview(1L, "events", TablePreviewService.Side.SOURCE);

        assertThat(preview.rows()).containsExactly(List.of("hello"));
    }

    @Test
    void aMysqlTinyIntOneCellIsPreviewedAsItsNumberNotAsBoolean() throws Exception {
        // Connector/J reports MySQL TINYINT(1) as BIT and answers getObject with Boolean,
        // so a status column holding 5 would render as "true" in the preview — the user
        // cannot tell a correct target row from one the sync collapsed, and reads false
        // precision from the modal.
        source.setType(DatabaseType.MYSQL);
        source.setSchemaName("shop");
        Connection conn = mock(Connection.class);
        PreparedStatement ps = mock(PreparedStatement.class);
        ResultSet rs = mock(ResultSet.class);
        ResultSetMetaData md = mock(ResultSetMetaData.class);
        when(ps.executeQuery()).thenReturn(rs);
        when(rs.getMetaData()).thenReturn(md);
        when(md.getColumnCount()).thenReturn(1);
        when(md.getColumnLabel(1)).thenReturn("STATUS");
        when(md.getColumnType(1)).thenReturn(Types.BIT);
        when(rs.next()).thenReturn(true, false);
        when(rs.getObject(1)).thenReturn(Boolean.TRUE);
        when(rs.getInt(1)).thenReturn(5);
        when(dataSourceManager.getConnection(source)).thenReturn(conn);

        MetadataReader mysqlReader = mock(MetadataReader.class);
        when(mysqlReader.supports(DatabaseType.MYSQL)).thenReturn(true);
        when(mysqlReader.listTableNames(conn, "shop")).thenReturn(List.of("SHOP_ORDER"));
        when(mysqlReader.listViewNames(conn, "shop")).thenReturn(List.of());
        SqlDialect dialect = mock(SqlDialect.class);
        when(dialect.explicitType()).thenReturn(DatabaseType.MYSQL);
        when(dialect.family()).thenReturn(DatabaseType.DialectFamily.MYSQL);
        when(dialect.withServerMajorVersion(null)).thenReturn(dialect);
        when(dialect.forProduct(any())).thenReturn(dialect);
        when(dialect.qualify("shop", "SHOP_ORDER")).thenReturn("`shop`.`SHOP_ORDER`");
        com.qqmu.jync.dto.meta.TableMeta orderMeta =
                new com.qqmu.jync.dto.meta.TableMeta();
        orderMeta.setPrimaryKeys(List.of("ID"));
        when(mysqlReader.readTableKeys(conn, "shop", "SHOP_ORDER")).thenReturn(orderMeta);
        when(dialect.quoteIdentifier("ID")).thenReturn("`ID`");
        when(conn.prepareStatement("SELECT * FROM `shop`.`SHOP_ORDER` ORDER BY `ID`"))
                .thenReturn(ps);
        service = new TablePreviewService(projectRepository, databaseConfigRepository,
                dataSourceManager, new MetadataReaderFactory(List.of(mysqlReader)),
                new SqlDialectFactory(List.of(dialect), new GenericSqlDialect()),
                new ObjectMapper());

        TablePreview preview = service.preview(1L, "shop_order",
                TablePreviewService.Side.SOURCE);

        assertThat(preview.rows()).containsExactly(List.of("5"));
    }
}
