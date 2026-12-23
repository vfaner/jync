package com.qqmu.jync.service.etl;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.util.List;
import java.util.Optional;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import com.qqmu.jync.model.DatabaseConfig;
import com.qqmu.jync.model.DatabaseType;
import com.qqmu.jync.model.EtlTask;
import com.qqmu.jync.model.EtlWriteMode;
import com.qqmu.jync.service.DatabaseConfigService;
import com.qqmu.jync.service.auth.AccessGuard;
import com.qqmu.jync.service.connection.DataSourceManager;

/**
 * The precheck must answer "will this run fail?" by reading, never by writing.
 *
 * <p>It also has to agree with the runner: the wrapper, the identifier rule, the resume-key
 * lookup and the target-name qualification are shared, so a green precheck that the run then
 * rejects is a defect in this test, not an acceptable outcome.
 */
class EtlPrecheckServiceTest {

    private static final String SOURCE_URL =
            "jdbc:h2:mem:precheck-src-" + System.nanoTime() + ";DB_CLOSE_DELAY=-1";
    private static final String TARGET_URL =
            "jdbc:h2:mem:precheck-dst-" + System.nanoTime() + ";DB_CLOSE_DELAY=-1";

    private final DatabaseConfigService configService = mock(DatabaseConfigService.class);
    private final EtlPrecheckService service =
            new EtlPrecheckService(configService, mock(DataSourceManager.class));

    private final EtlConnectionProvider connections = config -> DriverManager.getConnection(
            config.getId() == null || config.getId() == 1L ? SOURCE_URL : TARGET_URL, "sa", "");

    private DatabaseConfig source;
    private DatabaseConfig target;

    @BeforeEach
    void setUp() throws SQLException {
        reset(SOURCE_URL);
        reset(TARGET_URL);
        source = config(1L);
        target = config(2L);
    }

    @Test
    void aValidSetupPassesAndListsTheResultColumns() throws SQLException {
        execute(SOURCE_URL, "CREATE TABLE src (id INT PRIMARY KEY, name VARCHAR(20))");
        execute(TARGET_URL, "CREATE TABLE dst (id INT, name VARCHAR(20))");

        EtlPrecheckResult result = service.check(form("SELECT id, name FROM src", "dst",
                EtlWriteMode.APPEND), source, target, connections);

        assertThat(result.passed()).isTrue();
        assertThat(result.columns()).extracting(EtlPrecheckResult.ColumnInfo::name)
                .containsExactly("ID", "NAME");
        assertThat(codes(result)).contains("etl.precheck.source.ok", "etl.precheck.target.ok");
        assertThat(codes(result)).doesNotContain("etl.precheck.target.typeMismatch");
        assertThat(result.checks()).extracting(EtlPrecheckResult.Check::level)
                .doesNotContain(EtlPrecheckResult.Level.ERROR);
    }

    @Test
    void aResultToTargetTypeMismatchIsWarnedWithTheColumnMapping() throws SQLException {
        execute(SOURCE_URL, "CREATE TABLE src (id INT, birth VARCHAR(20))");
        execute(TARGET_URL, "CREATE TABLE dst (id INT, birth DATE)");

        EtlPrecheckResult result = service.check(form("SELECT id, birth FROM src", "dst",
                EtlWriteMode.APPEND), source, target, connections);

        // The database may still accept matching literal values (or Jync may convert standard
        // ISO values), so this is a warning rather than a refused precheck.
        assertThat(result.passed()).isTrue();
        EtlPrecheckResult.Check warning = check(result, "etl.precheck.target.typeMismatch");
        assertThat(warning.level()).isEqualTo(EtlPrecheckResult.Level.WARN);
        assertThat(warning.detail()).containsIgnoringCase("birth").contains("->")
                .containsIgnoringCase("DATE");
    }

    @Test
    void aBrokenExtractionSqlIsReportedAsAnError() throws SQLException {
        execute(SOURCE_URL, "CREATE TABLE src (id INT)");

        EtlPrecheckResult result = service.check(form("SELECT nope FROM src", "dst",
                EtlWriteMode.APPEND), source, target, connections);

        assertThat(result.passed()).isFalse();
        EtlPrecheckResult.Check failure = check(result, "etl.precheck.source.error");
        assertThat(failure.level()).isEqualTo(EtlPrecheckResult.Level.ERROR);
        assertThat(failure.detail()).containsIgnoringCase("NOPE");
    }

    @Test
    void anExpressionWithoutAnAliasIsRejectedBeforeTheRun() throws SQLException {
        execute(SOURCE_URL, "CREATE TABLE src (id INT)");
        execute(TARGET_URL, "CREATE TABLE dst (id INT)");

        EtlPrecheckResult result = service.check(form("SELECT id + 1 FROM src", "dst",
                EtlWriteMode.APPEND), source, target, connections);

        assertThat(result.passed()).isFalse();
        assertThat(check(result, "etl.precheck.column.error").detail()).contains("ID");
    }

    /**
     * The runner refuses the run while reading the result metadata, because one label cannot
     * name two columns of the INSERT. The precheck reports the same condition up front.
     */
    @Test
    void aRepeatedResultColumnLabelIsAnError() throws SQLException {
        execute(SOURCE_URL, "CREATE TABLE src (id INT, name VARCHAR(20))");
        execute(TARGET_URL, "CREATE TABLE dst (id INT)");

        // Quoted, so the derived table H2 builds for the probe accepts it; the labels still
        // fold together once written unquoted.
        EtlPrecheckResult result = service.check(form("SELECT id, name AS \"Id\" FROM src", "dst",
                EtlWriteMode.APPEND), source, target, connections);

        assertThat(result.passed()).isFalse();
        EtlPrecheckResult.Check failure = check(result, "etl.precheck.column.duplicate");
        assertThat(failure.level()).isEqualTo(EtlPrecheckResult.Level.ERROR);
        assertThat(failure.detail()).isEqualToIgnoringCase("id");
    }

    @Test
    void aResumeKeyMissingFromTheResultIsAnError() throws SQLException {
        execute(SOURCE_URL, "CREATE TABLE src (id INT)");
        execute(TARGET_URL, "CREATE TABLE dst (id INT)");
        EtlTask form = form("SELECT id FROM src", "dst", EtlWriteMode.APPEND);
        form.setResumeKeyColumn("not_there");

        EtlPrecheckResult result = service.check(form, source, target, connections);

        assertThat(result.passed()).isFalse();
        assertThat(check(result, "etl.precheck.resume.error").detail()).isEqualTo("not_there");
    }

    @Test
    void aPresentResumeKeyIsReportedAsOk() throws SQLException {
        execute(SOURCE_URL, "CREATE TABLE src (id INT)");
        execute(TARGET_URL, "CREATE TABLE dst (id INT)");
        EtlTask form = form("SELECT id FROM src", "dst", EtlWriteMode.APPEND);
        form.setResumeKeyColumn("id");

        EtlPrecheckResult result = service.check(form, source, target, connections);

        assertThat(result.passed()).isTrue();
        assertThat(check(result, "etl.precheck.resume.ok").detail()).isEqualTo("id");
    }

    @Test
    void repeatedResumeKeysAreReportedBeforeTheRun() throws SQLException {
        execute(SOURCE_URL, "CREATE TABLE src (id INT)",
                "INSERT INTO src VALUES (1), (1), (2)");
        execute(TARGET_URL, "CREATE TABLE dst (id INT)");
        EtlTask form = form("SELECT id FROM src", "dst", EtlWriteMode.APPEND);
        form.setResumeKeyColumn("id");

        EtlPrecheckResult result = service.check(form, source, target, connections);

        assertThat(result.passed()).isFalse();
        EtlPrecheckResult.Check duplicate = check(result, "etl.precheck.resume.duplicate");
        assertThat(duplicate.level()).isEqualTo(EtlPrecheckResult.Level.ERROR);
        assertThat(duplicate.detail()).isEqualTo("id");
    }

    @Test
    void aUniqueResumeKeyPassesTheDuplicateScan() throws SQLException {
        execute(SOURCE_URL, "CREATE TABLE src (id INT)",
                "INSERT INTO src VALUES (1), (2), (3)");
        execute(TARGET_URL, "CREATE TABLE dst (id INT)");
        EtlTask form = form("SELECT id FROM src", "dst", EtlWriteMode.APPEND);
        form.setResumeKeyColumn("id");

        EtlPrecheckResult result = service.check(form, source, target, connections);

        assertThat(result.passed()).isTrue();
        assertThat(codes(result)).doesNotContain("etl.precheck.resume.duplicate");
    }

    @Test
    void anUnresumableModeIsNotScannedForDuplicateKeys() throws SQLException {
        execute(SOURCE_URL, "CREATE TABLE src (id INT)",
                "INSERT INTO src VALUES (1), (1), (2)");
        execute(TARGET_URL, "CREATE TABLE dst (id INT)");
        EtlTask form = form("SELECT id FROM src", "dst", EtlWriteMode.UPSERT);
        form.setResumeKeyColumn("id");
        form.setUpsertKeyColumns("id");

        EtlPrecheckResult result = service.check(form, source, target, connections);

        assertThat(codes(result)).doesNotContain("etl.precheck.resume.duplicate");
    }

    @Test
    void anUpsertKeyMissingFromTheResultIsAnError() throws SQLException {
        execute(SOURCE_URL, "CREATE TABLE src (id INT)");
        execute(TARGET_URL, "CREATE TABLE dst (id INT)");
        EtlTask form = form("SELECT id FROM src", "dst", EtlWriteMode.UPSERT);
        form.setUpsertKeyColumns("id, tenant");

        EtlPrecheckResult result = service.check(form, source, target, connections);

        assertThat(result.passed()).isFalse();
        assertThat(check(result, "etl.precheck.upsert.keys.missing").detail()).isEqualTo("tenant");
    }

    @Test
    void presentUpsertKeysAreReportedAsOk() throws SQLException {
        execute(SOURCE_URL, "CREATE TABLE src (id INT)");
        execute(TARGET_URL, "CREATE TABLE dst (id INT)");
        EtlTask form = form("SELECT id FROM src", "dst", EtlWriteMode.UPSERT);
        form.setUpsertKeyColumns("id");

        EtlPrecheckResult result = service.check(form, source, target, connections);

        assertThat(result.passed()).isTrue();
        assertThat(check(result, "etl.precheck.upsert.ok").detail()).isEqualTo("id");
    }

    @Test
    void anUpsertKeyCoveredByTheTargetPrimaryKeyIsReportedAsOk() throws SQLException {
        execute(SOURCE_URL, "CREATE TABLE src (id INT, name VARCHAR(20))");
        execute(TARGET_URL, "CREATE TABLE dst (id INT PRIMARY KEY, name VARCHAR(20))");
        EtlTask form = form("SELECT id, name FROM src", "dst", EtlWriteMode.UPSERT);
        form.setUpsertKeyColumns("id");

        EtlPrecheckResult result = service.check(form, source, target, connections);

        assertThat(result.passed()).isTrue();
        assertThat(check(result, "etl.precheck.upsert.unique.ok").detail()).isEqualTo("id");
        assertThat(codes(result)).doesNotContain("etl.precheck.upsert.unique.missing");
    }

    @Test
    void anUpsertKeyNotCoveredByTheTargetPrimaryKeyWarnsAndNamesBothSides() throws SQLException {
        execute(SOURCE_URL, "CREATE TABLE src (id INT)");
        execute(TARGET_URL,
                "CREATE TABLE dst (id INT, tenant INT, PRIMARY KEY (id, tenant))");
        EtlTask form = form("SELECT id FROM src", "dst", EtlWriteMode.UPSERT);
        form.setUpsertKeyColumns("id");

        EtlPrecheckResult result = service.check(form, source, target, connections);

        assertThat(result.passed()).isTrue();
        EtlPrecheckResult.Check warning = check(result, "etl.precheck.upsert.unique.missing");
        assertThat(warning.level()).isEqualTo(EtlPrecheckResult.Level.WARN);
        assertThat(warning.detail()).isEqualTo("id");
        EtlPrecheckResult.Check primaryKey = check(result, "etl.precheck.upsert.unique.pk");
        assertThat(primaryKey.level()).isEqualTo(EtlPrecheckResult.Level.WARN);
        assertThat(primaryKey.detail()).contains("ID").contains("TENANT");
    }

    /**
     * The upsert key must exist in the target too: the runner prunes result columns the
     * target lacks, and pruning a key would make every run insert another copy.
     */
    @Test
    void anUpsertKeyTheTargetLacksIsAnError() throws SQLException {
        execute(SOURCE_URL, "CREATE TABLE src (id INT, name VARCHAR(20))");
        execute(TARGET_URL, "CREATE TABLE dst (name VARCHAR(20))");
        EtlTask form = form("SELECT id, name FROM src", "dst", EtlWriteMode.UPSERT);
        form.setUpsertKeyColumns("id");

        EtlPrecheckResult result = service.check(form, source, target, connections);

        assertThat(result.passed()).isFalse();
        assertThat(check(result, "etl.precheck.upsert.target.missing").detail()).isEqualTo("id");
    }

    @Test
    void aGeneratedUpsertKeyIsRejectedLikeTheRunnerDoes() throws SQLException {
        execute(SOURCE_URL, "CREATE TABLE src (id INT, name VARCHAR(20))");
        execute(TARGET_URL, "CREATE TABLE dst (id INT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,"
                + " name VARCHAR(20))");
        EtlTask form = form("SELECT id, name FROM src", "dst", EtlWriteMode.UPSERT);
        form.setUpsertKeyColumns("id");

        EtlPrecheckResult result = service.check(form, source, target, connections);

        assertThat(result.passed()).isFalse();
        assertThat(check(result, "etl.precheck.upsert.target.generated").detail())
                .isEqualToIgnoringCase("id");
    }

    @Test
    void aTargetWithOnlyGeneratedColumnsIsRejectedLikeTheRunnerDoes() throws SQLException {
        execute(SOURCE_URL, "CREATE TABLE src (id INT)");
        execute(TARGET_URL, "CREATE TABLE dst (id INT GENERATED ALWAYS AS IDENTITY PRIMARY KEY)");

        EtlPrecheckResult result = service.check(form("SELECT id FROM src", "dst",
                EtlWriteMode.APPEND), source, target, connections);

        assertThat(result.passed()).isFalse();
        EtlPrecheckResult.Check none = check(result, "etl.precheck.target.columns.none");
        assertThat(none.level()).isEqualTo(EtlPrecheckResult.Level.ERROR);
        assertThat(none.detail()).containsIgnoringCase("ID");
    }

    @Test
    void aMissingTargetTableIsReportedAsCreatedOnFirstRun() throws SQLException {
        execute(SOURCE_URL, "CREATE TABLE src (id INT)");

        EtlPrecheckResult result = service.check(form("SELECT id FROM src", "dst",
                EtlWriteMode.OVERWRITE), source, target, connections);

        assertThat(result.passed()).isTrue();
        assertThat(check(result, "etl.precheck.target.missing").detail()).isEqualTo("dst");
        assertThat(codes(result)).doesNotContain("etl.precheck.target.columns.error");
    }

    /**
     * The runner writes the intersection of the result and the existing target, so a column
     * the target lacks is not a failure — but the operator must see which ones will be lost.
     */
    @Test
    void aTargetMissingAResultColumnWarnsThatItWillBeSkipped() throws SQLException {
        execute(SOURCE_URL, "CREATE TABLE src (id INT, name VARCHAR(20))");
        execute(TARGET_URL, "CREATE TABLE dst (id INT)");

        EtlPrecheckResult result = service.check(form("SELECT id, name FROM src", "dst",
                EtlWriteMode.APPEND), source, target, connections);

        assertThat(result.passed()).isTrue();
        EtlPrecheckResult.Check warning = check(result, "etl.precheck.target.columns.skipped");
        assertThat(warning.level()).isEqualTo(EtlPrecheckResult.Level.WARN);
        assertThat(warning.detail()).containsIgnoringCase("NAME");
    }

    /** Writing nothing is not a usable run; no shared column fails the precheck. */
    @Test
    void aTargetSharingNoResultColumnIsAnError() throws SQLException {
        execute(SOURCE_URL, "CREATE TABLE src (id INT, name VARCHAR(20))");
        execute(TARGET_URL, "CREATE TABLE dst (other INT)");

        EtlPrecheckResult result = service.check(form("SELECT id, name FROM src", "dst",
                EtlWriteMode.APPEND), source, target, connections);

        assertThat(result.passed()).isFalse();
        EtlPrecheckResult.Check none = check(result, "etl.precheck.target.columns.none");
        assertThat(none.level()).isEqualTo(EtlPrecheckResult.Level.ERROR);
        assertThat(none.detail()).containsIgnoringCase("ID").containsIgnoringCase("NAME");
    }

    @Test
    void anExtraNotNullTargetColumnIsOnlyAWarning() throws SQLException {
        execute(SOURCE_URL, "CREATE TABLE src (id INT)");
        execute(TARGET_URL,
                "CREATE TABLE dst (id INT, tenant VARCHAR(10) NOT NULL)");

        EtlPrecheckResult result = service.check(form("SELECT id FROM src", "dst",
                EtlWriteMode.APPEND), source, target, connections);

        assertThat(result.passed()).isTrue();
        EtlPrecheckResult.Check warning = check(result, "etl.precheck.target.notNull");
        assertThat(warning.level()).isEqualTo(EtlPrecheckResult.Level.WARN);
        assertThat(warning.detail()).containsIgnoringCase("TENANT");
    }

    @Test
    void aRejectedRangeConditionIsAnErrorAndNothingIsDeleted() throws SQLException {
        execute(SOURCE_URL, "CREATE TABLE src (id INT)");
        execute(TARGET_URL, "CREATE TABLE dst (id INT)",
                "INSERT INTO dst VALUES (1), (2)");
        EtlTask form = form("SELECT id FROM src", "dst", EtlWriteMode.RANGE_OVERWRITE);
        form.setRangeCondition("no_such_column = 1");

        EtlPrecheckResult result = service.check(form, source, target, connections);

        assertThat(result.passed()).isFalse();
        assertThat(check(result, "etl.precheck.range.error").detail())
                .containsIgnoringCase("NO_SUCH_COLUMN");
        assertThat(rows()).hasSize(2);
    }

    @Test
    void anInvalidRangeConditionIsStillReportedWhenTheSourceQueryFails() throws SQLException {
        execute(TARGET_URL, "CREATE TABLE dst (id INT)");
        EtlTask form = form("SELECT id FROM missing_source_table", "dst",
                EtlWriteMode.RANGE_OVERWRITE);
        form.setRangeCondition("nope > 0");

        EtlPrecheckResult result = service.check(form, source, target, connections);

        assertThat(codes(result)).contains("etl.precheck.range.error");
    }

    @Test
    void aValidRangeConditionIsReportedAndNothingIsDeleted() throws SQLException {
        execute(SOURCE_URL, "CREATE TABLE src (id INT)");
        execute(TARGET_URL, "CREATE TABLE dst (id INT)",
                "INSERT INTO dst VALUES (1), (2)");
        EtlTask form = form("SELECT id FROM src", "dst", EtlWriteMode.RANGE_OVERWRITE);
        form.setRangeCondition("id > 0");

        EtlPrecheckResult result = service.check(form, source, target, connections);

        assertThat(result.passed()).isTrue();
        assertThat(codes(result)).contains("etl.precheck.range.ok");
        assertThat(rows()).hasSize(2);
    }

    @Test
    void aRangeConditionIsSkippedWhileTheTargetDoesNotExist() throws SQLException {
        execute(SOURCE_URL, "CREATE TABLE src (id INT)");
        EtlTask form = form("SELECT id FROM src", "dst", EtlWriteMode.RANGE_OVERWRITE);
        form.setRangeCondition("id > 0");

        EtlPrecheckResult result = service.check(form, source, target, connections);

        assertThat(result.passed()).isTrue();
        assertThat(codes(result)).contains("etl.precheck.range.skipped");
    }

    @Test
    void anUnreachableConnectionIsReportedInsteadOfThrowing() throws SQLException {
        EtlConnectionProvider dead = config -> {
            throw new SQLException("Connection refused");
        };

        EtlPrecheckResult result = service.check(form("SELECT 1", "dst",
                EtlWriteMode.APPEND), source, target, dead);

        assertThat(result.passed()).isFalse();
        assertThat(check(result, "etl.precheck.connection.error").detail())
                .containsIgnoringCase("refused");
    }

    @Test
    void aMissingTdengineTargetIsAnErrorNotAnAutoCreatedOne() throws SQLException {
        execute(SOURCE_URL, "CREATE TABLE src (id INT)");
        Connection targetConn = mock(Connection.class);
        Statement statement = mock(Statement.class);
        when(targetConn.createStatement()).thenReturn(statement);
        when(statement.executeQuery(anyString())).thenThrow(
                new SQLException("internal error 0x2603", "", 9731));
        EtlConnectionProvider mocked = config -> config.getId() != null && config.getId() == 1L
                ? DriverManager.getConnection(SOURCE_URL, "sa", "") : targetConn;
        DatabaseConfig tdengine = new DatabaseConfig();
        tdengine.setId(2L);
        tdengine.setType(DatabaseType.TDENGINE);

        EtlPrecheckResult result = service.check(
                form("SELECT id FROM src", "dst", EtlWriteMode.APPEND), source, tdengine, mocked);

        assertThat(result.passed()).isFalse();
        assertThat(check(result, "etl.precheck.target.missing.tdengine").level())
                .isEqualTo(EtlPrecheckResult.Level.ERROR);
    }

    /**
     * The precheck cannot execute DDL, so it cannot know whether the pre-SQL creates the
     * table. A non-blank pre-SQL makes a missing TDengine target a warning: the run itself
     * re-checks after the pre-SQL and fails there if nothing created the table.
     */
    @Test
    void aMissingTdengineTargetWithPreSqlIsOnlyAWarning() throws SQLException {
        execute(SOURCE_URL, "CREATE TABLE src (id INT)");
        Connection targetConn = mock(Connection.class);
        Statement statement = mock(Statement.class);
        when(targetConn.createStatement()).thenReturn(statement);
        when(statement.executeQuery(anyString())).thenThrow(
                new SQLException("internal error 0x2603", "", 9731));
        EtlConnectionProvider mocked = config -> config.getId() != null && config.getId() == 1L
                ? DriverManager.getConnection(SOURCE_URL, "sa", "") : targetConn;
        DatabaseConfig tdengine = new DatabaseConfig();
        tdengine.setId(2L);
        tdengine.setType(DatabaseType.TDENGINE);
        EtlTask task = form("SELECT id FROM src", "dst", EtlWriteMode.APPEND);
        task.setPreSql("CREATE TABLE dst (id INT)");

        EtlPrecheckResult result = service.check(task, source, tdengine, mocked);

        assertThat(result.passed()).isTrue();
        assertThat(check(result, "etl.precheck.target.missing.tdengine.presql").level())
                .isEqualTo(EtlPrecheckResult.Level.WARN);
    }

    @Test
    void aMissingIotdbTargetIsAnErrorNotAnAutoCreatedOne() throws SQLException {
        execute(SOURCE_URL, "CREATE TABLE src (id INT)");
        Connection targetConn = mock(Connection.class);
        Statement statement = mock(Statement.class);
        ResultSet vars = mock(ResultSet.class);
        when(vars.next()).thenReturn(true, false);
        when(vars.getString(1)).thenReturn("TimestampPrecision");
        when(vars.getString(2)).thenReturn("ms");
        when(targetConn.createStatement()).thenReturn(statement);
        when(statement.executeQuery(anyString())).thenAnswer(inv -> {
            if (inv.getArgument(0).toString().equals("SHOW VARIABLES")) {
                return vars;
            }
            throw new SQLException("Table 'etl.dst' does not exist.", null, 550);
        });
        EtlConnectionProvider mocked = config -> config.getId() != null && config.getId() == 1L
                ? DriverManager.getConnection(SOURCE_URL, "sa", "") : targetConn;
        DatabaseConfig iotdb = new DatabaseConfig();
        iotdb.setId(2L);
        iotdb.setType(DatabaseType.IOTDB);

        EtlPrecheckResult result = service.check(
                form("SELECT id FROM src", "dst", EtlWriteMode.APPEND), source, iotdb, mocked);

        assertThat(result.passed()).isFalse();
        assertThat(check(result, "etl.precheck.target.missing.iotdb").level())
                .isEqualTo(EtlPrecheckResult.Level.ERROR);
    }

    @Test
    void aMissingIotdbTargetWithPreSqlIsOnlyAWarning() throws SQLException {
        execute(SOURCE_URL, "CREATE TABLE src (id INT)");
        Connection targetConn = mock(Connection.class);
        Statement statement = mock(Statement.class);
        ResultSet vars = mock(ResultSet.class);
        when(vars.next()).thenReturn(true, false);
        when(vars.getString(1)).thenReturn("TimestampPrecision");
        when(vars.getString(2)).thenReturn("ms");
        when(targetConn.createStatement()).thenReturn(statement);
        when(statement.executeQuery(anyString())).thenAnswer(inv -> {
            if (inv.getArgument(0).toString().equals("SHOW VARIABLES")) {
                return vars;
            }
            throw new SQLException("Table 'etl.dst' does not exist.", null, 550);
        });
        EtlConnectionProvider mocked = config -> config.getId() != null && config.getId() == 1L
                ? DriverManager.getConnection(SOURCE_URL, "sa", "") : targetConn;
        DatabaseConfig iotdb = new DatabaseConfig();
        iotdb.setId(2L);
        iotdb.setType(DatabaseType.IOTDB);
        EtlTask task = form("SELECT id FROM src", "dst", EtlWriteMode.APPEND);
        task.setPreSql("CREATE TABLE dst (id INT)");

        EtlPrecheckResult result = service.check(task, source, iotdb, mocked);

        assertThat(result.passed()).isTrue();
        assertThat(check(result, "etl.precheck.target.missing.iotdb.presql").level())
                .isEqualTo(EtlPrecheckResult.Level.WARN);
    }

    @Test
    void aNonMillisecondIotdbTargetIsAnError() throws SQLException {
        execute(SOURCE_URL, "CREATE TABLE src (id INT)");
        Connection targetConn = mock(Connection.class);
        Statement statement = mock(Statement.class);
        ResultSet vars = mock(ResultSet.class);
        when(vars.next()).thenReturn(true, false);
        when(vars.getString(1)).thenReturn("TimestampPrecision");
        when(vars.getString(2)).thenReturn("us");
        when(targetConn.createStatement()).thenReturn(statement);
        when(statement.executeQuery(anyString())).thenReturn(vars);
        EtlConnectionProvider mocked = config -> config.getId() != null && config.getId() == 1L
                ? DriverManager.getConnection(SOURCE_URL, "sa", "") : targetConn;
        DatabaseConfig iotdb = new DatabaseConfig();
        iotdb.setId(2L);
        iotdb.setType(DatabaseType.IOTDB);

        EtlPrecheckResult result = service.check(
                form("SELECT id FROM src", "dst", EtlWriteMode.APPEND), source, iotdb, mocked);

        assertThat(result.passed()).isFalse();
        assertThat(check(result, "etl.precheck.iotdb.precision").level())
                .isEqualTo(EtlPrecheckResult.Level.ERROR);
    }

    @Test
    void aTdengineSuperTableTargetIsAnError() throws SQLException {
        execute(SOURCE_URL, "CREATE TABLE src (id INT)");
        Connection targetConn = mock(Connection.class);
        Statement statement = mock(Statement.class);
        ResultSet exists = mock(ResultSet.class);
        ResultSet stable = mock(ResultSet.class);
        when(stable.next()).thenReturn(true);
        when(targetConn.createStatement()).thenReturn(statement);
        when(statement.executeQuery(anyString())).thenAnswer(inv ->
                inv.getArgument(0).toString().contains("ins_stables") ? stable : exists);
        EtlConnectionProvider mocked = config -> config.getId() != null && config.getId() == 1L
                ? DriverManager.getConnection(SOURCE_URL, "sa", "") : targetConn;
        DatabaseConfig tdengine = new DatabaseConfig();
        tdengine.setId(2L);
        tdengine.setType(DatabaseType.TDENGINE);

        EtlPrecheckResult result = service.check(
                form("SELECT id FROM src", "dst", EtlWriteMode.APPEND), source, tdengine, mocked);

        assertThat(result.passed()).isFalse();
        assertThat(check(result, "etl.precheck.target.stable").level())
                .isEqualTo(EtlPrecheckResult.Level.ERROR);
    }

    // --- configuration validation (public entry point) ---------------------------------

    @Test
    void thePublicEntryRejectsTheSameConnectionOnBothSides() {
        stubConnections(1L, 1L);
        EtlTask form = form("SELECT 1", "dst", EtlWriteMode.APPEND);
        form.setSourceDbId(1L);
        form.setTargetDbId(1L);

        assertThatThrownBy(() -> service.check(form, AccessGuard.system()))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessage("error.etl.same.database");
    }

    @Test
    void thePublicEntryRejectsAnInvalidTargetTableName() {
        stubConnections(1L, 2L);
        EtlTask form = form("SELECT 1", "dst; DROP TABLE x", EtlWriteMode.APPEND);
        form.setSourceDbId(1L);
        form.setTargetDbId(2L);

        assertThatThrownBy(() -> service.check(form, AccessGuard.system()))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessage("error.etl.targetTable.invalid");
    }

    @Test
    void thePublicEntryRequiresARangeConditionForRangeOverwrite() {
        stubConnections(1L, 2L);
        EtlTask form = form("SELECT 1", "dst", EtlWriteMode.RANGE_OVERWRITE);
        form.setSourceDbId(1L);
        form.setTargetDbId(2L);

        assertThatThrownBy(() -> service.check(form, AccessGuard.system()))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessage("error.etl.range.required");
    }

    // --- helpers ------------------------------------------------------------------------

    private void stubConnections(Long sourceId, Long targetId) {
        when(configService.findById(sourceId)).thenReturn(Optional.of(config(sourceId)));
        when(configService.findById(targetId)).thenReturn(Optional.of(config(targetId)));
    }

    private static EtlTask form(String sql, String table, EtlWriteMode mode) {
        EtlTask task = new EtlTask();
        task.setId(7L);
        task.setSourceSql(sql);
        task.setTargetTable(table);
        task.setWriteMode(mode);
        return task;
    }

    private static DatabaseConfig config(Long id) {
        DatabaseConfig config = new DatabaseConfig();
        config.setId(id);
        config.setType(DatabaseType.H2);
        return config;
    }

    private static List<String> codes(EtlPrecheckResult result) {
        return result.checks().stream().map(EtlPrecheckResult.Check::code).toList();
    }

    private static EtlPrecheckResult.Check check(EtlPrecheckResult result, String code) {
        return result.checks().stream().filter(c -> code.equals(c.code())).findFirst()
                .orElseThrow(() -> new AssertionError("no check with code " + code
                        + " in " + codes(result)));
    }

    private static void reset(String url) throws SQLException {
        try (Connection c = DriverManager.getConnection(url, "sa", "");
             Statement s = c.createStatement()) {
            s.execute("DROP ALL OBJECTS");
        }
    }

    private static void execute(String url, String... statements) throws SQLException {
        try (Connection c = DriverManager.getConnection(url, "sa", "");
             Statement s = c.createStatement()) {
            for (String statement : statements) {
                s.execute(statement);
            }
        }
    }

    private static List<Integer> rows() throws SQLException {
        java.util.List<Integer> ids = new java.util.ArrayList<>();
        try (Connection c = DriverManager.getConnection(TARGET_URL, "sa", "");
             Statement s = c.createStatement();
             java.sql.ResultSet rs = s.executeQuery("SELECT id FROM dst ORDER BY id")) {
            while (rs.next()) {
                ids.add(rs.getInt(1));
            }
        }
        return ids;
    }
}
