package com.qqmu.jync.service.etl;

import static org.assertj.core.api.Assertions.assertThat;

import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.util.ArrayList;
import java.util.List;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import com.qqmu.jync.model.DatabaseConfig;
import com.qqmu.jync.model.DatabaseType;
import com.qqmu.jync.model.EtlTask;
import com.qqmu.jync.model.EtlWriteMode;
import com.qqmu.jync.service.converter.GenericSqlDialect;
import com.qqmu.jync.service.converter.SqlDialectFactory;

/**
 * Existing target columns with another type family receive only the narrow safe conversions,
 * and a value that still fails is reported with its target table, row, column and types.
 */
class EtlRunnerTypeConversionTest {

    private static final String SOURCE_URL =
            "jdbc:h2:mem:etl-conv-src-" + System.nanoTime() + ";DB_CLOSE_DELAY=-1";
    private static final String TARGET_URL =
            "jdbc:h2:mem:etl-conv-dst-" + System.nanoTime() + ";DB_CLOSE_DELAY=-1";

    private final MemoryCheckpoints checkpoints = new MemoryCheckpoints();
    private final EtlRunner runner = new EtlRunner(
            new SqlDialectFactory(List.of(), new GenericSqlDialect()), checkpoints);
    private final EtlConnectionProvider connections = config -> {
        String url = config.getId() == 1L ? SOURCE_URL : TARGET_URL;
        return DriverManager.getConnection(url, "sa", "");
    };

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
    void isoDateNumericTextAndZeroOneAreConvertedForExistingTargetColumns() throws SQLException {
        execute(SOURCE_URL, "CREATE TABLE src (id INT, birth VARCHAR(20), amount VARCHAR(20),"
                        + " active INT)",
                "INSERT INTO src VALUES (1, '2026-01-02', '123.50', 1)");
        execute(TARGET_URL, "CREATE TABLE dst (id INT, birth DATE, amount DECIMAL(10, 2),"
                + " active BOOLEAN)");

        EtlRunResult result = runner.run(task("SELECT id, birth, amount, active FROM src", "dst"),
                source, target, connections);

        assertThat(result.success()).as("run failed: %s", result.errorMessage()).isTrue();
        assertThat(rows()).containsExactly("1|2026-01-02|123.50|TRUE");
    }

    @Test
    void anInvalidDateFailsWithTableRowColumnValueAndTypes() throws SQLException {
        execute(SOURCE_URL, "CREATE TABLE src (id INT, birth VARCHAR(20))",
                "INSERT INTO src VALUES (1, '2026-01-02'), (2, '2026/01/03'),"
                        + " (3, '2026-01-04')");
        execute(TARGET_URL, "CREATE TABLE dst (id INT, birth DATE)");

        EtlRunResult result = runner.run(task("SELECT id, birth FROM src", "dst"),
                source, target, connections);

        assertThat(result.success()).isFalse();
        assertThat(result.failureSide()).isEqualTo(EtlRunResult.Side.TARGET);
        assertThat(result.errorMessage())
                .startsWith("error.etl.target.write:")
                .contains("表 dst", "第 2 行", "2026/01/03", "不是标准日期/时间格式")
                .containsIgnoringCase("birth")
                .containsIgnoringCase("DATE");
        assertThat(rows()).isEmpty();
    }

    @Test
    void anInvalidNumberNamesTheColumnAndRow() throws SQLException {
        execute(SOURCE_URL, "CREATE TABLE src (id INT, amount VARCHAR(20))",
                "INSERT INTO src VALUES (1, '12'), (2, 'abc')");
        execute(TARGET_URL, "CREATE TABLE dst (id INT, amount INT)");

        EtlRunResult result = runner.run(task("SELECT id, amount FROM src", "dst"),
                source, target, connections);

        assertThat(result.success()).isFalse();
        assertThat(result.errorMessage())
                .startsWith("error.etl.target.write:")
                .contains("表 dst", "第 2 行", "abc", "不是有效数字")
                .containsIgnoringCase("amount");
    }

    @Test
    void anUnconvertibleValueIsNotGuessedAndStillFails() throws SQLException {
        execute(SOURCE_URL, "CREATE TABLE src (id INT, active VARCHAR(5))",
                "INSERT INTO src VALUES (1, 'maybe')");
        execute(TARGET_URL, "CREATE TABLE dst (id INT, active BOOLEAN)");

        EtlRunResult result = runner.run(task("SELECT id, active FROM src", "dst"),
                source, target, connections);

        assertThat(result.success()).isFalse();
        assertThat(result.failureSide()).isEqualTo(EtlRunResult.Side.TARGET);
        assertThat(result.errorMessage()).containsIgnoringCase("active").contains("maybe")
                .contains("不是标准布尔值");
    }

    @Test
    void binarySourceIsNotCoercedIntoANumericTarget() throws SQLException {
        execute(SOURCE_URL, "CREATE TABLE src (id INT, payload VARBINARY(8))",
                "INSERT INTO src VALUES (1, X'0102')");
        execute(TARGET_URL, "CREATE TABLE dst (id INT, payload INT)");

        EtlRunResult result = runner.run(task("SELECT id, payload FROM src", "dst"),
                source, target, connections);

        assertThat(result.success()).isFalse();
        assertThat(rows()).isEmpty();
        assertThat(result.errorMessage()).containsIgnoringCase("payload");
    }

    @Test
    void numericValueOtherThanZeroOrOneCannotBecomeBoolean() throws SQLException {
        execute(SOURCE_URL, "CREATE TABLE src (id INT, active INT)",
                "INSERT INTO src VALUES (1, 5)");
        execute(TARGET_URL, "CREATE TABLE dst (id INT, active BOOLEAN)");

        EtlRunResult result = runner.run(task("SELECT id, active FROM src", "dst"),
                source, target, connections);

        assertThat(result.success()).isFalse();
        assertThat(result.errorMessage())
                .startsWith("error.etl.target.booleanNot01:")
                .containsIgnoringCase("active=5");
        assertThat(rows()).isEmpty();
    }

    @Test
    void englishLocaleLocalizesWriteFailureDetails() throws SQLException {
        execute(SOURCE_URL, "CREATE TABLE src (id INT, birth VARCHAR(20))",
                "INSERT INTO src VALUES (1, '2026/01/03')");
        execute(TARGET_URL, "CREATE TABLE dst (id INT, birth DATE)");
        org.springframework.context.support.ResourceBundleMessageSource messages =
                new org.springframework.context.support.ResourceBundleMessageSource();
        messages.setBasename("i18n/messages");
        messages.setDefaultEncoding("UTF-8");
        messages.setFallbackToSystemLocale(false);
        org.springframework.context.i18n.LocaleContextHolder.setLocale(java.util.Locale.ENGLISH);
        runner.messageSource = messages;
        try {
            EtlRunResult result = runner.run(task("SELECT id, birth FROM src", "dst"),
                    source, target, connections);
            assertThat(result.success()).isFalse();
            assertThat(result.errorMessage())
                    .contains("Table dst", "row 1", "not a standard date/time format")
                    .containsIgnoringCase("birth")
                    .doesNotContain("不是标准");
        } finally {
            runner.messageSource = null;
            org.springframework.context.i18n.LocaleContextHolder.resetLocaleContext();
        }
    }

    private static EtlTask task(String sql, String table) {
        EtlTask task = new EtlTask();
        task.setId(7L);
        task.setSourceSql(sql);
        task.setTargetTable(table);
        task.setWriteMode(EtlWriteMode.APPEND);
        return task;
    }

    private static DatabaseConfig config(Long id) {
        DatabaseConfig config = new DatabaseConfig();
        config.setId(id);
        config.setType(DatabaseType.H2);
        return config;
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

    private static List<String> rows() throws SQLException {
        List<String> values = new ArrayList<>();
        try (Connection c = DriverManager.getConnection(TARGET_URL, "sa", "");
             Statement s = c.createStatement();
             ResultSet rs = s.executeQuery("SELECT * FROM dst ORDER BY id")) {
            int columns = rs.getMetaData().getColumnCount();
            while (rs.next()) {
                StringBuilder row = new StringBuilder();
                for (int i = 1; i <= columns; i++) {
                    if (i > 1) {
                        row.append('|');
                    }
                    row.append(rs.getString(i));
                }
                values.add(row.toString());
            }
        }
        return values;
    }

    private static final class MemoryCheckpoints implements EtlCheckpointStore {
        private final java.util.Map<Long, EtlCheckpointValue> values = new java.util.HashMap<>();

        @Override
        public EtlCheckpointValue load(Long taskId) {
            return values.get(taskId);
        }

        @Override
        public void save(Long taskId, int jdbcType, String value) {
            values.put(taskId, new EtlCheckpointValue(jdbcType, value));
        }

        @Override
        public void clear(Long taskId) {
            values.remove(taskId);
        }
    }
}
