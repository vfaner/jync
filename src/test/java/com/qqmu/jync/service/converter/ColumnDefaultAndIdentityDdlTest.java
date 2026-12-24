package com.qqmu.jync.service.converter;

import static org.assertj.core.api.Assertions.assertThat;

import java.sql.Types;
import java.util.List;

import org.junit.jupiter.api.Test;

import com.qqmu.jync.dto.meta.ColumnMeta;
import com.qqmu.jync.dto.meta.TableMeta;
import com.qqmu.jync.model.DatabaseType;

/**
 * Column-feature rules that only fire on a specific target product:
 *
 * <ul>
 *   <li>T1: MySQL accepts AUTO_INCREMENT only on integer types; a DECIMAL/NUMBER identity
 *       from Oracle or SQL Server must be forced onto an integer band or CREATE fails with
 *       ER_WRONG_FIELD_SPEC (1063).</li>
 *   <li>T2: MySQL allows CURRENT_TIMESTAMP defaults only on TIMESTAMP/DATETIME; a DATE
 *       column carrying SYSDATE/GETDATE() must become an expression CURRENT_DATE default
 *       or CREATE fails with ER_INVALID_DEFAULT (1067).</li>
 *   <li>T3: MySQL's zero date ('0000-00-00') is not a date any other product accepts; on a
 *       temporal column the default is dropped rather than failing the whole CREATE.</li>
 *   <li>T5: a DATETIME2/DATETIMEOFFSET default on SQL Server must use SYSDATETIME() family
 *       functions; GETDATE() silently rounds the value to 1/300-second datetime precision.</li>
 * </ul>
 */
class ColumnDefaultAndIdentityDdlTest {

    private final MySqlDialect mysql = new MySqlDialect();
    private final OracleDialect oracle = new OracleDialect();
    private final PostgresDialect postgres = new PostgresDialect();
    private final SqlServerDialect sqlServer = new SqlServerDialect();
    private final HanaSqlDialect hana = new HanaSqlDialect();

    private ColumnMeta column(String name, int jdbcType, String typeName,
                              Integer size, Integer scale) {
        ColumnMeta c = new ColumnMeta();
        c.setName(name);
        c.setJdbcType(jdbcType);
        c.setTypeName(typeName);
        if (size != null) {
            c.setSize(size);
        }
        if (scale != null) {
            c.setDecimalDigits(scale);
        }
        return c;
    }

    // --- T1: decimal identity must become an integer AUTO_INCREMENT on MySQL -------------

    @Test
    void oracleNumberIdentityBecomesBigintAutoIncrementOnMySql() {
        ColumnMeta id = column("ID", Types.NUMERIC, "NUMBER", null, null);
        id.setAutoIncrement(true);

        String ddl = mysql.columnDefinition(id, DatabaseType.ORACLE);

        assertThat(ddl).startsWith("`ID` BIGINT AUTO_INCREMENT");
        assertThat(ddl).doesNotContain("DECIMAL").doesNotContain("NUMBER");
    }

    @Test
    void decimalIdentityLandsOnTheSmallestIntegerBandThatCoversItsPrecision() {
        ColumnMeta two = column("ID", Types.DECIMAL, "DECIMAL", 2, 0);
        two.setAutoIncrement(true);
        ColumnMeta four = column("ID", Types.DECIMAL, "DECIMAL", 4, 0);
        four.setAutoIncrement(true);
        ColumnMeta nine = column("ID", Types.DECIMAL, "DECIMAL", 9, 0);
        nine.setAutoIncrement(true);
        ColumnMeta eighteen = column("ID", Types.DECIMAL, "DECIMAL", 18, 0);
        eighteen.setAutoIncrement(true);

        assertThat(mysql.columnDefinition(two, DatabaseType.SQLSERVER)).contains("TINYINT");
        assertThat(mysql.columnDefinition(four, DatabaseType.SQLSERVER)).contains("SMALLINT");
        assertThat(mysql.columnDefinition(nine, DatabaseType.POSTGRESQL)).contains(" INT ");
        assertThat(mysql.columnDefinition(eighteen, DatabaseType.SQLSERVER)).contains("BIGINT");
    }

    @Test
    void aNonAutoIncrementDecimalStaysDecimal() {
        ColumnMeta amount = column("AMOUNT", Types.DECIMAL, "DECIMAL", 18, 2);

        assertThat(mysql.columnDefinition(amount, DatabaseType.ORACLE))
                .startsWith("`AMOUNT` DECIMAL(18,2)");
    }

    // T1 on PostgreSQL: the server rejects "identity column type must be smallint, integer,
    // or bigint", so a decimal identity is lifted onto SERIAL/BIGSERIAL by precision band.

    @Test
    void postgresLiftsDecimalIdentityOntoSerialOrBigserial() {
        ColumnMeta four = column("ID", Types.DECIMAL, "DECIMAL", 4, 0);
        four.setAutoIncrement(true);
        ColumnMeta eighteen = column("ID", Types.DECIMAL, "DECIMAL", 18, 2);
        eighteen.setAutoIncrement(true);

        String fourDdl = postgres.columnDefinition(four, DatabaseType.SQLSERVER);
        assertThat(fourDdl).contains("SERIAL").doesNotContain("BIGSERIAL")
                .doesNotContain("DECIMAL");
        assertThat(postgres.columnDefinition(eighteen, DatabaseType.SQLSERVER))
                .contains("BIGSERIAL");
    }

    @Test
    void postgresKeepsBigintIdentityAsBigserial() {
        ColumnMeta id = column("ID", Types.BIGINT, "BIGINT", null, null);
        id.setAutoIncrement(true);

        assertThat(postgres.columnDefinition(id, DatabaseType.MYSQL)).contains("BIGSERIAL");
    }

    // HANA documents identity columns on exact numeric types with scale zero; a positive
    // scale is not an identity type and is lifted onto an integer band.

    @Test
    void hanaDecimalIdentityWithPositiveScaleLandsOnAnIntegerBand() {
        ColumnMeta two = column("ID", Types.DECIMAL, "DECIMAL", 2, 2);
        two.setAutoIncrement(true);
        ColumnMeta eighteen = column("ID", Types.DECIMAL, "DECIMAL", 18, 2);
        eighteen.setAutoIncrement(true);

        assertThat(hana.columnDefinition(two, DatabaseType.POSTGRESQL))
                .contains("TINYINT GENERATED BY DEFAULT AS IDENTITY")
                .doesNotContain("DECIMAL");
        assertThat(hana.columnDefinition(eighteen, DatabaseType.POSTGRESQL))
                .contains("BIGINT GENERATED BY DEFAULT AS IDENTITY")
                .doesNotContain("DECIMAL");
    }

    @Test
    void hanaDecimalIdentityWithScaleZeroStaysDecimalPerTheDocumentedRule() {
        ColumnMeta id = column("ID", Types.DECIMAL, "DECIMAL", 18, 0);
        id.setAutoIncrement(true);

        assertThat(hana.columnDefinition(id, DatabaseType.POSTGRESQL))
                .contains("DECIMAL(18,0) GENERATED BY DEFAULT AS IDENTITY");
    }

    @Test
    void hanaNonAutoIncrementDecimalWithScaleStaysDecimal() {
        ColumnMeta amount = column("AMOUNT", Types.DECIMAL, "DECIMAL", 18, 2);

        assertThat(hana.columnDefinition(amount, DatabaseType.POSTGRESQL))
                .startsWith("\"AMOUNT\" DECIMAL(18,2)");
    }

    // --- T2: DATE + current-time default becomes (CURRENT_DATE) on MySQL -----------------

    @Test
    void oracleDateWithSysdateMapsToDatetimeSinceOracleDateCarriesTime() {
        // Oracle DATE includes hours/minutes/seconds, so the column itself becomes DATETIME(6)
        // and SYSDATE keeps its CURRENT_TIMESTAMP default: valid, with no precision lost.
        ColumnMeta d = column("D", Types.DATE, "DATE", null, null);
        d.setDefaultValue("SYSDATE");

        String ddl = mysql.columnDefinition(d, DatabaseType.ORACLE);

        assertThat(ddl).contains("DATETIME(6) DEFAULT CURRENT_TIMESTAMP(6)");
    }

    @Test
    void postgresDateWithCurrentTimestampDefaultBecomesExpressionCurrentDate() {
        ColumnMeta d = column("D", Types.DATE, "DATE", null, null);
        d.setDefaultValue("CURRENT_TIMESTAMP");

        String ddl = mysql.columnDefinition(d, DatabaseType.POSTGRESQL);

        assertThat(ddl).contains("DATE DEFAULT (CURRENT_DATE)");
        assertThat(ddl).doesNotContain("CURRENT_TIMESTAMP");
    }

    @Test
    void dateColumnWithGetdateDefaultBecomesAnExpressionCurrentDate() {
        ColumnMeta d = column("D", Types.DATE, "DATE", null, null);
        d.setDefaultValue("GETDATE()");

        String ddl = mysql.columnDefinition(d, DatabaseType.SQLSERVER);

        assertThat(ddl).contains("DATE DEFAULT (CURRENT_DATE)");
    }

    @Test
    void datetimeColumnKeepsTheCurrentTimestampDefault() {
        ColumnMeta ts = column("TS", Types.TIMESTAMP, "TIMESTAMP", null, null);
        ts.setDefaultValue("SYSDATE");

        String ddl = mysql.columnDefinition(ts, DatabaseType.ORACLE);

        assertThat(ddl).contains("DATETIME").contains("DEFAULT CURRENT_TIMESTAMP(6)");
    }

    @Test
    void oracleVarcharWithSysdateDefaultStaysVarcharWithoutDefaultOnMySql() {
        // Oracle permits VARCHAR2(20) DEFAULT SYSDATE (implicit conversion at insert time);
        // MySQL-family targets reject CURRENT_TIMESTAMP as a default on VARCHAR. The column
        // stays VARCHAR(20); dropping the default keeps CREATE TABLE valid.
        ColumnMeta cjsj = column("CJSJ", Types.VARCHAR, "VARCHAR2", 20, null);
        cjsj.setDefaultValue("SYSDATE");

        String ddl = mysql.columnDefinition(cjsj, DatabaseType.ORACLE);

        assertThat(ddl).contains("`CJSJ` VARCHAR(20)");
        assertThat(ddl).doesNotContain("DEFAULT").doesNotContain("CURRENT_TIMESTAMP");
    }

    @Test
    void nonTemporalCurrentTimeDefaultsAreDroppedOnPostgresAndSqlServer() {
        // Same source column, different non-MySQL target families: PostgreSQL rejects a
        // timestamp-typed default on VARCHAR, and SQL Server's implicit conversion would
        // produce a locale-dependent string. Cross-family copies drop the default uniformly.
        ColumnMeta cjsj = column("CJSJ", Types.VARCHAR, "VARCHAR2", 20, null);
        cjsj.setDefaultValue("SYSDATE");

        assertThat(postgres.columnDefinition(cjsj, DatabaseType.ORACLE))
                .contains("VARCHAR(20)").doesNotContain("DEFAULT", "CURRENT_TIMESTAMP");
        assertThat(sqlServer.columnDefinition(cjsj, DatabaseType.ORACLE))
                .doesNotContain("DEFAULT", "GETDATE");
    }

    @Test
    void sameFamilyOracleVarcharWithSysdateDefaultKeepsTheSourceExpression() {
        // Oracle-family copies keep SYSDATE rather than rewriting it to SYSTIMESTAMP, which
        // would change the string format and can overflow a VARCHAR2(20).
        ColumnMeta cjsj = column("CJSJ", Types.VARCHAR, "VARCHAR2", 20, null);
        cjsj.setDefaultValue("SYSDATE");

        String ddl = oracle.columnDefinition(cjsj, DatabaseType.ORACLE);

        assertThat(ddl).contains("DEFAULT SYSDATE").doesNotContain("SYSTIMESTAMP");
    }

    @Test
    void oracleNonTemporalColumnsWithSysdateDefaultDropTheDefaultOnMySql() {
        // The rule is based on the target column type, not the column name or a specific
        // Oracle type: NUMBER/CHAR/TEXT-like targets cannot take a current-time default.
        ColumnMeta number = column("N", Types.NUMERIC, "NUMBER", 10, 0);
        number.setDefaultValue("SYSDATE");
        ColumnMeta ch = column("C", Types.CHAR, "CHAR", 10, null);
        ch.setDefaultValue("SYSDATE");

        assertThat(mysql.columnDefinition(number, DatabaseType.ORACLE))
                .doesNotContain("DEFAULT").doesNotContain("CURRENT_TIMESTAMP");
        assertThat(mysql.columnDefinition(ch, DatabaseType.ORACLE))
                .doesNotContain("DEFAULT").doesNotContain("CURRENT_TIMESTAMP");
    }

    @Test
    void sqlServerParenthesizedAndUnicodeDefaultsSurviveOnOtherTargets() {
        // SQL Server metadata wraps defaults in parentheses and prefixes Unicode strings
        // with N. They are ordinary values/functions, not non-portable expressions.
        ColumnMeta text = column("NOTE", Types.VARCHAR, "NVARCHAR", 20, null);
        text.setDefaultValue("(N'abc')");
        ColumnMeta number = column("N", Types.INTEGER, "INT", 10, null);
        number.setDefaultValue("((0))");
        ColumnMeta ts = column("TS", Types.TIMESTAMP, "DATETIME", null, null);
        ts.setDefaultValue("((getdate()))");

        assertThat(mysql.columnDefinition(text, DatabaseType.SQLSERVER))
                .contains("DEFAULT 'abc'");
        assertThat(mysql.columnDefinition(number, DatabaseType.SQLSERVER))
                .contains("DEFAULT 0");
        assertThat(mysql.columnDefinition(ts, DatabaseType.SQLSERVER))
                .contains("DATETIME(6) DEFAULT CURRENT_TIMESTAMP(6)");
    }

    @Test
    void sqlServerSysdatetimeAndDb2CurrentTimestampBecomePortableDefaults() {
        ColumnMeta sqlServerTs = column("TS", Types.TIMESTAMP, "DATETIME2", null, null);
        sqlServerTs.setDefaultValue("(sysdatetime())");
        ColumnMeta db2Ts = column("TS", Types.TIMESTAMP, "TIMESTAMP", null, null);
        db2Ts.setDefaultValue("CURRENT TIMESTAMP");

        assertThat(mysql.columnDefinition(sqlServerTs, DatabaseType.SQLSERVER))
                .contains("DATETIME(6) DEFAULT CURRENT_TIMESTAMP(6)");
        assertThat(oracle.columnDefinition(sqlServerTs, DatabaseType.SQLSERVER))
                .contains("DEFAULT SYSTIMESTAMP");
        assertThat(mysql.columnDefinition(db2Ts, DatabaseType.DB2))
                .contains("DATETIME(6) DEFAULT CURRENT_TIMESTAMP(6)");
        assertThat(new Db2Dialect().renderDefaultValue(db2Ts)).isEqualTo("CURRENT TIMESTAMP");
    }

    @Test
    void db2NonTemporalColumnDropsCurrentTimestampDefaultCrossFamily() {
        // DB2 renders the timestamp function as "CURRENT TIMESTAMP"; the generic
        // non-temporal guard must still recognise that spelling and drop it on VARCHAR.
        ColumnMeta cjsj = column("CJSJ", Types.VARCHAR, "VARCHAR2", 20, null);
        cjsj.setDefaultValue("SYSDATE");

        String ddl = new Db2Dialect().columnDefinition(cjsj, DatabaseType.ORACLE);

        assertThat(ddl).contains("VARCHAR(20)").doesNotContain("DEFAULT", "CURRENT TIMESTAMP");
    }

    @Test
    void arithmeticExpressionsOnCurrentTimeFunctionsAreNotReducedToPlainNow() {
        // SYSDATE+1 / GETDATE()+1 carry extra semantics. They must be dropped rather than
        // silently becoming plain current-time defaults.
        ColumnMeta oracleDate = column("D", Types.DATE, "DATE", null, null);
        oracleDate.setDefaultValue("SYSDATE+1");
        ColumnMeta sqlServerTs = column("TS", Types.TIMESTAMP, "DATETIME", null, null);
        sqlServerTs.setDefaultValue("(getdate()+1)");

        assertThat(mysql.renderDefaultValue(oracleDate)).isNull();
        assertThat(mysql.renderDefaultValue(sqlServerTs)).isNull();
        assertThat(mysql.columnDefinition(oracleDate, DatabaseType.ORACLE))
                .doesNotContain("DEFAULT");
        assertThat(mysql.columnDefinition(sqlServerTs, DatabaseType.SQLSERVER))
                .doesNotContain("DEFAULT");
    }

    @Test
    void stringConcatenationDefaultsAreDroppedInsteadOfEmittedAsMalformedLiteral() {
        // SQL Server wraps expression defaults in parentheses: ('a' + 'b'). Unwrapping the
        // outer parentheses must not turn the expression into a fake single quote literal.
        ColumnMeta sqlServerText = column("NOTE", Types.VARCHAR, "VARCHAR", 20, null);
        sqlServerText.setDefaultValue("('a' + 'b')");
        ColumnMeta oracleText = column("NOTE", Types.VARCHAR, "VARCHAR2", 20, null);
        oracleText.setDefaultValue("('a' || 'b')");

        assertThat(mysql.columnDefinition(sqlServerText, DatabaseType.SQLSERVER))
                .doesNotContain("DEFAULT");
        assertThat(postgres.columnDefinition(oracleText, DatabaseType.ORACLE))
                .doesNotContain("DEFAULT");

        ColumnMeta castThenConcat = column("NOTE", Types.VARCHAR, "VARCHAR", 20, null);
        castThenConcat.setDefaultValue("('a'::text || 'b')");
        assertThat(postgres.columnDefinition(castThenConcat, DatabaseType.POSTGRESQL))
                .doesNotContain("DEFAULT");
    }

    @Test
    void backslashesInQuotedDefaultsAreEscapedForMysqlTargets() {
        // MySQL treats backslash as an escape inside string literals. A literal value a\b
        // must reach the target as 'a\\b' in SQL, not 'a\b' (where \b means backspace).
        ColumnMeta note = column("NOTE", Types.VARCHAR, "VARCHAR", 20, null);
        note.setDefaultValue("'a\\b'");

        String ddl = mysql.columnDefinition(note, DatabaseType.POSTGRESQL);

        assertThat(ddl).contains("DEFAULT 'a\\\\b'");
        assertThat(postgres.columnDefinition(note, DatabaseType.POSTGRESQL))
                .contains("DEFAULT 'a\\b'");
    }

    @Test
    void omittedDefaultNoticesMatchTheGeneratedDdl() {
        TableMeta table = new TableMeta();
        table.setName("T");
        ColumnMeta bad = column("CJSJ", Types.VARCHAR, "VARCHAR2", 20, null);
        bad.setDefaultValue("SYSDATE");
        ColumnMeta good = column("TS", Types.TIMESTAMP, "TIMESTAMP", null, null);
        good.setDefaultValue("SYSDATE");
        ColumnMeta literal = column("NOTE", Types.VARCHAR, "VARCHAR", 20, null);
        literal.setDefaultValue("(N'abc')");
        ColumnMeta expr = column("EXPR", Types.VARCHAR, "VARCHAR", 20, null);
        expr.setDefaultValue("('a' || 'b')");
        table.setColumns(List.of(bad, good, literal, expr));

        List<String> mysqlNotices = mysql.omittedDefaultNotices(table, DatabaseType.ORACLE, null);
        assertThat(mysqlNotices).hasSize(2);
        assertThat(mysqlNotices.get(0)).contains("CJSJ").contains("SYSDATE");
        assertThat(mysqlNotices.get(1)).contains("EXPR");
        assertThat(mysql.omittedDefaultNotices(table, DatabaseType.ORACLE, List.of("CJSJ")))
                .singleElement().asString().contains("CJSJ");
        // A temporal target keeps the timestamp default and no notice is produced for it.
        TableMeta tsOnly = new TableMeta();
        tsOnly.setName("TS_T");
        tsOnly.setColumns(List.of(good));
        assertThat(mysql.omittedDefaultNotices(tsOnly, DatabaseType.ORACLE, null)).isEmpty();
        // Oracle-family same-family copies keep SYSDATE instead of dropping it.
        assertThat(oracle.omittedDefaultNotices(table, DatabaseType.ORACLE,
                List.of("CJSJ"))).isEmpty();
    }

    @Test
    void timeColumnsDoNotReceiveTimestampFunctionDefaults() {
        // TIME is not a valid home for CURRENT_TIMESTAMP on strict targets; only
        // DATE/DATETIME/TIMESTAMP variants keep the current-time default.
        ColumnMeta time = column("T", Types.TIME, "TIME", null, null);
        time.setDefaultValue("SYSDATE");

        assertThat(postgres.columnDefinition(time, DatabaseType.ORACLE))
                .doesNotContain("DEFAULT", "CURRENT_TIMESTAMP");
        assertThat(sqlServer.columnDefinition(time, DatabaseType.ORACLE))
                .doesNotContain("DEFAULT", "GETDATE");
    }

    // --- T3: zero-date defaults ----------------------------------------------------------

    @Test
    void zeroDateDefaultOnATemporalColumnIsDroppedForNonMySqlTargets() {
        ColumnMeta d = column("D", Types.DATE, "DATE", null, null);
        d.setDefaultValue("'0000-00-00'");
        ColumnMeta ts = column("TS", Types.TIMESTAMP, "DATETIME", null, null);
        ts.setDefaultValue("'0000-00-00 00:00:00'");

        for (AbstractSqlDialect dialect : new AbstractSqlDialect[]{oracle, postgres, sqlServer}) {
            assertThat(dialect.columnDefinition(d, DatabaseType.MYSQL))
                    .as("zero date on %s", dialect.family())
                    .doesNotContain("DEFAULT");
            assertThat(dialect.columnDefinition(ts, DatabaseType.MYSQL))
                    .as("zero timestamp on %s", dialect.family())
                    .doesNotContain("0000-00-00");
        }
    }

    @Test
    void zeroDateStringOnAVarcharColumnIsKeptAsAnOrdinaryLiteral() {
        ColumnMeta note = column("NOTE", Types.VARCHAR, "VARCHAR", 20, null);
        note.setDefaultValue("'0000-00-00'");

        assertThat(postgres.columnDefinition(note, DatabaseType.MYSQL))
                .contains("DEFAULT '0000-00-00'");
    }

    @Test
    void zeroDateDefaultStaysOnAForMySqlTarget() {
        ColumnMeta d = column("D", Types.DATE, "DATE", null, null);
        d.setDefaultValue("'0000-00-00'");

        assertThat(mysql.columnDefinition(d, DatabaseType.MYSQL))
                .contains("DEFAULT '0000-00-00'");
    }

    // --- T5: DATETIME2 defaults need SYSDATETIME() on SQL Server -------------------------

    @Test
    void datetime2DefaultUsesSysdatetimeNotGetdate() {
        ColumnMeta ts = column("TS", Types.TIMESTAMP, "TIMESTAMP", null, null);
        ts.setDefaultValue("CURRENT_TIMESTAMP");

        String ddl = sqlServer.columnDefinition(ts, DatabaseType.ORACLE);

        assertThat(ddl).contains("DATETIME2").contains("DEFAULT SYSDATETIME()");
        assertThat(ddl).doesNotContain("GETDATE()");
    }

    @Test
    void datetimeoffsetDefaultUsesSysdatetimeoffset() {
        ColumnMeta ts = column("TS", Types.TIMESTAMP_WITH_TIMEZONE, "TIMESTAMPTZ", null, null);
        ts.setDefaultValue("CURRENT_TIMESTAMP");

        String ddl = sqlServer.columnDefinition(ts, DatabaseType.POSTGRESQL);

        assertThat(ddl).contains("DATETIMEOFFSET").contains("DEFAULT SYSDATETIMEOFFSET()");
    }

    @Test
    void aLiteralDatetime2DefaultIsNotReplacedBySysdatetime() {
        // Only the portable CURRENT_TIMESTAMP render may be upgraded to the DATETIME2-precision
        // function. A declared constant such as '1970-01-01 00:00:00' is not "now": replacing it
        // with SYSDATETIME() silently changes every row inserted without the column.
        ColumnMeta ts = column("TS", Types.TIMESTAMP, "DATETIME", null, null);
        ts.setDefaultValue("'1970-01-01 00:00:00'");

        String ddl = sqlServer.columnDefinition(ts, DatabaseType.MYSQL);

        assertThat(ddl).contains("DEFAULT '1970-01-01 00:00:00'");
        assertThat(ddl).doesNotContain("SYSDATETIME()");
    }

    @Test
    void aLiteralDatetimeoffsetDefaultIsNotReplacedBySysdatetimeoffset() {
        ColumnMeta ts = column("TS", Types.TIMESTAMP_WITH_TIMEZONE, "TIMESTAMPTZ", 6, null);
        ts.setDefaultValue("'1970-01-01 00:00:00'");

        String ddl = sqlServer.columnDefinition(ts, DatabaseType.POSTGRESQL);

        assertThat(ddl).contains("DEFAULT '1970-01-01 00:00:00'");
        assertThat(ddl).doesNotContain("SYSDATETIMEOFFSET()");
    }
}
