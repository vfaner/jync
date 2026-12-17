package com.qqmu.jync.service.converter;

import static java.sql.Types.*;
import static org.assertj.core.api.Assertions.assertThat;

import org.junit.jupiter.api.Test;

import com.qqmu.jync.dto.meta.ColumnMeta;
import com.qqmu.jync.model.DatabaseType;

/**
 * Same-family sync keeps the source product's own type spellings. The generic mapping exists
 * to make a type portable to a different product; applying it inside one product turns
 * {@code NUMBER} into {@code DECIMAL}, {@code MONEY} into {@code DECIMAL}, {@code VARCHAR}
 * into {@code NVARCHAR}, and so on, and structure sync then keeps "fixing" a column that was
 * never wrong.
 *
 * <p>The exceptions pinned here are deliberate: MySQL {@code ENUM}/{@code SET} need the value
 * list (not carried by the JDBC metadata), {@code BIT(n>1)} is the numeric value in an
 * integer, and the driver-private or physical types (SQL_VARIANT, geometry, ROWVERSION) keep
 * a writable portable landing. Oracle XMLTYPE keeps its native type because the reader now
 * carries it as text.
 */
class SameFamilyTypePreservationTest {

    private static ColumnMeta col(String typeName, int jdbcType, Integer size, Integer scale) {
        ColumnMeta c = new ColumnMeta();
        c.setName("c");
        c.setTypeName(typeName);
        c.setJdbcType(jdbcType);
        c.setSize(size);
        c.setDecimalDigits(scale);
        return c;
    }

    @Test
    void oracleKeepsItsOwnDictionaryEntries() {
        OracleDialect oracle = new OracleDialect();
        assertThat(oracle.mapType(col("NUMBER", NUMERIC, 10, 2), DatabaseType.ORACLE))
                .isEqualTo("NUMBER(10,2)");
        assertThat(oracle.mapType(col("NUMBER", NUMERIC, 10, null), DatabaseType.ORACLE))
                .isEqualTo("NUMBER(10)");
        assertThat(oracle.mapType(col("NUMBER", NUMERIC, null, -127), DatabaseType.ORACLE))
                .isEqualTo("NUMBER");
        assertThat(oracle.mapType(col("DATE", TIMESTAMP, 7, null), DatabaseType.ORACLE))
                .isEqualTo("DATE");
        assertThat(oracle.mapType(col("NCHAR", NCHAR, 10, null), DatabaseType.ORACLE))
                .isEqualTo("NCHAR(10)");
        assertThat(oracle.mapType(col("NVARCHAR2", NVARCHAR, 50, null), DatabaseType.ORACLE))
                .isEqualTo("NVARCHAR2(50)");
        assertThat(oracle.mapType(col("FLOAT", FLOAT, 0, null), DatabaseType.ORACLE))
                .isEqualTo("FLOAT");
        // FLOAT(p) is binary precision; dropping it widens the column to the 126-bit default.
        assertThat(oracle.mapType(col("FLOAT", FLOAT, 10, null), DatabaseType.ORACLE))
                .isEqualTo("FLOAT(10)");
        assertThat(oracle.mapType(col("TIMESTAMP", TIMESTAMP, 11, 6), DatabaseType.ORACLE))
                .isEqualTo("TIMESTAMP(6)");
        assertThat(oracle.mapType(col("TIMESTAMP WITH TIME ZONE",
                TIMESTAMP_WITH_TIMEZONE, 13, 6), DatabaseType.ORACLE))
                .isEqualTo("TIMESTAMP(6) WITH TIME ZONE");
        assertThat(oracle.mapType(col("TIMESTAMP WITH LOCAL TIME ZONE",
                TIMESTAMP, 11, 6), DatabaseType.ORACLE))
                .isEqualTo("TIMESTAMP(6) WITH LOCAL TIME ZONE");
        // XMLTYPE/INTERVAL keep the native column; their readers hand over text, which
        // Oracle accepts implicitly (INTERVAL conversion verified on a live instance).
        assertThat(oracle.mapType(col("XMLTYPE", OTHER, 0, null), DatabaseType.ORACLE))
                .isEqualTo("XMLTYPE");
        assertThat(oracle.mapType(col("ROWID", ROWID, 0, null), DatabaseType.ORACLE))
                .isEqualTo("VARCHAR2(40 CHAR)");
        assertThat(oracle.mapType(col("INTERVAL DAY TO SECOND", OTHER, 0, null),
                DatabaseType.ORACLE)).isEqualTo("INTERVAL DAY TO SECOND");
    }

    @Test
    void aDmTargetKeepsTheOracleTypesDm8SupportsAndConvertsOnlyDate() {
        // Verified against DM8: NUMBER/NCHAR/NVARCHAR2/FLOAT and the TIMESTAMP variants are
        // accepted and bind the same values. Oracle DATE still lands as TIMESTAMP because
        // DM's DATE is date-only (a 12:34:56 probe value came back as 00:00:00).
        SqlDialect dm = new OracleDialect().forProduct(DatabaseType.DM);
        assertThat(dm.mapType(col("NUMBER", NUMERIC, 10, 2), DatabaseType.ORACLE))
                .isEqualTo("NUMBER(10,2)");
        assertThat(dm.mapType(col("NUMBER", NUMERIC, null, -127), DatabaseType.ORACLE))
                .isEqualTo("NUMBER");
        // DM NCHAR counts BYTES (a 10-CJK string failed in a real DM8 probe), so Oracle's
        // character-semantics NCHAR lands on NVARCHAR, which DM measures in characters.
        assertThat(dm.mapType(col("NCHAR", NCHAR, 10, null), DatabaseType.ORACLE))
                .isEqualTo("NVARCHAR(10)");
        assertThat(dm.mapType(col("NVARCHAR2", NVARCHAR, 50, null), DatabaseType.ORACLE))
                .isEqualTo("NVARCHAR2(50)");
        assertThat(dm.mapType(col("FLOAT", FLOAT, 0, null), DatabaseType.ORACLE))
                .isEqualTo("FLOAT");
        // DM's FLOAT(p) unit was not probed; only the verified bare FLOAT is kept.
        assertThat(dm.mapType(col("FLOAT", FLOAT, 10, null), DatabaseType.ORACLE))
                .isEqualTo("FLOAT");
        assertThat(dm.mapType(col("TIMESTAMP", TIMESTAMP, 11, 6), DatabaseType.ORACLE))
                .isEqualTo("TIMESTAMP(6)");
        assertThat(dm.mapType(col("TIMESTAMP WITH TIME ZONE",
                TIMESTAMP_WITH_TIMEZONE, 13, 6), DatabaseType.ORACLE))
                .isEqualTo("TIMESTAMP(6) WITH TIME ZONE");
        assertThat(dm.mapType(col("TIMESTAMP WITH LOCAL TIME ZONE",
                TIMESTAMP, 11, 6), DatabaseType.ORACLE))
                .isEqualTo("TIMESTAMP(6) WITH LOCAL TIME ZONE");
        assertThat(dm.mapType(col("DATE", TIMESTAMP, 7, null), DatabaseType.ORACLE))
                .isEqualTo("TIMESTAMP");
        // A DM→DM DATE is already date-only and stays DATE.
        assertThat(dm.mapType(col("DATE", TIMESTAMP, 7, null), DatabaseType.DM))
                .isEqualTo("DATE");
        // DM's dictionary spells VARCHAR2 as VARCHAR; the portable mapping would turn a
        // VARCHAR(2000) into CLOB (which cannot carry a key) and a byte-semantics column
        // into a wider CHAR one.
        assertThat(dm.mapType(col("VARCHAR", VARCHAR, 2000, null), DatabaseType.DM))
                .isEqualTo("VARCHAR(2000)");
        ColumnMeta dmCharSemantics = col("VARCHAR", VARCHAR, 100, null);
        dmCharSemantics.setLengthSemantics("CHAR");
        assertThat(dm.mapType(dmCharSemantics, DatabaseType.DM))
                .isEqualTo("VARCHAR(100 CHAR)");
        // DM's native TIME / BIT / NVARCHAR are valid DM column types and were probed on DM8;
        // a DM→DM sync must keep them instead of landing on TIMESTAMP / NUMBER(1) / VARCHAR.
        assertThat(dm.mapType(col("TIME", TIME, 15, 0), DatabaseType.DM))
                .isEqualTo("TIME");
        assertThat(dm.mapType(col("BIT", BIT, 1, 0), DatabaseType.DM))
                .isEqualTo("BIT");
        assertThat(dm.mapType(col("NVARCHAR", VARCHAR, 50, null), DatabaseType.DM))
                .isEqualTo("NVARCHAR(50)");
        assertThat(dm.mapType(col("NVARCHAR", VARCHAR, null, null), DatabaseType.DM))
                .isEqualTo("NVARCHAR(2000)");
        // DM CHAR/NCHAR count BYTES and ignore a CHAR qualifier (probed: CHAR(10 CHAR)
        // still rejects ten CJK chars). Character-semantics sources must land as
        // VARCHAR(n CHAR) / NVARCHAR(n); only a DM source keeps native CHAR/NCHAR.
        ColumnMeta oracleChar = col("CHAR", CHAR, 10, null);
        oracleChar.setLengthSemantics("CHAR");
        assertThat(dm.mapType(oracleChar, DatabaseType.ORACLE))
                .isEqualTo("VARCHAR(10 CHAR)");
        assertThat(dm.mapType(col("CHAR", CHAR, 10, null), DatabaseType.ORACLE))
                .isEqualTo("VARCHAR(10 CHAR)");
        assertThat(dm.mapType(col("NCHAR", NCHAR, 10, null), DatabaseType.ORACLE))
                .isEqualTo("NVARCHAR(10)");
        assertThat(dm.mapType(col("CHAR", CHAR, 10, null), DatabaseType.DM))
                .isEqualTo("CHAR(10)");
        assertThat(dm.mapType(col("NCHAR", NCHAR, 10, null), DatabaseType.DM))
                .isEqualTo("NCHAR(10)");
        assertThat(dm.mapType(col("CHAR", CHAR, 10, null), DatabaseType.MYSQL))
                .isEqualTo("VARCHAR(10 CHAR)");
        assertThat(dm.mapType(col("NCHAR", NCHAR, 10, null), DatabaseType.MYSQL))
                .isEqualTo("VARCHAR(10 CHAR)");
        // INTERVAL stays portable (DM rejects a String bound to it); XMLTYPE is preserved
        // because the reader supplies text and DM accepts it on the write path. The
        // portable string rendering uses DM's own type name: VARCHAR2 would be accepted,
        // but DM's dictionary and tooling speak VARCHAR.
        assertThat(dm.mapType(col("INTERVAL DAY TO SECOND", OTHER, 0, null),
                DatabaseType.ORACLE)).isEqualTo("VARCHAR(64 CHAR)");
        assertThat(dm.mapType(col("XMLTYPE", OTHER, 0, null), DatabaseType.ORACLE))
                .isEqualTo("XMLTYPE");
        // YashanDB (probed on 23.4.7.100): NUMBER/FLOAT/DATE/TIMESTAMP variants bind
        // unchanged; NCHAR/NVARCHAR2 reject bound values (YAS-00218) and XMLTYPE cannot be
        // bound/selected (YAS-04401), so those three stay on the portable landing.
        SqlDialect yashan = new OracleDialect().forProduct(DatabaseType.YASHANDB);
        assertThat(yashan.mapType(col("NUMBER", NUMERIC, 10, 2), DatabaseType.ORACLE))
                .isEqualTo("NUMBER(10,2)");
        assertThat(yashan.mapType(col("DATE", TIMESTAMP, 7, null), DatabaseType.ORACLE))
                .isEqualTo("DATE");
        assertThat(yashan.mapType(col("TIMESTAMP", TIMESTAMP, 11, 6), DatabaseType.ORACLE))
                .isEqualTo("TIMESTAMP(6)");
        assertThat(yashan.mapType(col("NVARCHAR2", NVARCHAR, 50, null), DatabaseType.ORACLE))
                .isEqualTo("VARCHAR(50 CHAR)");
        assertThat(yashan.mapType(col("NCHAR", NCHAR, 10, null), DatabaseType.ORACLE))
                .isEqualTo("CHAR(10 CHAR)");
        assertThat(yashan.mapType(col("XMLTYPE", OTHER, 0, null), DatabaseType.ORACLE))
                .doesNotContain("XMLTYPE");
        // A native VARCHAR survives a Yashan→Yashan sync with its own length.
        assertThat(yashan.mapType(col("VARCHAR", VARCHAR, 2000, null), DatabaseType.YASHANDB))
                .isEqualTo("VARCHAR(2000)");
    }

    @Test
    void db2KeepsFractionalSecondsAndDecfloat() {
        Db2Dialect db2 = new Db2Dialect();
        // A bare TIMESTAMP stores 6 fractional digits; TIMESTAMP(9)/(12) columns were
        // silently rounded by the portable mapping.
        assertThat(db2.mapType(col("TIMESTAMP", TIMESTAMP, 26, 9), DatabaseType.DB2))
                .isEqualTo("TIMESTAMP(9)");
        assertThat(db2.mapType(col("TIMESTAMP", TIMESTAMP, 26, 6), DatabaseType.DB2))
                .isEqualTo("TIMESTAMP(6)");
        assertThat(db2.mapType(col("TIME", TIME, 8, 3), DatabaseType.DB2))
                .isEqualTo("TIME(3)");
        // DECFLOAT's portable DECIMAL landing has no fractional scale and truncated the
        // values; the native declaration keeps both precision variants.
        assertThat(db2.mapType(col("DECFLOAT", NUMERIC, 16, 0), DatabaseType.DB2))
                .isEqualTo("DECFLOAT(16)");
        assertThat(db2.mapType(col("DECFLOAT", NUMERIC, 34, 0), DatabaseType.DB2))
                .isEqualTo("DECFLOAT(34)");
        // A different product still gets the portable mapping.
        assertThat(db2.mapType(col("DECFLOAT", NUMERIC, 16, 0), DatabaseType.ORACLE))
                .containsIgnoringCase("DECIMAL");
    }

    @Test
    void sqlServerKeepsItsOwnDictionaryEntries() {
        SqlServerDialect ms = new SqlServerDialect();
        assertThat(ms.mapType(col("UNIQUEIDENTIFIER", CHAR, 36, null), DatabaseType.SQLSERVER))
                .isEqualTo("UNIQUEIDENTIFIER");
        assertThat(ms.mapType(col("MONEY", DECIMAL, 19, 4), DatabaseType.SQLSERVER))
                .isEqualTo("MONEY");
        assertThat(ms.mapType(col("SMALLMONEY", DECIMAL, 10, 4), DatabaseType.SQLSERVER))
                .isEqualTo("SMALLMONEY");
        assertThat(ms.mapType(col("DATETIME", TIMESTAMP, 23, 3), DatabaseType.SQLSERVER))
                .isEqualTo("DATETIME");
        assertThat(ms.mapType(col("SMALLDATETIME", TIMESTAMP, 19, 0), DatabaseType.SQLSERVER))
                .isEqualTo("SMALLDATETIME");
        assertThat(ms.mapType(col("DATETIME2", TIMESTAMP, 23, 3), DatabaseType.SQLSERVER))
                .isEqualTo("DATETIME2(3)");
        assertThat(ms.mapType(col("DATETIMEOFFSET", TIMESTAMP_WITH_TIMEZONE, 26, 3),
                DatabaseType.SQLSERVER)).isEqualTo("DATETIMEOFFSET(3)");
        assertThat(ms.mapType(col("TIME", TIME, 10, 3), DatabaseType.SQLSERVER))
                .isEqualTo("TIME(3)");
        assertThat(ms.mapType(col("VARCHAR", VARCHAR, 50, null), DatabaseType.SQLSERVER))
                .isEqualTo("VARCHAR(50)");
        assertThat(ms.mapType(col("VARCHAR", VARCHAR, 2147483647, null), DatabaseType.SQLSERVER))
                .isEqualTo("VARCHAR(MAX)");
        assertThat(ms.mapType(col("NVARCHAR", NVARCHAR, 50, null), DatabaseType.SQLSERVER))
                .isEqualTo("NVARCHAR(50)");
        assertThat(ms.mapType(col("CHAR", CHAR, 10, null), DatabaseType.SQLSERVER))
                .isEqualTo("CHAR(10)");
        assertThat(ms.mapType(col("NCHAR", NCHAR, 10, null), DatabaseType.SQLSERVER))
                .isEqualTo("NCHAR(10)");
        assertThat(ms.mapType(col("BINARY", BINARY, 16, null), DatabaseType.SQLSERVER))
                .isEqualTo("BINARY(16)");
        assertThat(ms.mapType(col("VARBINARY", VARBINARY, 16, null), DatabaseType.SQLSERVER))
                .isEqualTo("VARBINARY(16)");
        assertThat(ms.mapType(col("TEXT", LONGVARCHAR, 0, null), DatabaseType.SQLSERVER))
                .isEqualTo("TEXT");
        assertThat(ms.mapType(col("NTEXT", LONGNVARCHAR, 0, null), DatabaseType.SQLSERVER))
                .isEqualTo("NTEXT");
        assertThat(ms.mapType(col("IMAGE", LONGVARBINARY, 0, null), DatabaseType.SQLSERVER))
                .isEqualTo("IMAGE");
        // Deliberate portable landings: driver-private or non-writable types.
        assertThat(ms.mapType(col("XML", CLOB, 0, null), DatabaseType.SQLSERVER))
                .isEqualTo("NVARCHAR(MAX)");
        assertThat(ms.mapType(col("SQL_VARIANT", OTHER, 0, null), DatabaseType.SQLSERVER))
                .isEqualTo("NVARCHAR(MAX)");
        assertThat(ms.mapType(col("GEOGRAPHY", OTHER, 0, null), DatabaseType.SQLSERVER))
                .isEqualTo("VARBINARY(MAX)");
        assertThat(ms.mapType(col("ROWVERSION", BINARY, 8, null), DatabaseType.SQLSERVER))
                .isEqualTo("VARBINARY(8)");
    }

    @Test
    void mysqlKeepsItsExistingSameFamilyShapesAndPinsTheRemainingConversions() {
        MySqlDialect mysql = new MySqlDialect();
        assertThat(mysql.mapType(col("YEAR", DATE, 4, null), DatabaseType.MYSQL))
                .isEqualTo("YEAR");
        assertThat(mysql.mapType(col("JSON", LONGVARCHAR, 0, null), DatabaseType.MYSQL))
                .isEqualTo("JSON");
        assertThat(mysql.mapType(col("TEXT", LONGVARCHAR, 0, null), DatabaseType.MYSQL))
                .isEqualTo("TEXT");
        assertThat(mysql.mapType(col("DATETIME", TIMESTAMP, 23, 3), DatabaseType.MYSQL))
                .isEqualTo("DATETIME(3)");
        // The full COLUMN_TYPE declaration wins when the reader supplied it: it keeps
        // ENUM/SET labels, BIT widths, spatial types and the exact temporal precision.
        ColumnMeta enumColumn = col("ENUM", CHAR, 10, null);
        enumColumn.setTypeDeclaration("enum('red','green')");
        assertThat(mysql.mapType(enumColumn, DatabaseType.MYSQL))
                .isEqualTo("enum('red','green')");
        ColumnMeta setColumn = col("SET", CHAR, 20, null);
        setColumn.setTypeDeclaration("set('a','b','c')");
        assertThat(mysql.mapType(setColumn, DatabaseType.MYSQL))
                .isEqualTo("set('a','b','c')");
        ColumnMeta bitColumn = col("BIT", BIT, 8, null);
        bitColumn.setTypeDeclaration("bit(8)");
        assertThat(mysql.mapType(bitColumn, DatabaseType.MYSQL)).isEqualTo("bit(8)");
        ColumnMeta geoColumn = col("GEOMETRY", VARBINARY, 0, null);
        geoColumn.setTypeDeclaration("geometry");
        assertThat(mysql.mapType(geoColumn, DatabaseType.MYSQL)).isEqualTo("geometry");
        ColumnMeta datetime = col("DATETIME", TIMESTAMP, 23, null);
        datetime.setTypeDeclaration("datetime(3)");
        assertThat(mysql.mapType(datetime, DatabaseType.MYSQL)).isEqualTo("datetime(3)");
        // TIMESTAMP is UTC-backed. The reader returns its session wall clock as text, so a
        // same-family TIMESTAMP target would reinterpret that wall clock in the target
        // session zone. Keep the precision but land as DATETIME, as the fallback always did.
        ColumnMeta timestamp = col("TIMESTAMP", TIMESTAMP, 19, null);
        timestamp.setTypeDeclaration("timestamp(3)");
        assertThat(mysql.mapType(timestamp, DatabaseType.MYSQL)).isEqualTo("DATETIME(3)");
        ColumnMeta timestampNoFsp = col("TIMESTAMP", TIMESTAMP, 19, null);
        timestampNoFsp.setTypeDeclaration("timestamp");
        assertThat(mysql.mapType(timestampNoFsp, DatabaseType.MYSQL)).isEqualTo("DATETIME");
        // Without the declaration the JDBC-only fallback still cannot render ENUM/SET; BIT
        // lands numerically and geometry in a LONGBLOB.
        assertThat(mysql.mapType(col("ENUM", CHAR, 10, null), DatabaseType.MYSQL))
                .isEqualTo("VARCHAR(10)");
        assertThat(mysql.mapType(col("BIT", BIT, 8, null), DatabaseType.MYSQL))
                .isEqualTo("SMALLINT");
        assertThat(mysql.mapType(col("GEOMETRY", VARBINARY, 0, null), DatabaseType.MYSQL))
                .isEqualTo("LONGBLOB");
        // Cross-family still degrades ENUM to text; the declaration is same-family only.
        assertThat(new PostgresqlDialect().mapType(enumColumn, DatabaseType.MYSQL))
                .isEqualTo("VARCHAR(10)");
    }

    @Test
    void crossFamilyStillUsesThePortableMapping() {
        assertThat(new MySqlDialect().mapType(col("NUMBER", NUMERIC, 10, 2), DatabaseType.ORACLE))
                .isEqualTo("DECIMAL(10,2)");
        assertThat(new MySqlDialect().mapType(col("MONEY", DECIMAL, 19, 4),
                DatabaseType.SQLSERVER)).isEqualTo("DECIMAL(19,4)");
        assertThat(new OracleDialect().mapType(col("DATETIME", TIMESTAMP, 23, 3),
                DatabaseType.SQLSERVER)).isEqualTo("TIMESTAMP");
    }
}
