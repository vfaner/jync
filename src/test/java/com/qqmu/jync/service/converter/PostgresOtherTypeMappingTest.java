package com.qqmu.jync.service.converter;

import static org.assertj.core.api.Assertions.assertThat;

import java.sql.Types;
import java.util.List;

import org.junit.jupiter.api.Test;

import com.qqmu.jync.dto.meta.ColumnMeta;
import com.qqmu.jync.model.DatabaseType;

/**
 * P2: PostgreSQL reports uuid/json/jsonb/xml/enums/arrays as Types.OTHER. A non-PG target must
 * receive portable types instead of a CREATE using names like "uuid" or "_int4".
 */
class PostgresOtherTypeMappingTest {

    private ColumnMeta other(String typeName) {
        ColumnMeta column = new ColumnMeta();
        column.setName("X");
        column.setJdbcType(Types.OTHER);
        column.setTypeName(typeName);
        column.setSize(0);
        return column;
    }

    private ColumnMeta array(String typeName) {
        ColumnMeta column = new ColumnMeta();
        column.setName("X");
        column.setJdbcType(Types.ARRAY);
        column.setTypeName(typeName);
        column.setSize(0);
        return column;
    }

    @Test
    void pgArraysNeverEmitTheInternalUnderScoreTypeName() {
        // Types.ARRAY used to fall through mapType unhandled, emitting the raw internal
        // name "_int4"/"_text" — legal nowhere except a PG-family target by accident, and
        // even there array VALUES arrive as text. Every target must build a text LOB.
        String generic = new GenericSqlDialect().mapType(array("_int4"),
                DatabaseType.POSTGRESQL);
        String mysql = new MySqlDialect().mapType(array("_text"), DatabaseType.POSTGRESQL);
        String pg = new PostgresDialect().mapType(array("_int4"), DatabaseType.POSTGRESQL);
        for (String ddl : List.of(generic, mysql, pg)) {
            assertThat(ddl).doesNotContain("_int4").doesNotContain("_text");
            assertThat(ddl.toUpperCase()).containsAnyOf("CLOB", "TEXT", "LONGTEXT");
        }
    }

    @Test
    void uuidMapsToVarcharOnAGenericTarget() {
        String mapped = new GenericSqlDialect().mapType(other("uuid"),
                DatabaseType.POSTGRESQL);
        assertThat(mapped.toUpperCase()).contains("VARCHAR").contains("36");
    }

    @Test
    void uuidStaysNativeOnAPostgresqlTarget() {
        // The PostgreSQL preset's URL carries stringtype=unspecified, so the text Jync reads
        // a uuid as binds to a native uuid column. Keeping the source type also keeps keys,
        // joins and indexes in the source's own domain.
        assertThat(new PostgresqlDialect().mapType(other("uuid"), DatabaseType.POSTGRESQL))
                .isEqualTo("UUID");
    }

    @Test
    void jsonKeepsItsFlavorOnAPostgresqlTarget() {
        // Same-family PG→PG used to land both as TEXT, losing JSON operators/indexes and
        // the json vs jsonb distinction. The preset's URL carries stringtype=unspecified,
        // so the text Jync reads binds to either native column.
        assertThat(new PostgresqlDialect().mapType(other("json"), DatabaseType.POSTGRESQL))
                .isEqualTo("JSON");
        assertThat(new PostgresqlDialect().mapType(other("jsonb"), DatabaseType.POSTGRESQL))
                .isEqualTo("JSONB");
    }

    @Test
    void openGaussAlsoKeepsItsNativeJsonBecauseItsUrlIsVerified() {
        // openGauss has json/jsonb and its URL is forced to stringtype=unspecified (the
        // property verified for native uuid), so the text binds to either column.
        assertThat(new OpenGaussDialect().mapType(other("json"), DatabaseType.POSTGRESQL))
                .isEqualTo("JSON");
        assertThat(new OpenGaussDialect().mapType(other("jsonb"), DatabaseType.POSTGRESQL))
                .isEqualTo("JSONB");
    }

    @Test
    void kingbaseAlsoKeepsItsNativeJsonBecauseItsUrlIsVerified() {
        // Verified on KingbaseES V009R001 with the kingbase8 9.0.1 driver: json/jsonb
        // columns accept the text Jync reads with stringtype=unspecified.
        assertThat(new KingbaseDialect().mapType(other("json"), DatabaseType.POSTGRESQL))
                .isEqualTo("JSON");
        assertThat(new KingbaseDialect().mapType(other("jsonb"), DatabaseType.POSTGRESQL))
                .isEqualTo("JSONB");
    }

    @Test
    void gaussDbKeepsItsNativeJsonBecauseItsUrlIsVerified() {
        // Verified with the Huawei gaussdbjdbc 506.0.0.b058-jdk7 driver against a local
        // GaussDB: json/jsonb DDL and text binds work with stringtype=unspecified.
        assertThat(new GaussDbDialect().mapType(other("json"), DatabaseType.POSTGRESQL))
                .isEqualTo("JSON");
        assertThat(new GaussDbDialect().mapType(other("jsonb"), DatabaseType.POSTGRESQL))
                .isEqualTo("JSONB");
    }

    @Test
    void highGoKeepsItsNativeJsonBecauseItsUrlIsVerified() {
        // Verified on HighGo Database 6.0.1 with the com.highgo:HgdbJdbc 6.2.4 driver:
        // jsonb DDL and text binds work with stringtype=unspecified.
        assertThat(new HighGoDialect().mapType(other("json"), DatabaseType.POSTGRESQL))
                .isEqualTo("JSON");
        assertThat(new HighGoDialect().mapType(other("jsonb"), DatabaseType.POSTGRESQL))
                .isEqualTo("JSONB");
    }

    @Test
    void theSharedFamilyAndNonPostgresTargetsKeepThePortableJsonLanding() {
        // Vastbase supports JSON in the product, but its driver does not get
        // stringtype=unspecified yet (unverified), so a native column would reject the text
        // Jync reads. It keeps the family's TEXT landing, exactly like uuid. A MySQL target
        // has native JSON.
        assertThat(new PostgresDialect().mapType(other("json"), DatabaseType.POSTGRESQL))
                .isEqualTo("TEXT");
        assertThat(new MySqlDialect().mapType(other("jsonb"), DatabaseType.POSTGRESQL))
                .isEqualTo("JSON");
    }

    @Test
    void uuidKeepsThePortableTextLandingOnTheUnverifiedPostgresFamilyProducts() {
        // KingbaseES/HighGo/GaussDB/Vastbase share the family dialect and their URLs do not
        // get stringtype=unspecified (not verified against a real server); a native uuid
        // there would reject the text binds, so they keep varchar(36). openGauss is verified
        // and maps uuid natively — see the next test.
        assertThat(new PostgresDialect().mapType(other("uuid"), DatabaseType.POSTGRESQL))
                .isEqualTo("VARCHAR(36)");
        assertThat(new GaussDbDialect().mapType(other("uuid"), DatabaseType.POSTGRESQL))
                .isEqualTo("VARCHAR(36)");
    }

    @Test
    void uuidStaysNativeOnOpenGaussToo() {
        // Verified on openGauss 5.0.0 with the bundled 6.0.0-og driver: with
        // stringtype=unspecified the insert, the uuid-vs-text comparison and ON DUPLICATE KEY
        // UPDATE all succeed.
        assertThat(new OpenGaussDialect().mapType(other("uuid"), DatabaseType.POSTGRESQL))
                .isEqualTo("UUID");
    }

    @Test
    void thePostgresqlDialectOnlyClaimsThePostgresqlPreset() {
        assertThat(new PostgresqlDialect().explicitType()).isEqualTo(DatabaseType.POSTGRESQL);
        assertThat(new PostgresDialect().explicitType()).isNull();
    }

    @Test
    void jsonbMapsToClobOnAGenericTarget() {
        assertThat(new GenericSqlDialect().mapType(other("jsonb"),
                DatabaseType.POSTGRESQL)).isEqualTo("CLOB");
    }

    @Test
    void jsonMapsToNativeJsonOnMySql() {
        assertThat(new MySqlDialect().mapType(other("json"), DatabaseType.POSTGRESQL))
                .isEqualTo("JSON");
    }

    @Test
    void pgArraysAndXmlMoveAsTextOnMySql() {
        assertThat(new MySqlDialect().mapType(other("_int4"), DatabaseType.POSTGRESQL))
                .isEqualTo("LONGTEXT");
        assertThat(new MySqlDialect().mapType(other("xml"), DatabaseType.POSTGRESQL))
                .isEqualTo("LONGTEXT");
    }

    @Test
    void truncateDoesNotCarryCascade() {
        String sql = new PostgresDialect().getTruncateSql("public", "T");
        assertThat(sql).doesNotContain("CASCADE");
    }
}
