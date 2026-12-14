package com.qqmu.jync.service.ai.support.tools;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.Mockito.mock;

import java.sql.Types;
import java.util.List;
import java.util.Map;

import org.junit.jupiter.api.Test;

import com.qqmu.jync.service.ai.support.ToolContext;
import com.qqmu.jync.service.auth.AccessGuard;
import com.qqmu.jync.service.converter.Db2Dialect;
import com.qqmu.jync.service.converter.GenericSqlDialect;
import com.qqmu.jync.service.converter.MySqlDialect;
import com.qqmu.jync.service.converter.OracleDialect;
import com.qqmu.jync.service.converter.PostgresqlDialect;
import com.qqmu.jync.service.converter.SqlDialectFactory;
import com.qqmu.jync.service.converter.SqlServerDialect;

import tools.jackson.databind.ObjectMapper;

/** The AI's type answer must be the sync engine's answer, not a second copy of the rules. */
class ExplainTypeMappingToolTest {

    private final ObjectMapper mapper = new ObjectMapper();
    private final ExplainTypeMappingTool tool = new ExplainTypeMappingTool(
            new SqlDialectFactory(List.of(new MySqlDialect(), new PostgresqlDialect(),
                    new OracleDialect(), new SqlServerDialect(), new Db2Dialect()),
                    new GenericSqlDialect()));
    private final ToolContext ctx = new ToolContext(mock(AccessGuard.class));

    private Map<?, ?> explain(String json) throws Exception {
        return (Map<?, ?>) tool.execute(mapper.readTree(json), ctx);
    }

    @Test
    void mysqlKeepsItsExactColumnTypeDeclaration() throws Exception {
        Map<?, ?> out = explain("{\"sourceType\":\"MYSQL\",\"targetType\":\"MYSQL\","
                + "\"typeName\":\"VARCHAR\",\"jdbcType\":12,\"size\":20,"
                + "\"declaration\":\"varchar(20)\"}");

        assertThat(out.get("sameFamily")).isEqualTo(true);
        assertThat(out.get("mappedType")).isEqualTo("varchar(20)");
        assertThat(out.get("preservedVerbatim")).isEqualTo(true);
    }

    @Test
    void mysqlTimestampLandsAsDatetime() throws Exception {
        Map<?, ?> out = explain("{\"sourceType\":\"MYSQL\",\"targetType\":\"MYSQL\","
                + "\"typeName\":\"TIMESTAMP\",\"jdbcType\":93,\"size\":19,"
                + "\"declaration\":\"timestamp\"}");

        assertThat(out.get("mappedType")).isEqualTo("DATETIME");
    }

    @Test
    void postgresTextNumericAndBitExceptionsAreReportedAsTheyAre() throws Exception {
        Map<?, ?> text = explain("{\"sourceType\":\"POSTGRESQL\",\"targetType\":\"POSTGRESQL\","
                + "\"typeName\":\"text\",\"jdbcType\":12,\"size\":2147483647}");
        assertThat(text.get("mappedType")).isEqualTo("TEXT");

        Map<?, ?> numeric = explain("{\"sourceType\":\"POSTGRESQL\","
                + "\"targetType\":\"POSTGRESQL\",\"typeName\":\"numeric\","
                + "\"jdbcType\":2,\"size\":0}");
        assertThat(numeric.get("mappedType")).isEqualTo("NUMERIC");

        // PostgreSQL rejects the integer bind image for a bit column, so it lands as the
        // integer the value already is instead of a preserved bit(n).
        Map<?, ?> bit = explain("{\"sourceType\":\"POSTGRESQL\",\"targetType\":\"POSTGRESQL\","
                + "\"typeName\":\"bit\",\"jdbcType\":-7,\"size\":4}");
        assertThat(bit.get("mappedType")).isEqualTo("SMALLINT");
    }

    @Test
    void dmKeepsItsNativeVarcharLength() throws Exception {
        Map<?, ?> out = explain("{\"sourceType\":\"DM\",\"targetType\":\"DM\","
                + "\"typeName\":\"VARCHAR\",\"jdbcType\":12,\"size\":2000}");

        assertThat(out.get("mappedType")).isEqualTo("VARCHAR(2000)");
    }

    @Test
    void db2KeepsFractionalSeconds() throws Exception {
        Map<?, ?> out = explain("{\"sourceType\":\"DB2\",\"targetType\":\"DB2\","
                + "\"typeName\":\"TIMESTAMP\",\"jdbcType\":93,\"size\":26,\"scale\":9}");

        assertThat(out.get("mappedType")).isEqualTo("TIMESTAMP(9)");
    }

    @Test
    void aCrossFamilyTargetStillGetsThePortableLanding() throws Exception {
        Map<?, ?> out = explain("{\"sourceType\":\"POSTGRESQL\",\"targetType\":\"MYSQL\","
                + "\"typeName\":\"text\",\"jdbcType\":12,\"size\":2147483647}");

        assertThat(out.get("sameFamily")).isEqualTo(false);
        assertThat(out.get("mappedType")).isEqualTo("LONGTEXT");
        assertThat(out.get("bindJdbcType")).isEqualTo(Types.VARCHAR);
    }
}
