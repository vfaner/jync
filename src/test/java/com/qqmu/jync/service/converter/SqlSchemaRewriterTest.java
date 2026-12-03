package com.qqmu.jync.service.converter;

import static org.assertj.core.api.Assertions.assertThat;

import org.junit.jupiter.api.Test;

/**
 * A view or routine body from the source dictionary names the source schema; the copied
 * tables live in the project's target schema. The rewrite must change exactly the schema
 * qualifier, in every product's quoting, and leave literals, comments and other schemas
 * alone.
 */
class SqlSchemaRewriterTest {

    @Test
    void rewritesTheSourceSchemaInABareQualifier() {
        assertThat(SqlSchemaRewriter.rewrite(
                "SELECT r.id FROM public.reg_record r", "public", "fee",
                new PostgresDialect()))
                .isEqualTo("SELECT r.id FROM \"fee\".reg_record r");
    }

    @Test
    void rewritesQuotedIdentifiersAndTheirInnerName() {
        assertThat(SqlSchemaRewriter.rewrite(
                "SELECT * FROM \"public\".\"reg_record\"", "public", "fee",
                new PostgresDialect()))
                .isEqualTo("SELECT * FROM \"fee\".\"reg_record\"");
        assertThat(SqlSchemaRewriter.rewrite(
                "SELECT * FROM `public`.`reg_record`", "public", "fee",
                new MySqlDialect()))
                .isEqualTo("SELECT * FROM `fee`.`reg_record`");
        assertThat(SqlSchemaRewriter.rewrite(
                "SELECT * FROM [public].[reg_record]", "public", "fee",
                new SqlServerDialect()))
                .isEqualTo("SELECT * FROM [fee].[reg_record]");
    }

    @Test
    void theReplacementUsesTheTargetProductsQuoting() {
        assertThat(SqlSchemaRewriter.rewrite(
                "SELECT * FROM public.t", "PUBLIC", "FEE", new OracleDialect()))
                .isEqualTo("SELECT * FROM \"FEE\".t");
    }

    @Test
    void literalsAndCommentsAreNotRewritten() {
        String body = "SELECT 'public.t', col -- public.t\nFROM public.t /* public.t */";
        assertThat(SqlSchemaRewriter.rewrite(body, "public", "fee", new PostgresDialect()))
                .isEqualTo("SELECT 'public.t', col -- public.t\nFROM \"fee\".t"
                        + " /* public.t */");
    }

    @Test
    void aDollarQuotedRoutineBodyIsCode() {
        String body = "AS $$ SELECT * FROM public.t WHERE x = 'public.t' $$";
        assertThat(SqlSchemaRewriter.rewrite(body, "public", "fee", new PostgresDialect()))
                .isEqualTo("AS $$ SELECT * FROM \"fee\".t WHERE x = 'public.t' $$");
    }

    @Test
    void aThreePartNameStillRewritesTheSchemaSegment() {
        assertThat(SqlSchemaRewriter.rewrite(
                "SELECT * FROM mydb.public.t", "public", "fee", new PostgresDialect(),
                false, true))
                .isEqualTo("SELECT * FROM mydb.\"fee\".t");
    }

    @Test
    void aSqlServerDatabaseQualifierIsRewrittenButADoubledSchemaIsNot() {
        assertThat(SqlSchemaRewriter.rewrite(
                "SELECT * FROM mydb.dbo.t", "dbo", "fee", new SqlServerDialect(), false, true))
                .isEqualTo("SELECT * FROM mydb.[fee].t");
        assertThat(SqlSchemaRewriter.rewrite(
                "SELECT dbo.dbo.id FROM dbo.t", "dbo", "fee", new SqlServerDialect(), false, true))
                .isEqualTo("SELECT [fee].dbo.id FROM [fee].t");
    }

    @Test
    void anOracleQQuoteEndsOnlyAtAClosingDelimiterFollowedByAQuote() {
        String body = "SELECT q'[a] public.t]' FROM public.t";
        assertThat(SqlSchemaRewriter.rewrite(body, "public", "fee", new OracleDialect()))
                .isEqualTo("SELECT q'[a] public.t]' FROM \"FEE\".t");
        String brace = "SELECT q'{a} public.t}' FROM public.t";
        assertThat(SqlSchemaRewriter.rewrite(brace, "public", "fee", new OracleDialect()))
                .isEqualTo("SELECT q'{a} public.t}' FROM \"FEE\".t");
    }

    @Test
    void otherSchemasAndTheSameSchemaAreLeftAlone() {
        assertThat(SqlSchemaRewriter.rewrite(
                "SELECT * FROM other.t", "public", "fee", new PostgresDialect()))
                .isEqualTo("SELECT * FROM other.t");
        assertThat(SqlSchemaRewriter.rewrite(
                "SELECT * FROM public.t", "public", "public", new PostgresDialect()))
                .isEqualTo("SELECT * FROM public.t");
    }

    @Test
    void anIdentifierThatMerelyStartsWithTheSchemaNameIsNotRewritten() {
        assertThat(SqlSchemaRewriter.rewrite(
                "SELECT * FROM public_archive.t", "public", "fee", new PostgresDialect()))
                .isEqualTo("SELECT * FROM public_archive.t");
    }

    @Test
    void mysqlBackslashEscapesDoNotEndTheLiteralEarly() {
        // MySQL's default string syntax: \' is part of the literal. Scanning it as the end
        // would expose the rest of the text as code and rewrite a schema name inside it.
        String body = "SELECT 'it\\'s public.t', x FROM `public`.`t`";
        assertThat(SqlSchemaRewriter.rewrite(body, "public", "fee", new MySqlDialect(), true))
                .isEqualTo("SELECT 'it\\'s public.t', x FROM `fee`.`t`");
    }

    @Test
    void mysqlHashCommentsAreNotRewritten() {
        String body = "SELECT 1 # public.t\nFROM `public`.`t`";
        assertThat(SqlSchemaRewriter.rewrite(body, "public", "fee", new MySqlDialect(), true))
                .isEqualTo("SELECT 1 # public.t\nFROM `fee`.`t`");
    }

    @Test
    void mysqlDoubleQuotedStringsHonourBackslashEscapes() {
        // In MySQL's default mode "..." is a string and \" does not close it. The plain
        // quote scanner used to end the literal at the escape and rewrite its text.
        String body = "SELECT \"{\\\"schema\\\": \\\"public.t\\\"}\", x"
                + " FROM `public`.`t`";
        assertThat(SqlSchemaRewriter.rewrite(body, "public", "fee", new MySqlDialect(), true))
                .isEqualTo("SELECT \"{\\\"schema\\\": \\\"public.t\\\"}\", x"
                        + " FROM `fee`.`t`");
    }

    @Test
    void mysqlHashCommentImmediatelyAfterAnIdentifierIsStillAComment() {
        String body = "SELECT abc# public.t\nFROM `public`.`t`";
        assertThat(SqlSchemaRewriter.rewrite(body, "public", "fee", new MySqlDialect(), true))
                .isEqualTo("SELECT abc# public.t\nFROM `fee`.`t`");
    }

    @Test
    void mysqlDashDashWithoutWhitespaceIsArithmeticNotAComment() {
        String body = "SELECT a--1 FROM `public`.`t`";
        assertThat(SqlSchemaRewriter.rewrite(body, "public", "fee", new MySqlDialect(), true))
                .isEqualTo("SELECT a--1 FROM `fee`.`t`");
    }

    @Test
    void postgresEscapeStringsAreNotRewritten() {
        String body = "SELECT E'it\\'s public.t', x FROM public.t";
        assertThat(SqlSchemaRewriter.rewrite(body, "public", "fee", new PostgresDialect()))
                .isEqualTo("SELECT E'it\\'s public.t', x FROM \"fee\".t");
    }

    @Test
    void postgresUnicodeEscapeStringsAreNotRewritten() {
        String body = "SELECT U&'d\\0061t public.t', x FROM public.t";
        assertThat(SqlSchemaRewriter.rewrite(body, "public", "fee", new PostgresDialect()))
                .isEqualTo("SELECT U&'d\\0061t public.t', x FROM \"fee\".t");
    }

    @Test
    void oracleAlternateQuotedStringsAreNotRewritten() {
        String body = "SELECT q'[public.t]', x FROM public.t";
        assertThat(SqlSchemaRewriter.rewrite(body, "public", "fee", new OracleDialect()))
                .isEqualTo("SELECT q'[public.t]', x FROM \"FEE\".t");
    }

    @Test
    void onlyTheQualifyingSegmentIsRewritten() {
        // In public.public.id the second public is a table name, not a schema; a later
        // segment is a table/column qualifier by grammar and must stay.
        assertThat(SqlSchemaRewriter.rewrite(
                "SELECT public.public.id FROM public.public", "public", "fee",
                new PostgresDialect()))
                .isEqualTo("SELECT \"fee\".public.id FROM \"fee\".public");
        assertThat(SqlSchemaRewriter.rewrite(
                "SELECT t.public.id FROM public.t t", "public", "fee", new PostgresDialect()))
                .isEqualTo("SELECT t.public.id FROM \"fee\".t t");
    }
}
