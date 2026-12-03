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
