package com.qqmu.jync.config;

import org.hibernate.community.dialect.GaussDBDialect;
import org.hibernate.dialect.aggregate.AggregateSupport;
import org.hibernate.dialect.aggregate.AggregateSupportImpl;
import org.hibernate.tool.schema.extract.internal.InformationExtractorJdbcDatabaseMetaDataImpl;
import org.hibernate.tool.schema.extract.spi.ExtractionContext;
import org.hibernate.tool.schema.extract.spi.InformationExtractor;

/**
 * Hibernate dialect for GaussDB (and openGauss) as Jync's metadata store.
 *
 * <p>The community {@link GaussDBDialect} covers the DDL (bigserial identity, text, timestamp,
 * varchar checks), but Hibernate 7.4.13 leaves {@code getAggregateSupport()} null, so mapping an
 * {@code Instant} column fails while Hibernate is building the {@code create table} statement.
 * Supplying the standard aggregate support is enough; verified against openGauss 5.0 with 40k
 * CLOB text, identity keys, enum varchar columns and @Version.
 */
public class JyncGaussDialect extends GaussDBDialect {

    @Override
    public AggregateSupport getAggregateSupport() {
        return AggregateSupportImpl.INSTANCE;
    }

    /**
     * openGauss 5.0 rejects Hibernate's PostgreSQL index-introspection query (correlated
     * reference to {@code i}), which makes {@code ddl-auto=update} fail on every restart once
     * the tables exist. The portable JDBC metadata extractor uses DatabaseMetaData and works
     * there; schema introspection runs only at startup, so the cost is acceptable.
     */
    @Override
    public InformationExtractor getInformationExtractor(ExtractionContext context) {
        return new InformationExtractorJdbcDatabaseMetaDataImpl(context);
    }
}
