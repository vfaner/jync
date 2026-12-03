package com.qqmu.jync.model.type;

import java.io.StringReader;
import java.sql.CallableStatement;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Types;

import org.hibernate.type.SqlTypes;
import org.hibernate.type.descriptor.ValueBinder;
import org.hibernate.type.descriptor.ValueExtractor;
import org.hibernate.type.descriptor.WrapperOptions;
import org.hibernate.type.descriptor.java.JavaType;
import org.hibernate.type.descriptor.jdbc.BasicBinder;
import org.hibernate.type.descriptor.jdbc.BasicExtractor;
import org.hibernate.type.descriptor.jdbc.JdbcType;

/**
 * Unbounded text for every Jync metadata store, without the PostgreSQL {@code oid} trap and
 * without Oracle's {@code setString} length limit.
 *
 * <p>Hibernate's {@code @Lob String} maps to {@code oid} on PostgreSQL, and pgjdbc refuses to
 * read or write such a value outside a transaction. Its {@code LONG32VARCHAR} mapping avoids
 * {@code oid}, but binds with {@link PreparedStatement#setString}, which Oracle rejects for
 * CLOB values longer than about 32 KB. This type keeps unbounded text DDL (PostgreSQL
 * {@code text}, MySQL {@code longtext}, Oracle and H2 {@code clob}, SQL Server
 * {@code varchar(max)}) while binding through {@link PreparedStatement#setCharacterStream},
 * which every supported metadata driver accepts for both small and large values. Reads use
 * {@link ResultSet#getString}, which materializes the text exactly as the Java field expects.
 */
public class LongTextJdbcType implements JdbcType {

    @Override
    public int getJdbcTypeCode() {
        return Types.LONGVARCHAR;
    }

    @Override
    public int getDdlTypeCode() {
        return SqlTypes.LONG32VARCHAR;
    }

    @Override
    public int getDefaultSqlTypeCode() {
        return SqlTypes.LONG32VARCHAR;
    }

    @Override
    public <X> ValueBinder<X> getBinder(JavaType<X> javaType) {
        return new BasicBinder<>(javaType, this) {
            @Override
            protected void doBind(PreparedStatement statement, X value, int index,
                                  WrapperOptions options) throws SQLException {
                String text = javaType.unwrap(value, String.class, options);
                if (text.isEmpty()) {
                    statement.setString(index, "");
                } else {
                    statement.setCharacterStream(index, new StringReader(text), text.length());
                }
            }

            @Override
            protected void doBind(CallableStatement statement, X value, String name,
                                  WrapperOptions options) throws SQLException {
                String text = javaType.unwrap(value, String.class, options);
                if (text.isEmpty()) {
                    statement.setString(name, "");
                } else {
                    statement.setCharacterStream(name, new StringReader(text), text.length());
                }
            }
        };
    }

    @Override
    public <X> ValueExtractor<X> getExtractor(JavaType<X> javaType) {
        return new BasicExtractor<>(javaType, this) {
            @Override
            protected X doExtract(ResultSet resultSet, int index, WrapperOptions options)
                    throws SQLException {
                return javaType.wrap(resultSet.getString(index), options);
            }

            @Override
            protected X doExtract(CallableStatement statement, int index, WrapperOptions options)
                    throws SQLException {
                return javaType.wrap(statement.getString(index), options);
            }

            @Override
            protected X doExtract(CallableStatement statement, String name,
                                  WrapperOptions options) throws SQLException {
                return javaType.wrap(statement.getString(name), options);
            }
        };
    }

    @Override
    public Class<?> getPreferredJavaTypeClass(WrapperOptions options) {
        return String.class;
    }

    @Override
    public String toString() {
        return "LongTextJdbcType";
    }
}
