package com.qqmu.jync.service.iotdb;

import java.sql.Connection;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.util.List;

/**
 * Executes one read query on Apache IoTDB through a plain JDBC {@link Statement} with the
 * parameters inlined by {@link IotdbJdbcSupport#inlineParameters(String, List)}.
 *
 * <p>The 2.0.10 {@code PreparedStatement} returns result columns in table-schema order while
 * its metadata keeps the requested SELECT order, so an explicit projection such as a keyset
 * page reprojects values onto the wrong names. A Statement returns columns in the requested
 * order. Callers that use this helper only pass Jync-built SQL and bound values.
 */
public final class IotdbReadQuery implements AutoCloseable {

    private final Statement statement;
    private final ResultSet resultSet;

    private IotdbReadQuery(Statement statement, ResultSet resultSet) {
        this.statement = statement;
        this.resultSet = resultSet;
    }

    public static IotdbReadQuery execute(Connection conn, String sql, List<Object> params,
                                         int timeoutSeconds) throws SQLException {
        Statement statement = conn.createStatement();
        try {
            if (timeoutSeconds > 0) {
                statement.setQueryTimeout(timeoutSeconds);
            }
            ResultSet rs = statement.executeQuery(
                    IotdbJdbcSupport.inlineParameters(sql, params));
            return new IotdbReadQuery(statement, rs);
        } catch (SQLException | RuntimeException e) {
            try {
                statement.close();
            } catch (SQLException suppressed) {
                e.addSuppressed(suppressed);
            }
            throw e;
        }
    }

    public ResultSet resultSet() {
        return resultSet;
    }

    public Statement statement() {
        return statement;
    }

    @Override
    public void close() throws SQLException {
        try {
            resultSet.close();
        } finally {
            statement.close();
        }
    }
}
