package com.qqmu.jync.service.etl;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.ResultSet;
import java.sql.Statement;

import org.junit.jupiter.api.Test;

import com.qqmu.jync.model.DatabaseConfig;
import com.qqmu.jync.model.DatabaseType;

class EtlDatabaseIdentityTest {

    @Test
    void twoConnectionsToTheSameH2DatabaseMatch() throws Exception {
        try (Connection first = open("same");
             Connection second = open("same")) {
            assertThat(EtlDatabaseIdentity.sameDatabase(first, second,
                    config(), config())).isTrue();
        }
    }

    @Test
    void connectionsToDifferentH2DatabasesDoNotMatch() throws Exception {
        try (Connection first = open("left");
             Connection second = open("right")) {
            assertThat(EtlDatabaseIdentity.sameDatabase(first, second,
                    config(), config())).isFalse();
        }
    }

    @Test
    void twoOracleInstancesWithTheSameDatabaseNameButDifferentDbidsDoNotMatch() throws Exception {
        assertThat(EtlDatabaseIdentity.sameDatabase(oracle("111"), oracle("222"),
                oracleConfig(), oracleConfig())).isFalse();
    }

    @Test
    void twoAliasesOfTheSameOracleDatabaseMatchByDbid() throws Exception {
        assertThat(EtlDatabaseIdentity.sameDatabase(oracle("111"), oracle("111"),
                oracleConfig(), oracleConfig())).isTrue();
    }

    /** 读不到 V$DATABASE 时身份按未知处理：同镜像容器不再被编造出一个"相同"的身份。 */
    @Test
    void anOracleAccountWithoutDictionaryAccessYieldsAnUnknownIdentity() throws Exception {
        Connection first = oracleWithoutDictionary();
        Connection second = oracleWithoutDictionary();

        assertThat(EtlDatabaseIdentity.sameDatabase(first, second,
                oracleConfig(), oracleConfig())).isFalse();
        verify(first, times(1)).createStatement();
    }

    private static Connection oracleWithoutDictionary() throws Exception {
        Connection connection = mock(Connection.class);
        Statement statement = mock(Statement.class);
        when(connection.createStatement()).thenReturn(statement);
        when(statement.executeQuery(anyString()))
                .thenThrow(new java.sql.SQLException("ORA-00942"));
        return connection;
    }

    private static Connection oracle(String dbid) throws Exception {
        Connection connection = mock(Connection.class);
        Statement statement = mock(Statement.class);
        ResultSet result = mock(ResultSet.class);
        when(connection.createStatement()).thenReturn(statement);
        when(statement.executeQuery(anyString())).thenReturn(result);
        when(result.next()).thenReturn(true);
        when(result.getString(1)).thenReturn(dbid);
        when(result.getString(2)).thenReturn("FREE");
        when(result.getString(3)).thenReturn("APP");
        return connection;
    }

    private static DatabaseConfig oracleConfig() {
        DatabaseConfig config = new DatabaseConfig();
        config.setType(DatabaseType.ORACLE);
        return config;
    }

    private static Connection open(String name) throws Exception {
        Connection connection = DriverManager.getConnection(
                "jdbc:h2:mem:identity_" + name + ";DB_CLOSE_DELAY=-1", "sa", "");
        try (Statement st = connection.createStatement()) {
            st.execute("CREATE SCHEMA IF NOT EXISTS APP");
        }
        return connection;
    }

    private static DatabaseConfig config() {
        DatabaseConfig config = new DatabaseConfig();
        config.setType(DatabaseType.H2);
        return config;
    }
}
