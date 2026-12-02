package com.qqmu.jync.service.cluster;

import static org.assertj.core.api.Assertions.assertThat;

import java.sql.Connection;
import java.sql.ResultSet;
import java.sql.Statement;

import org.h2.jdbcx.JdbcDataSource;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.beans.factory.support.DefaultListableBeanFactory;
import org.springframework.boot.test.context.runner.WebApplicationContextRunner;
import org.springframework.boot.web.server.Cookie;
import org.springframework.boot.web.server.autoconfigure.ServerProperties;
import org.springframework.jdbc.datasource.DataSourceTransactionManager;
import org.springframework.mock.web.MockHttpServletRequest;
import org.springframework.mock.web.MockHttpServletResponse;
import org.springframework.session.jdbc.JdbcIndexedSessionRepository;
import org.springframework.session.web.http.CookieSerializer;
import org.springframework.session.web.http.DefaultCookieSerializer;

class SharedSessionConfigTest {

    private static JdbcDataSource dataSource() {
        JdbcDataSource dataSource = new JdbcDataSource();
        dataSource.setURL("jdbc:h2:mem:shared_sessions;DB_CLOSE_DELAY=-1");
        dataSource.setUser("sa");
        dataSource.setPassword("");
        return dataSource;
    }

    @Test
    void theSchemaIsCreatedOnceAndTheInitializerIsIdempotent() throws Exception {
        JdbcDataSource dataSource = dataSource();

        new SharedSessionConfig.SharedSessionSchema(dataSource).afterPropertiesSet();
        // A second node starting against the same store must not fail.
        new SharedSessionConfig.SharedSessionSchema(dataSource).afterPropertiesSet();

        try (Connection connection = dataSource.getConnection();
             Statement statement = connection.createStatement();
             ResultSet rs = statement.executeQuery(
                     "SELECT COUNT(*) FROM SPRING_SESSION_ATTRIBUTES")) {
            assertThat(rs.next()).isTrue();
        }
    }

    @Test
    void aHalfAppliedSchemaIsRepairedInsteadOfTrusted() throws Exception {
        JdbcDataSource dataSource = dataSource();
        new SharedSessionConfig.SharedSessionSchema(dataSource).afterPropertiesSet();
        try (Connection connection = dataSource.getConnection();
             Statement statement = connection.createStatement()) {
            statement.execute("DROP TABLE SPRING_SESSION_ATTRIBUTES");
        }

        // Checking only the main table would skip the repair and every session with an
        // attribute (the SecurityContext) would fail at request time.
        new SharedSessionConfig.SharedSessionSchema(dataSource).afterPropertiesSet();

        try (Connection connection = dataSource.getConnection();
             Statement statement = connection.createStatement();
             ResultSet rs = statement.executeQuery(
                     "SELECT COUNT(*) FROM SPRING_SESSION_ATTRIBUTES")) {
            assertThat(rs.next()).isTrue();
        }
    }

    @Test
    void theVendorScriptFollowsTheMetadataStore() {
        assertThat(SharedSessionConfig.SharedSessionSchema.scriptFor("H2")).isEqualTo("schema-h2.sql");
        assertThat(SharedSessionConfig.SharedSessionSchema.scriptFor("MySQL"))
                .isEqualTo("schema-mysql.sql");
        assertThat(SharedSessionConfig.SharedSessionSchema.scriptFor("MariaDB"))
                .isEqualTo("schema-mysql.sql");
        assertThat(SharedSessionConfig.SharedSessionSchema.scriptFor("PostgreSQL"))
                .isEqualTo("schema-postgresql.sql");
        assertThat(SharedSessionConfig.SharedSessionSchema.scriptFor("Oracle"))
                .isEqualTo("schema-oracle.sql");
        assertThat(SharedSessionConfig.SharedSessionSchema.scriptFor("Microsoft SQL Server"))
                .isEqualTo("schema-sqlserver.sql");
        assertThat(SharedSessionConfig.SharedSessionSchema.scriptFor("DB2")).isEqualTo("schema-db2.sql");
        // A store with no bundled schema must be refused, not silently guessed.
        assertThat(SharedSessionConfig.SharedSessionSchema.scriptFor("DM DBMS")).isNull();
    }

    @Test
    void enablingTheOptionWiresJdbcSessionsAndTheirFilter() {
        JdbcDataSource dataSource = dataSource();
        new WebApplicationContextRunner()
                .withUserConfiguration(SharedSessionConfig.class)
                .withBean(javax.sql.DataSource.class, () -> dataSource)
                .withBean(org.springframework.transaction.PlatformTransactionManager.class,
                        () -> new DataSourceTransactionManager(dataSource))
                .withPropertyValues("sync.cluster.shared-sessions=true")
                .run(context -> {
                    assertThat(context).hasSingleBean(JdbcIndexedSessionRepository.class);
                    assertThat(context).hasBean("springSessionRepositoryFilter");
                    // The filter must be registered ahead of Spring Security or the
                    // SecurityContext would land in the servlet container's session.
                    assertThat(context).hasBean("sessionRepositoryFilterRegistration");
                });
    }

    @Test
    void theSessionCookieMirrorsTheConfiguredHttpFlags() {
        ServerProperties server = new ServerProperties();
        server.getServlet().getSession().getCookie().setHttpOnly(true);
        server.getServlet().getSession().getCookie().setSameSite(Cookie.SameSite.LAX);

        String header = setCookieHeader(new SharedSessionConfig()
                .sessionCookieSerializer(provider(server)), true);

        assertThat(header).contains("SESSION=")
                .contains("HttpOnly")
                .contains("SameSite=Lax")
                .contains("Secure");
    }

    @Test
    void anAbsentSecureFlagFollowsTheRequest() {
        // The servlet container secures the cookie on HTTPS by itself; forcing false here
        // would silently weaken a deployment that relied on that rule.
        ServerProperties server = new ServerProperties();

        assertThat(setCookieHeader(new SharedSessionConfig()
                .sessionCookieSerializer(provider(server)), true)).contains("Secure");
        assertThat(setCookieHeader(new SharedSessionConfig()
                .sessionCookieSerializer(provider(server)), false)).doesNotContain("Secure");
    }

    @Test
    void anExplicitSecureFalseIsHonouredEvenOnHttps() {
        ServerProperties server = new ServerProperties();
        server.getServlet().getSession().getCookie().setSecure(false);

        assertThat(setCookieHeader(new SharedSessionConfig()
                .sessionCookieSerializer(provider(server)), true)).doesNotContain("Secure");
    }

    private static ObjectProvider<ServerProperties> provider(ServerProperties server) {
        DefaultListableBeanFactory factory = new DefaultListableBeanFactory();
        factory.registerSingleton("serverProperties", server);
        return factory.getBeanProvider(ServerProperties.class);
    }

    private static String setCookieHeader(DefaultCookieSerializer serializer, boolean secure) {
        MockHttpServletRequest request = new MockHttpServletRequest();
        request.setSecure(secure);
        MockHttpServletResponse response = new MockHttpServletResponse();
        serializer.writeCookieValue(new CookieSerializer.CookieValue(request, response, "abc"));
        return response.getHeader("Set-Cookie");
    }

    @Test
    void theDefaultKeepsInMemorySessions() {
        JdbcDataSource dataSource = dataSource();
        new WebApplicationContextRunner()
                .withUserConfiguration(SharedSessionConfig.class)
                .withBean(javax.sql.DataSource.class, () -> dataSource)
                .withBean(org.springframework.transaction.PlatformTransactionManager.class,
                        () -> new DataSourceTransactionManager(dataSource))
                .run(context -> {
                    assertThat(context).doesNotHaveBean(JdbcIndexedSessionRepository.class);
                    assertThat(context).doesNotHaveBean("springSessionRepositoryFilter");
                });
    }
}
