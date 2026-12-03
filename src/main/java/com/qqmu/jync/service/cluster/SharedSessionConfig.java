package com.qqmu.jync.service.cluster;

import java.time.Duration;
import java.sql.Connection;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.util.EnumSet;
import java.util.Locale;

import jakarta.servlet.DispatcherType;

import javax.sql.DataSource;

import org.springframework.beans.factory.InitializingBean;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.beans.factory.ListableBeanFactory;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.core.io.ClassPathResource;
import org.springframework.jdbc.datasource.init.ResourceDatabasePopulator;
import org.springframework.boot.web.server.Cookie;
import org.springframework.boot.web.server.autoconfigure.ServerProperties;
import org.springframework.boot.web.servlet.DelegatingFilterProxyRegistrationBean;
import org.springframework.session.jdbc.JdbcIndexedSessionRepository;
import org.springframework.session.jdbc.config.annotation.web.http.EnableJdbcHttpSession;
import org.springframework.session.web.http.DefaultCookieSerializer;
import org.springframework.session.web.http.SessionRepositoryFilter;
import org.springframework.util.Assert;

import com.qqmu.jync.service.settings.SessionTimeoutService;

/**
 * Opt-in shared HTTP sessions for multi-instance deployments.
 *
 * <p>Spring Session JDBC stores the session (and the serialized SecurityContext) in the shared
 * metadata store, so a user can move between instances without signing in again and a node can
 * be drained without dropping everyone's login. Disabled by default: a single node needs no
 * table, and Boot's session auto-configuration is excluded in {@code application.yml} precisely
 * so adding this dependency does not silently switch existing deployments to database sessions.
 *
 * <p>The session tables are not created by Hibernate ({@code ddl-auto} knows nothing about
 * them). The initializer runs the vendor script bundled with {@code spring-session-jdbc} when
 * the table is absent; a simultaneous first start of several nodes races on CREATE TABLE, which
 * {@code continueOnError} tolerates, and the post-check decides whether the schema really exists.
 */
@Configuration
@ConditionalOnProperty(name = "sync.cluster.shared-sessions", havingValue = "true")
@EnableJdbcHttpSession
public class SharedSessionConfig {

    @Bean
    public InitializingBean sharedSessionSchema(DataSource dataSource) {
        return new SharedSessionSchema(dataSource);
    }

    /**
     * Spring Session's repository has its own default idle timeout; leaving the annotation's
     * hardcoded value in place would bypass the servlet-context/YAML timeout and the
     * administrator override. Initialize it from the same service that owns the timeout.
     */
    @Bean
    public InitializingBean sessionTimeoutInitializer(
            JdbcIndexedSessionRepository repository,
            ObjectProvider<SessionTimeoutService> timeouts) {
        return () -> repository.setDefaultMaxInactiveInterval(Duration.ofMinutes(
                timeouts.getIfAvailable(SessionTimeoutService::fallback).currentMinutes()));
    }

    /**
     * The app's cookie hardening lives in {@code server.servlet.session.cookie}
     * (HttpOnly, SameSite, Secure from JYN_* environment variables). Those properties only
     * reach the servlet container's own session cookie; a shared session uses Spring
     * Session's serializer instead, so the same flags must be applied here or enabling
     * shared sessions would silently loosen the cookie.
     */
    @Bean
    public DefaultCookieSerializer sessionCookieSerializer(
            ObjectProvider<ServerProperties> serverProperties) {
        // Hand-built contexts (tests) have no web-server auto-configuration; the defaults
        // (HttpOnly on, Secure from configuration, SameSite Lax) are the safe starting point.
        ServerProperties server = serverProperties.getIfAvailable(ServerProperties::new);
        Cookie cookie = server.getServlet().getSession().getCookie();
        DefaultCookieSerializer serializer = new DefaultCookieSerializer();
        String name = cookie.getName();
        serializer.setCookieName(name == null || name.isBlank() ? "SESSION" : name);
        serializer.setUseHttpOnlyCookie(cookie.getHttpOnly() == null || cookie.getHttpOnly());
        if (cookie.getSameSite() != null) {
            serializer.setSameSite(switch (cookie.getSameSite()) {
                case NONE -> "None";
                case LAX -> "Lax";
                case STRICT -> "Strict";
                case OMITTED -> null;
            });
        }
        // Leave it unset when the property is absent: that reproduces the servlet container's
        // rule (Secure exactly when the request is HTTPS). Forcing false here would silently
        // drop Secure from the session cookie of an HTTPS deployment whose YAML removed the
        // property (or set it to null) and relied on the container's auto-detection.
        if (cookie.getSecure() != null) {
            serializer.setUseSecureCookie(cookie.getSecure());
        }
        return serializer;
    }

    /**
     * Registers the session filter ahead of Spring Security.
     *
     * <p>Boot's own registration lives in {@code SessionAutoConfiguration}, which is excluded
     * so that the default stays in-memory sessions. Without this registration the filter bean
     * would be auto-registered at the end of the chain — after authentication — and the
     * SecurityContext would be stored in the servlet container's in-memory session instead of
     * the shared one. The order mirrors Boot's ({@link SessionRepositoryFilter#DEFAULT_ORDER}).
     */
    @Bean
    public DelegatingFilterProxyRegistrationBean sessionRepositoryFilterRegistration(
            ListableBeanFactory beanFactory) {
        String[] targetBeanNames =
                beanFactory.getBeanNamesForType(SessionRepositoryFilter.class, false, false);
        Assert.state(targetBeanNames.length == 1, "Expected single SessionRepositoryFilter bean");
        DelegatingFilterProxyRegistrationBean registration =
                new DelegatingFilterProxyRegistrationBean(targetBeanNames[0]);
        registration.setOrder(SessionRepositoryFilter.DEFAULT_ORDER);
        registration.setDispatcherTypes(EnumSet.of(DispatcherType.ASYNC, DispatcherType.ERROR,
                DispatcherType.REQUEST));
        return registration;
    }

    static final class SharedSessionSchema implements InitializingBean {

        private final DataSource dataSource;

        SharedSessionSchema(DataSource dataSource) {
            this.dataSource = dataSource;
        }

        @Override
        public void afterPropertiesSet() {
            try (Connection connection = dataSource.getConnection()) {
                if (schemaExists(connection)) {
                    return;
                }
                String product = connection.getMetaData().getDatabaseProductName();
                String script = scriptFor(product);
                if (script == null) {
                    throw new IllegalStateException(
                            "error.cluster.sharedSessions.unsupported:" + product);
                }
                ResourceDatabasePopulator populator = new ResourceDatabasePopulator(
                        new ClassPathResource("org/springframework/session/jdbc/" + script));
                // Two nodes may start together; the loser sees "table exists" for every
                // statement. The check below is what decides whether the schema is usable.
                populator.setContinueOnError(true);
                populator.execute(dataSource);
                // Both tables are required: a half-applied script (or a manually dropped
                // attributes table) must be repaired, not mistaken for a working schema.
                if (!schemaExists(connection)) {
                    throw new IllegalStateException("error.cluster.sharedSessions.init");
                }
            } catch (SQLException e) {
                throw new IllegalStateException("error.cluster.sharedSessions.init", e);
            }
        }

        /** The vendor script bundled with spring-session-jdbc, or null for an unsupported store. */
        static String scriptFor(String product) {
            String name = product == null ? "" : product.toLowerCase(Locale.ROOT);
            if (name.contains("h2")) {
                return "schema-h2.sql";
            }
            if (name.contains("mysql") || name.contains("mariadb")) {
                return "schema-mysql.sql";
            }
            if (name.contains("postgresql")) {
                return "schema-postgresql.sql";
            }
            if (name.contains("oracle")) {
                return "schema-oracle.sql";
            }
            if (name.contains("sql server")) {
                return "schema-sqlserver.sql";
            }
            if (name.contains("db2")) {
                return "schema-db2.sql";
            }
            return null;
        }

        private static boolean schemaExists(Connection connection) {
            return tableExists(connection, "SPRING_SESSION")
                    && tableExists(connection, "SPRING_SESSION_ATTRIBUTES");
        }

        private static boolean tableExists(Connection connection, String table) {
            try (Statement statement = connection.createStatement();
                 ResultSet rs = statement.executeQuery("SELECT COUNT(*) FROM " + table)) {
                return rs.next();
            } catch (SQLException e) {
                return false;
            }
        }
    }
}
