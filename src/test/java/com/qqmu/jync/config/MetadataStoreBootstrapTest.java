package com.qqmu.jync.config;

import static org.assertj.core.api.Assertions.assertThat;

import org.junit.jupiter.api.Test;
import org.springframework.boot.SpringApplication;
import org.springframework.mock.env.MockEnvironment;

class MetadataStoreBootstrapTest {

    private MockEnvironment environment() {
        return new MockEnvironment();
    }

    private void bootstrap(MockEnvironment environment) {
        new MetadataStoreBootstrap().postProcessEnvironment(environment, new SpringApplication());
    }

    @Test
    void aDamengMetadataUrlSelectsTheDamengDialect() {
        MockEnvironment environment = environment();
        environment.setProperty("spring.datasource.url", "jdbc:dm://db.example:5236");
        environment.setProperty("spring.datasource.username", "SYSDBA");

        bootstrap(environment);

        assertThat(environment.getProperty("spring.jpa.database-platform"))
                .isEqualTo(MetadataStoreBootstrap.DM_DIALECT);
    }

    @Test
    void gaussAndOpenGaussMetadataUrlsSelectTheGaussDialect() {
        for (String url : new String[] {
                "jdbc:gaussdb://db.example:8000/jync",
                "jdbc:opengauss://db.example:5432/postgres"}) {
            MockEnvironment environment = environment();
            environment.setProperty("spring.datasource.url", url);
            // Commercial GaussDB has no bundled driver; an explicit non-H2 class keeps the
            // driver-selection step out of this dialect assertion. openGauss uses its default.
            environment.setProperty("spring.datasource.driver-class-name", "custom.Driver");

            bootstrap(environment);

            assertThat(environment.getProperty("spring.jpa.database-platform"))
                    .as(url)
                    .isEqualTo(MetadataStoreBootstrap.GAUSS_DIALECT);
        }
    }

    @Test
    void anExplicitDialectIsNeverOverridden() {
        MockEnvironment environment = environment();
        environment.setProperty("spring.datasource.url", "jdbc:dm://db.example:5236");
        environment.setProperty("spring.jpa.database-platform", "org.hibernate.dialect.OracleDialect");

        bootstrap(environment);

        assertThat(environment.getProperty("spring.jpa.database-platform"))
                .isEqualTo("org.hibernate.dialect.OracleDialect");
    }

    @Test
    void damengReplacesTheDefaultH2DriverClass() {
        MockEnvironment environment = environment();
        environment.setProperty("spring.datasource.url", "jdbc:dm://db.example:5236");
        environment.setProperty("spring.datasource.driver-class-name", "org.h2.Driver");

        bootstrap(environment);

        assertThat(environment.getProperty("spring.datasource.driver-class-name"))
                .isEqualTo("dm.jdbc.driver.DmDriver");
    }

    @Test
    void openGaussReplacesTheDefaultH2DriverClass() {
        MockEnvironment environment = environment();
        environment.setProperty("spring.datasource.url",
                "jdbc:opengauss://db.example:5432/postgres");
        environment.setProperty("spring.datasource.driver-class-name", "org.h2.Driver");

        bootstrap(environment);

        assertThat(environment.getProperty("spring.datasource.driver-class-name"))
                .isEqualTo("org.opengauss.Driver");
    }

    @Test
    void anExplicitNonH2DriverIsNeverReplaced() {
        MockEnvironment environment = environment();
        environment.setProperty("spring.datasource.url", "jdbc:dm://db.example:5236");
        environment.setProperty("spring.datasource.driver-class-name", "custom.Driver");

        bootstrap(environment);

        assertThat(environment.getProperty("spring.datasource.driver-class-name"))
                .isEqualTo("custom.Driver");
    }

    @Test
    void postgresAndMysqlReplaceTheDefaultH2DriverClass() {
        MockEnvironment postgres = environment();
        postgres.setProperty("spring.datasource.url", "jdbc:postgresql://db.example/jync");
        postgres.setProperty("spring.datasource.driver-class-name", "org.h2.Driver");
        bootstrap(postgres);
        assertThat(postgres.getProperty("spring.datasource.driver-class-name"))
                .isEqualTo("org.postgresql.Driver");

        MockEnvironment mysql = environment();
        mysql.setProperty("spring.datasource.url", "jdbc:mysql://db.example/jync");
        mysql.setProperty("spring.datasource.driver-class-name", "org.h2.Driver");
        bootstrap(mysql);
        assertThat(mysql.getProperty("spring.datasource.driver-class-name"))
                .isEqualTo("com.mysql.cj.jdbc.Driver");
    }

    @Test
    void anExplicitHikariDriverIsNeverReplaced() {
        MockEnvironment environment = environment();
        environment.setProperty("spring.datasource.url", "jdbc:dm://db.example:5236");
        environment.setProperty("spring.datasource.hikari.driver-class-name", "custom.Driver");

        bootstrap(environment);

        assertThat(environment.getProperty("spring.datasource.driver-class-name")).isNull();
        assertThat(environment.getProperty("spring.datasource.hikari.driver-class-name"))
                .isEqualTo("custom.Driver");
    }

    @Test
    void aGaussUrlWithoutAJarAndWithoutADriverOnTheClasspathFailsClearly() {
        MockEnvironment environment = environment();
        environment.setProperty("spring.datasource.url", "jdbc:gaussdb://db.example:8000/jync");
        environment.setProperty("spring.datasource.driver-class-name", "org.h2.Driver");

        org.assertj.core.api.Assertions.assertThatThrownBy(() -> bootstrap(environment))
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining(MetadataStoreBootstrap.DRIVER_JAR);
    }

    @Test
    void anOrdinaryMetadataUrlGetsNoForcedDialect() {
        MockEnvironment environment = environment();
        environment.setProperty("spring.datasource.url",
                "jdbc:h2:file:./data/jync;MODE=MySQL;AUTO_SERVER=TRUE");

        bootstrap(environment);

        assertThat(environment.getProperty("spring.jpa.database-platform")).isNull();
    }

    @Test
    void aYashanMetadataUrlSelectsTheYashanDialectAndBundledDriver() {
        MockEnvironment environment = environment();
        environment.setProperty("spring.datasource.url", "jdbc:yasdb://db.example:1688/yashan");
        environment.setProperty("spring.datasource.driver-class-name", "org.h2.Driver");

        bootstrap(environment);

        assertThat(environment.getProperty("spring.jpa.database-platform"))
                .isEqualTo(MetadataStoreBootstrap.YAS_DIALECT);
        assertThat(environment.getProperty("spring.datasource.driver-class-name"))
                .isEqualTo("com.yashandb.jdbc.Driver");
    }

    @Test
    void aKingbaseMetadataUrlSelectsThePostgresDialectAndBundledDriver() {
        MockEnvironment environment = environment();
        environment.setProperty("spring.datasource.url", "jdbc:kingbase8://db.example:54321/test");
        environment.setProperty("spring.datasource.driver-class-name", "org.h2.Driver");

        bootstrap(environment);

        assertThat(environment.getProperty("spring.jpa.database-platform"))
                .isEqualTo(MetadataStoreBootstrap.KINGBASE_DIALECT);
        assertThat(environment.getProperty("spring.datasource.driver-class-name"))
                .isEqualTo("com.kingbase8.Driver");
    }

    @Test
    void aJarPathWithoutADriverClassRejectsAnEmptyDiscovery() {
        MockEnvironment environment = environment();
        environment.setProperty("spring.datasource.url", "jdbc:gaussdb://db.example:8000/jync");
        environment.setProperty(MetadataStoreBootstrap.DRIVER_JAR, "/definitely/not/a/jar");

        org.assertj.core.api.Assertions.assertThatThrownBy(() -> bootstrap(environment))
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining(MetadataStoreBootstrap.DRIVER_JAR);
    }
}
