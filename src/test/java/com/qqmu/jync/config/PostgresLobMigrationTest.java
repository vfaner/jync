package com.qqmu.jync.config;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatCode;

import java.lang.reflect.Field;
import java.util.LinkedHashSet;
import java.util.Set;

import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.config.BeanDefinition;
import org.springframework.boot.SpringApplication;
import org.springframework.context.annotation.ClassPathScanningCandidateComponentProvider;
import org.springframework.core.env.MapPropertySource;
import org.springframework.core.type.filter.AnnotationTypeFilter;
import org.springframework.mock.env.MockEnvironment;

import org.hibernate.annotations.JdbcType;

import com.qqmu.jync.model.type.LongTextJdbcType;

import jakarta.persistence.Entity;
import jakarta.persistence.Lob;
import jakarta.persistence.Table;

class PostgresLobMigrationTest {

    @Test
    void aNonPostgresMetadataUrlIsLeftAlone() {
        MockEnvironment environment = new MockEnvironment();
        environment.setProperty("spring.datasource.url",
                "jdbc:h2:file:./data/jync;MODE=MySQL;AUTO_SERVER=TRUE");

        assertThatCode(() -> new PostgresLobMigration()
                .postProcessEnvironment(environment, new SpringApplication()))
                .doesNotThrowAnyException();
    }

    @Test
    void hikarisExplicitJdbcUrlWinsOverTheSharedUrl() {
        MockEnvironment environment = new MockEnvironment();
        environment.setProperty("spring.datasource.url", "jdbc:h2:file:./data/jync");
        environment.setProperty("spring.datasource.hikari.jdbc-url",
                "jdbc:postgresql://db.example/jync");

        assertThat(PostgresLobMigration.datasourceUrl(environment))
                .isEqualTo("jdbc:postgresql://db.example/jync");
    }

    @Test
    void identifiersAreQuotedAndEmbeddedQuotesAreDoubled() {
        assertThat(PostgresLobMigration.quote("project")).isEqualTo("\"project\"");
        assertThat(PostgresLobMigration.quote("weird\"name")).isEqualTo("\"weird\"\"name\"");
    }

    /**
     * The migration has to run before Hibernate exists, so its table list cannot be read from
     * the metamodel. This scan is the guard: a new large-text field must be added to the list or
     * an existing PostgreSQL store will keep the column as oid and Hibernate will corrupt it
     * with a plain {@code ALTER ... TYPE text}.
     */
    @Test
    void everyEntityTableWithALargeTextFieldIsPinned() throws ClassNotFoundException {
        Set<String> declared = new LinkedHashSet<>();
        ClassPathScanningCandidateComponentProvider scanner =
                new ClassPathScanningCandidateComponentProvider(false);
        scanner.addIncludeFilter(new AnnotationTypeFilter(Entity.class));
        for (BeanDefinition definition : scanner.findCandidateComponents("com.qqmu.jync.model")) {
            Class<?> entity = Class.forName(definition.getBeanClassName());
            Table table = entity.getAnnotation(Table.class);
            String tableName = table != null && !table.name().isEmpty()
                    ? table.name() : snake(entity.getSimpleName());
            for (Field field : entity.getDeclaredFields()) {
                assertThat(field.getAnnotation(Lob.class))
                        .as("%s.%s must not use @Lob: PostgreSQL maps it to oid",
                                entity.getSimpleName(), field.getName())
                        .isNull();
                JdbcType type = field.getAnnotation(JdbcType.class);
                if (type != null && type.value() == LongTextJdbcType.class) {
                    declared.add(tableName);
                }
            }
        }

        assertThat(PostgresLobMigration.LOB_TABLES)
                .containsExactlyInAnyOrderElementsOf(declared);
    }

    @Test
    void aPropertySourceWithTheUrlIsEnoughToDetectPostgres() {
        MockEnvironment environment = new MockEnvironment();
        environment.getPropertySources().addFirst(new MapPropertySource("test",
                java.util.Map.of("spring.datasource.url",
                        "jdbc:postgresql://db.example/jync")));

        assertThat(PostgresLobMigration.datasourceUrl(environment))
                .startsWith("jdbc:postgresql:");
    }

    private static String snake(String camelCase) {
        StringBuilder out = new StringBuilder();
        for (char c : camelCase.toCharArray()) {
            if (Character.isUpperCase(c) && out.length() > 0) {
                out.append('_');
            }
            out.append(Character.toLowerCase(c));
        }
        return out.toString();
    }
}
