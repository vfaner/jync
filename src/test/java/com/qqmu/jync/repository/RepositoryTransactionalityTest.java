package com.qqmu.jync.repository;

import static org.assertj.core.api.Assertions.assertThat;

import java.lang.reflect.Method;
import java.lang.reflect.Modifier;

import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.AnnotatedBeanDefinition;
import org.springframework.beans.factory.config.BeanDefinition;
import org.springframework.context.annotation.ClassPathScanningCandidateComponentProvider;
import org.springframework.core.type.filter.AssignableTypeFilter;
import org.springframework.data.jpa.repository.Lock;
import org.springframework.data.jpa.repository.Modifying;
import org.springframework.data.repository.Repository;
import org.springframework.transaction.annotation.Transactional;

/**
 * Repository reads run in a read-only transaction so that, among other things, PostgreSQL's
 * legacy {@code oid} text columns can still be read by an old metadata store. A derived query
 * declared on an interface is not transactional by default (only the methods implemented by
 * {@code SimpleJpaRepository} are), so the class-level annotation is what makes this true.
 *
 * <p>Class-level {@code readOnly = true} is inherited by every method declared on the interface.
 * Every method that writes therefore needs its own read-write {@code @Transactional}; this scan
 * fails the build if one is missed.
 */
class RepositoryTransactionalityTest {

    @Test
    void everyRepositoryReadsInAReadOnlyTransaction() throws ClassNotFoundException {
        java.util.List<Class<?>> repositories = repositories();
        assertThat(repositories).as("the repository scan must find interfaces").isNotEmpty();
        for (Class<?> repository : repositories) {
            Transactional transactional = repository.getAnnotation(Transactional.class);
            assertThat(transactional)
                    .as("%s must carry @Transactional(readOnly = true)", repository.getName())
                    .isNotNull();
            assertThat(transactional.readOnly())
                    .as("%s must be read-only by default", repository.getName())
                    .isTrue();
        }
    }

    @Test
    void everyWritingMethodOptsOutOfTheReadOnlyDefault() {
        for (Class<?> repository : repositories()) {
            for (Method method : repository.getDeclaredMethods()) {
                if (Modifier.isStatic(method.getModifiers())) {
                    continue;
                }
                boolean writes = method.isAnnotationPresent(Modifying.class)
                        || method.isAnnotationPresent(Lock.class)
                        || looksLikeAWrite(method.getName());
                if (!writes) {
                    continue;
                }
                Transactional transactional = method.getAnnotation(Transactional.class);
                assertThat(transactional)
                        .as("%s.%s writes but has no method-level @Transactional",
                                repository.getSimpleName(), method.getName())
                        .isNotNull();
                assertThat(transactional.readOnly())
                        .as("%s.%s must be read-write", repository.getSimpleName(),
                                method.getName())
                        .isFalse();
            }
        }
    }

    @Test
    void theAuditTrailSaveIsExplicitlyReadWrite() throws NoSuchMethodException {
        Method save = AuditEventRepository.class.getMethod("save",
                com.qqmu.jync.model.AuditEvent.class);
        Transactional transactional = save.getAnnotation(Transactional.class);

        assertThat(transactional).isNotNull();
        assertThat(transactional.readOnly()).isFalse();
    }

    private static java.util.List<Class<?>> repositories() {
        // The stock provider excludes interfaces (isConcrete()), which is exactly what
        // every Spring Data repository is — without this override the scan is empty and
        // both invariants below pass vacuously.
        ClassPathScanningCandidateComponentProvider scanner =
                new ClassPathScanningCandidateComponentProvider(false) {
                    @Override
                    protected boolean isCandidateComponent(
                            AnnotatedBeanDefinition beanDefinition) {
                        return beanDefinition.getMetadata().isIndependent();
                    }
                };
        scanner.addIncludeFilter(
                new AssignableTypeFilter(Repository.class));
        java.util.List<Class<?>> found = new java.util.ArrayList<>();
        for (BeanDefinition definition : scanner.findCandidateComponents(
                "com.qqmu.jync.repository")) {
            try {
                Class<?> type = Class.forName(definition.getBeanClassName());
                if (type.isInterface()) {
                    found.add(type);
                }
            } catch (ClassNotFoundException e) {
                throw new IllegalStateException(e);
            }
        }
        return found;
    }

    private static boolean looksLikeAWrite(String name) {
        return name.startsWith("save")
                || name.startsWith("delete")
                || name.startsWith("update")
                || name.startsWith("insert")
                || name.startsWith("claim")
                || name.startsWith("renew")
                || name.startsWith("release")
                || name.startsWith("discard")
                || name.startsWith("rename")
                || name.startsWith("acquire")
                || name.startsWith("clear")
                || name.startsWith("disable")
                || name.startsWith("purge")
                || name.startsWith("mark")
                || name.startsWith("lock");
    }
}
