package com.qqmu.jync.it;

import java.time.Duration;

import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;
import org.testcontainers.containers.GenericContainer;
import org.testcontainers.containers.wait.strategy.Wait;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.utility.DockerImageName;

/**
 * 元数据库换成真实人大金仓 KingbaseES（V9R1，PG 兼容模式）时的启动与读写契约。
 *
 * <p>金仓必须以 PG 兼容模式初始化（{@code DB_MODE=pg}）且区分大小写
 * （{@code ENABLE_CI=no}，PG 语义的前提；镜像默认 oracle 模式 + 大小写不敏感，
 * initdb 会直接拒绝该组合）。产品名 "KingbaseES" Hibernate 无法自动识别方言，
 * 生产部署由 {@code MetadataStoreBootstrap} 按 {@code jdbc:kingbase8:} 前缀钉到
 * PostgreSQLDialect（映射本身由 {@code MetadataStoreBootstrapTest} 钉住）；bootstrap 是
 * EnvironmentPostProcessor，看不到 {@code @DynamicPropertySource} 的值，所以本测试显式钉。
 * 枚举 CHECK 清理走 PG 目录（pg_constraint）。
 *
 * <p>镜像为 amd64（arm64 主机上经模拟运行，初始化约 1–3 分钟）。
 * 显式运行：{@code mvn test -Dtest=MetadataStoreKingbaseIT}。
 */
@Testcontainers(disabledWithoutDocker = true)
class MetadataStoreKingbaseIT extends AbstractMetadataStoreIT {

    @Container
    private static final GenericContainer<?> KINGBASE =
            new GenericContainer<>(
                    DockerImageName.parse("docker.1ms.run/if010/kingbase:v009r001c001b0025"))
                    .withEnv("DB_MODE", "pg")
                    .withEnv("ENABLE_CI", "no")
                    .withEnv("DB_USER", "system")
                    .withEnv("PASSWORD", "12345678ab")
                    .withExposedPorts(54321)
                    .waitingFor(Wait.forLogMessage(".*server started.*", 1)
                            .withStartupTimeout(Duration.ofMinutes(15)));

    @DynamicPropertySource
    static void datasource(DynamicPropertyRegistry registry) {
        registry.add("spring.datasource.url", () -> "jdbc:kingbase8://"
                + KINGBASE.getHost() + ":" + KINGBASE.getMappedPort(54321) + "/test");
        registry.add("spring.datasource.driver-class-name", () -> "com.kingbase8.Driver");
        registry.add("spring.datasource.username", () -> "system");
        registry.add("spring.datasource.password", () -> "12345678ab");
        // 产品名 "KingbaseES" Hibernate 认不出来，方言必须显式钉住（生产走 bootstrap）。
        registry.add("spring.jpa.database-platform",
                () -> "org.hibernate.dialect.PostgreSQLDialect");
    }
}
