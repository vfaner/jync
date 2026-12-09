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
 * 元数据库换成真实崖山 YashanDB 时的启动与读写契约。
 *
 * <p>信创全栈场景（政务/金融）要求元数据库本身也是国产库；崖山是 Oracle 兼容族里
 * 达梦之外的第二个选择。这里验证 {@code JyncYasDialect} 的 DDL、identity 主键回填、
 * CLOB 往返与批量读写——即 AbstractMetadataStoreIT 钉住的全部契约。生产部署按
 * {@code jdbc:yasdb:} 前缀选驱动/方言的映射由 {@code MetadataStoreBootstrapTest} 钉住：
 * bootstrap 是 EnvironmentPostProcessor，运行时看不到 {@code @DynamicPropertySource}
 * 注入的值，所以本测试和其余元数据库 IT 一样显式钉驱动与方言。
 *
 * <p>镜像为 arm64 原生（docker.1ms.run/yasdb/yashandb），首次初始化约 1–3 分钟。
 * 全新容器打印「yashandb init success!」，带旧数据重启才走「reload yashandb success!」，
 * 等待正则必须两条都认。显式运行：{@code mvn test -Dtest=MetadataStoreYashanIT}。
 */
@Testcontainers(disabledWithoutDocker = true)
class MetadataStoreYashanIT extends AbstractMetadataStoreIT {

    static {
        // macOS 会把系统代理设置镜像进每个 JVM 的 socksProxyHost（本机 Clash 7890），
        // 崖山驱动走默认 Socket 的 SOCKS 路径，连回环地址都拿去代理解析，直接报
        // UnknownHostException；金仓/PG 等其他驱动不受影响。清空即直连（空值 = 无代理），
        // 在没有系统代理的机器上是无害的空操作。必须在容器启动与 Hikari 建连之前生效。
        System.setProperty("socksProxyHost", "");
    }

    @Container
    private static final GenericContainer<?> YASHAN =
            new GenericContainer<>(DockerImageName.parse("docker.1ms.run/yasdb/yashandb:23.4.7.100"))
                    .withEnv("SYS_PASSWD", "Yashan2026#")
                    .withExposedPorts(1688)
                    .waitingFor(Wait.forLogMessage(
                                    ".*(yashandb init success|reload yashandb success).*", 1)
                            .withStartupTimeout(Duration.ofMinutes(15)));

    @DynamicPropertySource
    static void datasource(DynamicPropertyRegistry registry) {
        registry.add("spring.datasource.url", () -> "jdbc:yasdb://"
                + YASHAN.getHost() + ":" + YASHAN.getMappedPort(1688) + "/yashan");
        registry.add("spring.datasource.driver-class-name", () -> "com.yashandb.jdbc.Driver");
        registry.add("spring.datasource.username", () -> "sys");
        registry.add("spring.datasource.password", () -> "Yashan2026#");
        // 产品名 "YashanDB" Hibernate 认不出来，方言必须显式钉住（生产走 bootstrap）。
        registry.add("spring.jpa.database-platform", () -> "com.qqmu.jync.config.JyncYasDialect");
    }
}
