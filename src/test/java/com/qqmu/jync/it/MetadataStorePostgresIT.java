package com.qqmu.jync.it;

import static org.assertj.core.api.Assertions.assertThat;

import java.sql.Connection;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.util.HashSet;
import java.util.List;
import java.util.Set;

import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.data.domain.PageRequest;
import javax.sql.DataSource;

import com.qqmu.jync.dto.meta.TableMeta;
import com.qqmu.jync.service.metadata.PostgresMetadataReader;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;
import org.testcontainers.containers.PostgreSQLContainer;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.utility.DockerImageName;

/**
 * 元数据库换成真实 PostgreSQL 时的启动与读写契约。
 *
 * <p>PostgreSQL 本身不在“替代 H2”的常见候选里，但它是 PostgreSQL 兼容族信创库的替身：
 * Kingbase、openGauss、HighGo、Vastbase 走的是同一个 Hibernate 方言。这里跑通，说明换成那类
 * 库时，剩下的未知只剩下驱动差异，而不是实体映射或 DDL。
 *
 * <p>显式运行：{@code mvn test -Dtest=MetadataStorePostgresIT}。
 */
@Testcontainers(disabledWithoutDocker = true)
class MetadataStorePostgresIT extends AbstractMetadataStoreIT {

    @Container
    private static final PostgreSQLContainer<?> POSTGRES =
            new PostgreSQLContainer<>(DockerImageName.parse("postgres:16"))
                    .withDatabaseName("jync_meta")
                    .withUsername("jync")
                    .withPassword("jync");

    @Autowired
    private com.qqmu.jync.repository.EtlTaskRepository etlTasks;
    @Autowired
    private DataSource dataSource;

    /**
     * Hibernate 7 binds the nullable {@code :q} parameter as bytea on PostgreSQL, so the
     * unguarded {@code lower(concat(... :q ...))} fails with "function lower(bytea) does not
     * exist". The ETL list's empty search must remain valid on a real PostgreSQL metadata DB.
     */
    @Test
    void etlSearchQueriesWorkOnTheMetadataStore() {
        assertThat(etlTasks.countStandalone(null, "ALL", List.of())).isZero();
        assertThat(etlTasks.countStandalone("", "ALL", List.of())).isZero();
        assertThat(etlTasks.countStandalone("orders", "ALL", List.of())).isZero();
        assertThat(etlTasks.searchStandalone(null, "ALL", List.of(), PageRequest.of(0, 10))).isEmpty();
    }

    /**
     * The workflow monitor reads node rows every 5 seconds and the change log filters runs by
     * workflow/time; without these indexes those queries scan the metadata store. Fresh
     * schemas must carry them (Hibernate creates @Index declarations).
     */
    @Test
    void workflowRunTablesCarryTheIndexesTheMonitorNeeds() throws Exception {
        assertThat(indexNames("etl_workflow_run")).contains(
                "idx_etl_workflow_run_workflow",
                "idx_etl_workflow_run_started",
                "idx_etl_workflow_run_status");
        assertThat(indexNames("etl_workflow_node_run")).contains(
                "idx_etl_workflow_node_run_run");
    }

    private Set<String> indexNames(String table) throws SQLException {
        Set<String> names = new HashSet<>();
        try (Connection connection = dataSource.getConnection();
             ResultSet rs = connection.getMetaData()
                     .getIndexInfo(null, "public", table, false, true)) {
            while (rs.next()) {
                String name = rs.getString("INDEX_NAME");
                if (name != null) {
                    names.add(name);
                }
            }
        }
        return names;
    }

    @Test
    void nextvalOnATextColumnIsNotAutoIncrement() throws Exception {
        String table = "pg_seq_text_" + System.nanoTime();
        String seq = table + "_seq";
        try (var connection = dataSource.getConnection();
             var statement = connection.createStatement()) {
            statement.execute("create sequence " + seq);
            statement.execute("create table " + table + " (code varchar(36) default nextval('"
                    + seq + "'::regclass), n int default nextval('" + seq + "'::regclass))");
        }
        try (var connection = dataSource.getConnection()) {
            TableMeta meta = new PostgresMetadataReader().readTable(connection, "public", table);
            assertThat(meta.column("code")).get().satisfies(column ->
                    assertThat(column.isAutoIncrement()).isFalse());
            assertThat(meta.column("n")).get().satisfies(column ->
                    assertThat(column.isAutoIncrement()).isTrue());
        }
    }

    @DynamicPropertySource
    static void datasource(DynamicPropertyRegistry registry) {
        registry.add("spring.datasource.url", POSTGRES::getJdbcUrl);
        registry.add("spring.datasource.driver-class-name", POSTGRES::getDriverClassName);
        registry.add("spring.datasource.username", POSTGRES::getUsername);
        registry.add("spring.datasource.password", POSTGRES::getPassword);
    }
}
