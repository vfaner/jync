package com.qqmu.jync.it;

import static org.assertj.core.api.Assertions.assertThat;
import static org.junit.jupiter.api.Assumptions.assumeTrue;

import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.ResultSet;
import java.sql.Statement;
import java.util.Map;
import java.util.Set;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.EnabledIfEnvironmentVariable;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.test.context.TestPropertySource;

import com.qqmu.jync.dto.SyncConfig;
import com.qqmu.jync.dto.SyncResult;
import com.qqmu.jync.model.ConnectionRole;
import com.qqmu.jync.model.EtlTask;
import com.qqmu.jync.model.EtlWriteMode;
import com.qqmu.jync.model.DatabaseConfig;
import com.qqmu.jync.model.DatabaseType;
import com.qqmu.jync.model.Project;
import com.qqmu.jync.repository.DatabaseConfigRepository;
import com.qqmu.jync.repository.ProjectRepository;
import com.qqmu.jync.service.connection.DataSourceManager;
import com.qqmu.jync.service.etl.EtlConnectionProvider;
import com.qqmu.jync.service.etl.EtlPathStats;
import com.qqmu.jync.service.etl.EtlRunResult;
import com.qqmu.jync.service.etl.EtlRunner;
import com.qqmu.jync.service.sync.FullLoadPathStats;
import com.qqmu.jync.service.sync.SyncEngine;
import com.qqmu.jync.service.task.SyncContextFactory;
import com.qqmu.jync.util.CryptoUtil;

/**
 * Cross-product PostgreSQL-family BINARY COPY matrix for extended scalar and array types.
 * Run once per source/target pair with:
 * JYNC_PGBIN_IT_SRC_URL / SRC_TYPE / SRC_USER / SRC_PASSWORD / SRC_SCHEMA / SRC_JAR and the
 * matching JYNC_PGBIN_IT_DST_* variables. Covers initial full load (BINARY COPY passthrough)
 * and an incremental update/insert with empty arrays, NULL array elements, quotes, commas,
 * backslashes, newlines, non-ASCII text, fractional time and timezone offsets.
 */
@SpringBootTest
@TestPropertySource(properties = {
        "spring.datasource.url=jdbc:h2:mem:pgbinmatrix;MODE=MySQL;DB_CLOSE_DELAY=-1;"
                + "DB_CLOSE_ON_EXIT=FALSE",
        "sync.ai.enabled=false", "app.update-check.enabled=false",
        "sync.small-table-fast-path-rows=0", "sync.chunk-size=100",
        "sync.bulk-merge-min-rows=0", "sync.incremental-pg-copy-min-rows=1",
        "sync.incremental-bulk-min-rows=0", "sync.incremental-parallel-min-rows=0",
        "sync.same-instance-server-baseline=false"
})
@EnabledIfEnvironmentVariable(named = "JYNC_PGBIN_IT_SRC_URL", matches = ".+")
class PgBinaryCopyExtendedMatrixIT {
    static {
        System.clearProperty("socksProxyHost");
        System.clearProperty("socksProxyPort");
    }

    @Autowired private ProjectRepository projects;
    @Autowired private DatabaseConfigRepository configs;
    @Autowired private SyncContextFactory factory;
    @Autowired private SyncEngine engine;
    @Autowired private DataSourceManager dataSourceManager;
    @Autowired private EtlRunner etlRunner;
    @Autowired private CryptoUtil crypto;

    @Test
    void extendedTypesAndArraysSurviveFullAndIncrementalBinaryCopy() throws Exception {
        String srcUrl = System.getenv("JYNC_PGBIN_IT_SRC_URL");
        String dstUrl = System.getenv("JYNC_PGBIN_IT_DST_URL");
        assumeTrue(dstUrl != null && !dstUrl.isBlank(), "JYNC_PGBIN_IT_DST_URL is required");
        String srcUser = env("JYNC_PGBIN_IT_SRC_USER", "jync_app");
        String srcPass = env("JYNC_PGBIN_IT_SRC_PASSWORD", "");
        String dstUser = env("JYNC_PGBIN_IT_DST_USER", srcUser);
        String dstPass = env("JYNC_PGBIN_IT_DST_PASSWORD", srcPass);
        assumeTrue(!srcPass.isBlank() && !dstPass.isBlank(),
                "source and target passwords are required");
        String srcSchema = env("JYNC_PGBIN_IT_SRC_SCHEMA", "public");
        String dstSchema = env("JYNC_PGBIN_IT_DST_SCHEMA", "public");
        DatabaseType srcType = DatabaseType.fromName(env("JYNC_PGBIN_IT_SRC_TYPE", "POSTGRESQL"));
        DatabaseType dstType = DatabaseType.fromName(env("JYNC_PGBIN_IT_DST_TYPE", "POSTGRESQL"));
        String srcJar = env("JYNC_PGBIN_IT_SRC_JAR", "");
        String dstJar = env("JYNC_PGBIN_IT_DST_JAR", "");
        String src = "jync_bin_matrix_src";
        String dst = "jync_bin_matrix_dst";
        String ddl = " (id INT PRIMARY KEY, u UUID, j JSON, jb JSONB, t TIME, tz TIMETZ,"
                + " ts TIMESTAMP, tstz TIMESTAMPTZ, ia INT[], ta TEXT[], va VARCHAR(100)[],"
                + " ba BOOLEAN[], ua UUID[], na NUMERIC(12,3)[], da DATE[],"
                + " fa DOUBLE PRECISION[], tma TIME[], tsa TIMESTAMP[],"
                + " tstza TIMESTAMPTZ[], updated_seq BIGINT NOT NULL)";
        DatabaseConfig source = savedConfig("pgbin-src", srcType, srcUrl, srcSchema, srcUser,
                srcPass, srcJar, ConnectionRole.SOURCE);
        DatabaseConfig target = savedConfig("pgbin-dst", dstType, dstUrl, dstSchema, dstUser,
                dstPass, dstJar, ConnectionRole.TARGET);
        FullLoadPathStats.clear();
        try (Connection sc = dataSourceManager.getConnection(source);
             Connection tc = dataSourceManager.getConnection(target);
             Statement sst = sc.createStatement();
             Statement tst = tc.createStatement()) {
            dropQuietly(sst, srcSchema, src);
            dropQuietly(tst, dstSchema, dst);
            sst.execute("CREATE TABLE " + q(srcSchema, src) + ddl);
            tst.execute("CREATE TABLE " + q(dstSchema, dst) + ddl);
            sst.execute("CREATE INDEX jync_bin_matrix_upd ON " + q(srcSchema, src)
                    + " (updated_seq)");
            insertInitialRows(sst, srcSchema, src);
        }

        SyncConfig config = new SyncConfig();
        config.setTables(Set.of(src));
        config.setTableNameMapping(Map.of(src, dst));
        config.setCursorColumns(Map.of(src, "updated_seq"));
        config.setSyncProcedures(false);
        config.setSyncViews(false);
        config.setSyncIndexes(false);
        Project project = new Project();
        project.setName("pg-bin-matrix");
        project.setSourceDbId(source.getId());
        project.setTargetDbId(target.getId());
        project.setSyncConfig(factory.serializeConfig(config));
        project.setEnabled(false);
        project = projects.save(project);
        try {
            SyncResult first = engine.runCycle(factory.build(project, "it-lock", null));
            assertThat(first.isSuccess()).as("%s", first.getErrors()).isTrue();
            assertThat(FullLoadPathStats.snapshot(project.getId()).get(src.toUpperCase()).path())
                    .isIn(FullLoadPathStats.Path.COPY_PASSTHROUGH,
                            FullLoadPathStats.Path.JDBC_COPY);
            try (Connection sc = dataSourceManager.getConnection(source);
                 Connection tc = dataSourceManager.getConnection(target);
                 Statement sst = sc.createStatement();
                 Statement tst = tc.createStatement()) {
                verifyInitialRows(tst, dstSchema, dst);
                insertIncrementalUpdate(sst, srcSchema, src);
                verifyInitialRows(tst, dstSchema, dst);
            }
            SyncResult second = engine.runCycle(factory.build(project, "it-lock", null));
            assertThat(second.isSuccess()).as("%s", second.getErrors()).isTrue();
            try (Connection tc = dataSourceManager.getConnection(target);
                 Statement tst = tc.createStatement()) {
                verifyIncrementalRows(tst, dstSchema, dst);
            }
        } finally {
            FullLoadPathStats.clear();
            try (Connection sc = dataSourceManager.getConnection(source);
                 Connection tc = dataSourceManager.getConnection(target);
                 Statement sst = sc.createStatement();
                 Statement tst = tc.createStatement()) {
                dropQuietly(sst, srcSchema, src);
                dropQuietly(tst, dstSchema, dst);
            }
        }
    }

    @Test
    void extendedTypesAndArraysSurviveEtlBinaryAppend() throws Exception {
        String srcUrl = System.getenv("JYNC_PGBIN_IT_SRC_URL");
        String dstUrl = System.getenv("JYNC_PGBIN_IT_DST_URL");
        assumeTrue(dstUrl != null && !dstUrl.isBlank(), "JYNC_PGBIN_IT_DST_URL is required");
        String srcUser = env("JYNC_PGBIN_IT_SRC_USER", "jync_app");
        String srcPass = env("JYNC_PGBIN_IT_SRC_PASSWORD", "");
        String dstUser = env("JYNC_PGBIN_IT_DST_USER", srcUser);
        String dstPass = env("JYNC_PGBIN_IT_DST_PASSWORD", srcPass);
        assumeTrue(!srcPass.isBlank() && !dstPass.isBlank(),
                "source and target passwords are required");
        String srcSchema = env("JYNC_PGBIN_IT_SRC_SCHEMA", "public");
        String dstSchema = env("JYNC_PGBIN_IT_DST_SCHEMA", "public");
        DatabaseType srcType = DatabaseType.fromName(env("JYNC_PGBIN_IT_SRC_TYPE", "POSTGRESQL"));
        DatabaseType dstType = DatabaseType.fromName(env("JYNC_PGBIN_IT_DST_TYPE", "POSTGRESQL"));
        String srcJar = env("JYNC_PGBIN_IT_SRC_JAR", "");
        String dstJar = env("JYNC_PGBIN_IT_DST_JAR", "");
        String src = "jync_bin_etl_src";
        String dst = "jync_bin_etl_dst";
        String ddl = " (id INT PRIMARY KEY, u UUID, j JSON, jb JSONB, t TIME, tz TIMETZ,"
                + " ts TIMESTAMP, tstz TIMESTAMPTZ, ia INT[], ta TEXT[], va VARCHAR(100)[],"
                + " ba BOOLEAN[], ua UUID[], na NUMERIC(12,3)[], da DATE[],"
                + " fa DOUBLE PRECISION[], tma TIME[], tsa TIMESTAMP[],"
                + " tstza TIMESTAMPTZ[], updated_seq BIGINT NOT NULL)";
        DatabaseConfig source = savedConfig("pgbin-etl-src", srcType, srcUrl, srcSchema,
                srcUser, srcPass, srcJar, ConnectionRole.SOURCE);
        DatabaseConfig target = savedConfig("pgbin-etl-dst", dstType, dstUrl, dstSchema,
                dstUser, dstPass, dstJar, ConnectionRole.TARGET);
        EtlPathStats.clear();
        try (Connection sc = dataSourceManager.getConnection(source);
             Connection tc = dataSourceManager.getConnection(target);
             Statement sst = sc.createStatement();
             Statement tst = tc.createStatement()) {
            dropQuietly(sst, srcSchema, src);
            dropQuietly(tst, dstSchema, dst);
            sst.execute("CREATE TABLE " + q(srcSchema, src) + ddl);
            tst.execute("CREATE TABLE " + q(dstSchema, dst) + ddl);
            insertInitialRows(sst, srcSchema, src);
            EtlTask task = new EtlTask();
            task.setId(9_811L);
            task.setName("binary-matrix-etl");
            task.setSourceSql("SELECT * FROM " + q(srcSchema, src) + " ORDER BY id");
            task.setTargetTable(dst);
            task.setWriteMode(EtlWriteMode.APPEND);
            EtlConnectionProvider provider = config -> dataSourceManager.getConnection(
                    config.getId().equals(source.getId()) ? source : target);
            EtlRunResult result = etlRunner.run(task, source, target, provider);
            assertThat(result.success()).as("%s", result.errorMessage()).isTrue();
            assertThat(result.rowsWritten()).isEqualTo(3L);
            assertThat(EtlPathStats.snapshot(9_811L).path()).isEqualTo(EtlPathStats.Path.PG_COPY);
            verifyInitialRows(tst, dstSchema, dst);
        } finally {
            EtlPathStats.clear();
            try (Connection sc = dataSourceManager.getConnection(source);
                 Connection tc = dataSourceManager.getConnection(target);
                 Statement sst = sc.createStatement();
                 Statement tst = tc.createStatement()) {
                dropQuietly(sst, srcSchema, src);
                dropQuietly(tst, dstSchema, dst);
            }
        }
    }

    @Test
    void etlCreatesTargetWithExtendedTypesAndArrays() throws Exception {
        String srcUrl = System.getenv("JYNC_PGBIN_IT_SRC_URL");
        String dstUrl = System.getenv("JYNC_PGBIN_IT_DST_URL");
        assumeTrue(dstUrl != null && !dstUrl.isBlank(), "JYNC_PGBIN_IT_DST_URL is required");
        String srcUser = env("JYNC_PGBIN_IT_SRC_USER", "jync_app");
        String srcPass = env("JYNC_PGBIN_IT_SRC_PASSWORD", "");
        String dstUser = env("JYNC_PGBIN_IT_DST_USER", srcUser);
        String dstPass = env("JYNC_PGBIN_IT_DST_PASSWORD", srcPass);
        assumeTrue(!srcPass.isBlank() && !dstPass.isBlank(), "passwords are required");
        String srcSchema = env("JYNC_PGBIN_IT_SRC_SCHEMA", "public");
        String dstSchema = env("JYNC_PGBIN_IT_DST_SCHEMA", "public");
        DatabaseType srcType = DatabaseType.fromName(env("JYNC_PGBIN_IT_SRC_TYPE", "POSTGRESQL"));
        DatabaseType dstType = DatabaseType.fromName(env("JYNC_PGBIN_IT_DST_TYPE", "POSTGRESQL"));
        String srcJar = env("JYNC_PGBIN_IT_SRC_JAR", "");
        String dstJar = env("JYNC_PGBIN_IT_DST_JAR", "");
        String src = "jync_bin_etlnew_src";
        String dst = "jync_bin_etlnew_dst";
        String ddl = " (id INT PRIMARY KEY, u UUID, j JSON, jb JSONB, t TIME, tz TIMETZ,"
                + " ts TIMESTAMP, tstz TIMESTAMPTZ, ia INT[], ta TEXT[], va VARCHAR(100)[],"
                + " ba BOOLEAN[], ua UUID[], na NUMERIC(12,3)[], da DATE[],"
                + " fa DOUBLE PRECISION[], tma TIME[], tsa TIMESTAMP[],"
                + " tstza TIMESTAMPTZ[], updated_seq BIGINT NOT NULL)";
        DatabaseConfig source = savedConfig("pgbin-etlnew-src", srcType, srcUrl, srcSchema,
                srcUser, srcPass, srcJar, ConnectionRole.SOURCE);
        DatabaseConfig target = savedConfig("pgbin-etlnew-dst", dstType, dstUrl, dstSchema,
                dstUser, dstPass, dstJar, ConnectionRole.TARGET);
        EtlPathStats.clear();
        try (Connection sc = dataSourceManager.getConnection(source);
             Connection tc = dataSourceManager.getConnection(target);
             Statement sst = sc.createStatement();
             Statement tst = tc.createStatement()) {
            dropQuietly(sst, srcSchema, src);
            dropQuietly(tst, dstSchema, dst);
            sst.execute("CREATE TABLE " + q(srcSchema, src) + ddl);
            insertInitialRows(sst, srcSchema, src);
            EtlTask task = new EtlTask();
            task.setId(9_812L);
            task.setName("binary-matrix-etl-created-target");
            task.setSourceSql("SELECT * FROM " + q(srcSchema, src) + " ORDER BY id");
            task.setTargetTable(dst);
            task.setWriteMode(EtlWriteMode.APPEND);
            EtlConnectionProvider provider = config -> dataSourceManager.getConnection(
                    config.getId().equals(source.getId()) ? source : target);
            EtlRunResult result = etlRunner.run(task, source, target, provider);
            assertThat(result.success()).as("%s", result.errorMessage()).isTrue();
            assertThat(result.rowsWritten()).isEqualTo(3L);
            assertChecks(tst, q(dstSchema, dst), 1, "ETL-created row 1 all nulls",
                    "u IS NULL", "j IS NULL", "jb IS NULL", "t IS NULL", "tz IS NULL",
                    "ts IS NULL", "tstz IS NULL", "ia IS NULL", "ta IS NULL",
                    "va IS NULL", "ba IS NULL", "ua IS NULL", "na IS NULL",
                    "da IS NULL", "fa IS NULL", "tma IS NULL", "tsa IS NULL",
                    "tstza IS NULL");
            assertChecks(tst, q(dstSchema, dst), 2, "ETL-created row 2 empty arrays",
                    "u = '123e4567-e89b-12d3-a456-426614174000'::uuid",
                    "j::text = '{\"a\":1}'::json::text",
                    "jb = '{\"b\":[1,2]}'::jsonb",
                    "t = TIME '03:04:05.123456'",
                    "tz = TIMETZ '03:04:05.123456+08'",
                    "ts = TIMESTAMP '2026-01-02 03:04:05.123456'",
                    "tstz = TIMESTAMPTZ '2026-01-02 03:04:05.123456+00'",
                    "ia = '{}'::int[]", "ta = '{}'::text[]",
                    "va = '{}'::varchar[]", "ba = '{}'::boolean[]",
                    "ua::text = '{}'", "na = '{}'::numeric[]",
                    "da::text = '{}'", "fa = '{}'::double precision[]",
                    "tma = '{}'::time[]", "tsa = '{}'::timestamp[]",
                    "tstza = '{}'::timestamptz[]");
            assertChecks(tst, q(dstSchema, dst), 3, "ETL-created row 3 edge values",
                    "u = '123e4567-e89b-12d3-a456-426614174001'::uuid",
                    "jb = '{\"n\":[1,2,3]}'::jsonb",
                    "ia = ARRAY[1,NULL,3]",
                    "ta = ARRAY['a,b','q\"uote',E'back\\\\slash',E'line\\nbreak',"
                            + "'中文',NULL]",
                    "ua::text LIKE '%123e4567%'",
                    "na = ARRAY[1.250,-3.500]",
                    "array_length(da, 1) = 2",
                    "da[1]::date = DATE '2026-01-02'",
                    "fa = ARRAY[1.5,-2.25]::double precision[]");
        } finally {
            EtlPathStats.clear();
            try (Connection sc = dataSourceManager.getConnection(source);
                 Connection tc = dataSourceManager.getConnection(target);
                 Statement sst = sc.createStatement();
                 Statement tst = tc.createStatement()) {
                dropQuietly(sst, srcSchema, src);
                dropQuietly(tst, dstSchema, dst);
            }
        }
    }

    @Test
    void specialNumericTemporalValuesAndArrayQuotingSurviveBinaryCopy() throws Exception {
        DatabaseType edgeSrcType = DatabaseType.fromName(
                env("JYNC_PGBIN_IT_SRC_TYPE", "POSTGRESQL"));
        DatabaseType edgeDstType = DatabaseType.fromName(
                env("JYNC_PGBIN_IT_DST_TYPE", "POSTGRESQL"));
        assumeTrue(edgeSrcType == DatabaseType.POSTGRESQL
                        && edgeDstType == DatabaseType.POSTGRESQL,
                "numeric Infinity and temporal infinity matrix is verified on PostgreSQL 16");
        Env env = env();
        String schema = env.dstSchema;
        String src = "jync_bin_edge_src";
        String dst = "jync_bin_edge_dst";
        String ddl = " (id INT PRIMARY KEY, ts TIMESTAMP, tstz TIMESTAMPTZ, d DATE,"
                + " n NUMERIC, na NUMERIC[], ja JSON[], jba JSONB[], ta TEXT[],"
                + " updated_seq BIGINT NOT NULL)";
        dropPair(env, src, dst);
        try {
            try (Connection sc = dataSourceManager.getConnection(env.source);
                 Connection tc = dataSourceManager.getConnection(env.target);
                 Statement sst = sc.createStatement();
                 Statement tst = tc.createStatement()) {
                sst.execute("CREATE TABLE " + q(env.srcSchema, src) + ddl);
                tst.execute("CREATE TABLE " + q(schema, dst) + ddl);
                sst.execute("INSERT INTO " + q(env.srcSchema, src)
                        + " (id, ts, tstz, d, n, na, ja, jba, ta, updated_seq) VALUES"
                        + " (1, 'infinity', '-infinity', 'infinity', 'NaN',"
                        + " ARRAY['NaN'::numeric, 'Infinity'::numeric],"
                        + " ARRAY['{\"a\":1}'::json, NULL],"
                        + " ARRAY['{\"b\":[1,2]}'::jsonb, NULL],"
                        + " ARRAY['', NULL, 'NULL', '中文', 'a,b', 'q\"uote', E'line\\nbreak'], 1)");
                sst.execute("INSERT INTO " + q(env.srcSchema, src)
                        + " (id, ts, tstz, d, n, na, ja, jba, ta, updated_seq) VALUES"
                        + " (2, '-infinity', 'infinity', '-infinity', 'Infinity',"
                        + " ARRAY['-Infinity'::numeric],"
                        + " ARRAY['{\"x\":true}'::json],"
                        + " ARRAY['{\"y\":[3]}'::jsonb],"
                        + " ARRAY['', 'x'], 2)");
                sst.execute("INSERT INTO " + q(env.srcSchema, src)
                        + " (id, ts, tstz, d, n, na, ja, jba, ta, updated_seq) VALUES"
                        + " (3, '2026-01-02 03:04:05', '2026-01-02 03:04:05+00',"
                        + " '2026-01-02', '-Infinity', ARRAY[]::numeric[],"
                        + " ARRAY[]::json[], ARRAY[]::jsonb[], ARRAY['tail'], 3)");
            }
            SyncConfig config = new SyncConfig();
            config.setTables(Set.of(src));
            config.setTableNameMapping(Map.of(src, dst));
            config.setCursorColumns(Map.of(src, "updated_seq"));
            config.setSyncProcedures(false);
            config.setSyncViews(false);
            config.setSyncIndexes(false);
            Project project = new Project();
            project.setName("pg-bin-edge");
            project.setSourceDbId(env.source.getId());
            project.setTargetDbId(env.target.getId());
            project.setSyncConfig(factory.serializeConfig(config));
            project.setEnabled(false);
            project = projects.save(project);
            SyncResult result = engine.runCycle(factory.build(project, "it-lock", null));
            assertThat(result.isSuccess()).as("%s", result.getErrors()).isTrue();
            try (Connection tc = dataSourceManager.getConnection(env.target);
                 Statement tst = tc.createStatement()) {
                assertChecks(tst, q(schema, dst), 1, "special row 1",
                        "ts = 'infinity'::timestamp",
                        "tstz = '-infinity'::timestamptz",
                        "d = 'infinity'::date",
                        "n = 'NaN'::numeric",
                        "na[1] = 'NaN'::numeric",
                        "na[2] = 'Infinity'::numeric",
                        "ja[1]::text = '{\"a\":1}'::json::text",
                        "ja[2] IS NULL",
                        "jba[1] = '{\"b\":[1,2]}'::jsonb",
                        "jba[2] IS NULL",
                        "ta[1] = ''", "ta[2] IS NULL", "ta[3] = 'NULL'",
                        "ta[4] = '中文'", "ta[5] = 'a,b'", "ta[6] = 'q\"uote'",
                        "ta[7] = E'line\\nbreak'");
                assertChecks(tst, q(schema, dst), 2, "special row 2",
                        "ts = '-infinity'::timestamp",
                        "tstz = 'infinity'::timestamptz",
                        "d = '-infinity'::date",
                        "n = 'Infinity'::numeric",
                        "na = ARRAY['-Infinity'::numeric]",
                        "ja[1]::text = '{\"x\":true}'::json::text",
                        "jba[1] = '{\"y\":[3]}'::jsonb",
                        "ta = ARRAY['','x']");
                assertChecks(tst, q(schema, dst), 3, "special row 3",
                        "n = '-Infinity'::numeric",
                        "na = ARRAY[]::numeric[]",
                        "ja::text = '{}'",
                        "jba = ARRAY[]::jsonb[]",
                        "ta = ARRAY['tail']");
            }
        } finally {
            dropPair(env, src, dst);
        }
    }

    @Test
    void uuidAndJsonBridgeBetweenNativeAndTextTargets() throws Exception {
        Env env = env();
        String srcNative = "jync_bin_bridge_nat_src";
        String dstText = "jync_bin_bridge_txt_dst";
        String srcText = "jync_bin_bridge_txt_src";
        String dstNative = "jync_bin_bridge_nat_dst";
        String nativeDdl = " (id INT PRIMARY KEY, u UUID, j JSON, jb JSONB,"
                + " updated_seq BIGINT NOT NULL)";
        String textDdl = " (id INT PRIMARY KEY, u TEXT, j TEXT, jb TEXT,"
                + " updated_seq BIGINT NOT NULL)";
        dropPair(env, srcNative, dstText);
        dropPair(env, srcText, dstNative);
        try (Connection sc = dataSourceManager.getConnection(env.source);
             Connection tc = dataSourceManager.getConnection(env.target);
             Statement sst = sc.createStatement();
             Statement tst = tc.createStatement()) {
            sst.execute("CREATE TABLE " + q(env.srcSchema, srcNative) + nativeDdl);
            sst.execute("CREATE TABLE " + q(env.srcSchema, srcText) + textDdl);
            tst.execute("CREATE TABLE " + q(env.dstSchema, dstText) + textDdl);
            tst.execute("CREATE TABLE " + q(env.dstSchema, dstNative) + nativeDdl);
            sst.execute("INSERT INTO " + q(env.srcSchema, srcNative)
                    + " VALUES (1, '123e4567-e89b-12d3-a456-426614174000',"
                    + " '{\"a\":1}', '{\"b\":[1,2]}', 1)");
            sst.execute("INSERT INTO " + q(env.srcSchema, srcText)
                    + " VALUES (1, '123e4567-e89b-12d3-a456-426614174001',"
                    + " '{\"x\":true}', '{\"y\":[3]}', 1)");
        }
        SyncConfig config = new SyncConfig();
        config.setTables(Set.of(srcNative, srcText));
        config.setTableNameMapping(Map.of(srcNative, dstText, srcText, dstNative));
        config.setCursorColumns(Map.of(srcNative, "updated_seq", srcText, "updated_seq"));
        config.setSyncProcedures(false);
        config.setSyncViews(false);
        config.setSyncIndexes(false);
        Project project = new Project();
        project.setName("pg-bin-bridge");
        project.setSourceDbId(env.source.getId());
        project.setTargetDbId(env.target.getId());
        project.setSyncConfig(factory.serializeConfig(config));
        project.setEnabled(false);
        project = projects.save(project);
        try {
            SyncResult result = engine.runCycle(factory.build(project, "it-lock", null));
            assertThat(result.isSuccess()).as("%s", result.getErrors()).isTrue();
            try (Connection tc = dataSourceManager.getConnection(env.target);
                 Statement tst = tc.createStatement()) {
                assertChecks(tst, q(env.dstSchema, dstText), 1,
                        "native source to text target",
                        "u = '123e4567-e89b-12d3-a456-426614174000'",
                        "j::json::text = '{\"a\":1}'::json::text",
                        "jb::jsonb = '{\"b\":[1,2]}'::jsonb");
                assertChecks(tst, q(env.dstSchema, dstNative), 1,
                        "text source to native target",
                        "u = '123e4567-e89b-12d3-a456-426614174001'::uuid",
                        "j::text = '{\"x\":true}'::json::text",
                        "jb = '{\"y\":[3]}'::jsonb");
            }
        } finally {
            try (Connection sc = dataSourceManager.getConnection(env.source);
                 Connection tc = dataSourceManager.getConnection(env.target);
                 Statement sst = sc.createStatement();
                 Statement tst = tc.createStatement()) {
                dropQuietly(sst, env.srcSchema, srcNative);
                dropQuietly(sst, env.srcSchema, srcText);
                dropQuietly(tst, env.dstSchema, dstText);
                dropQuietly(tst, env.dstSchema, dstNative);
            }
        }
    }

    @Test
    void h2IntegerArrayAndMultiDimArraysFallbackToBatchedWriter() throws Exception {
        Env env = env();
        // 1) H2 "INTEGER ARRAY" source into a text target: binary COPY cannot encode the
        //    H2 type name, so the batched writer must land the value.
        String h2Url = "jdbc:h2:mem:h2array" + System.nanoTime()
                + ";DB_CLOSE_DELAY=-1;MODE=PostgreSQL";
        try (Connection h2 = DriverManager.getConnection(h2Url, "sa", "");
             Statement st = h2.createStatement()) {
            st.execute("CREATE TABLE H2_ARRAY_SRC (ID BIGINT PRIMARY KEY,"
                    + " IA INTEGER ARRAY, UPDATED_SEQ BIGINT)");
            st.execute("INSERT INTO H2_ARRAY_SRC VALUES (1, ARRAY[1,2,3], 1)");
        }
        DatabaseConfig h2Source = savedConfig("pgbin-h2-array-src", DatabaseType.H2, h2Url,
                "PUBLIC", "sa", "", "", ConnectionRole.SOURCE);
        String h2Dst = "jync_bin_h2_array_dst";
        try (Connection tc = dataSourceManager.getConnection(env.target);
             Statement tst = tc.createStatement()) {
            dropQuietly(tst, env.dstSchema, h2Dst);
            tst.execute("CREATE TABLE " + q(env.dstSchema, h2Dst)
                    + " (\"ID\" BIGINT PRIMARY KEY, \"IA\" TEXT, \"UPDATED_SEQ\" BIGINT)");
        }
        SyncConfig h2Config = new SyncConfig();
        h2Config.setTables(Set.of("H2_ARRAY_SRC"));
        h2Config.setTableNameMapping(Map.of("H2_ARRAY_SRC", h2Dst));
        h2Config.setCursorColumns(Map.of("H2_ARRAY_SRC", "UPDATED_SEQ"));
        h2Config.setSyncProcedures(false);
        h2Config.setSyncViews(false);
        h2Config.setSyncIndexes(false);
        Project h2Project = new Project();
        h2Project.setName("pg-bin-h2-array");
        h2Project.setSourceDbId(h2Source.getId());
        h2Project.setTargetDbId(env.target.getId());
        h2Project.setSyncConfig(factory.serializeConfig(h2Config));
        h2Project.setEnabled(false);
        h2Project = projects.save(h2Project);
        try {
            SyncResult h2Result = engine.runCycle(factory.build(h2Project, "it-lock", null));
            assertThat(h2Result.isSuccess()).as("%s", h2Result.getErrors()).isTrue();
            try (Connection tc = dataSourceManager.getConnection(env.target);
                 Statement tst = tc.createStatement();
                 ResultSet rs = tst.executeQuery("SELECT \"IA\" FROM " + q(env.dstSchema, h2Dst)
                         + " WHERE \"ID\" = 1")) {
                assertThat(rs.next()).isTrue();
                assertThat(rs.getString(1)).contains("1").contains("2").contains("3");
            }
        } finally {
            try (Connection tc = dataSourceManager.getConnection(env.target);
                 Statement tst = tc.createStatement()) {
                dropQuietly(tst, env.dstSchema, h2Dst);
            }
        }

        // 2) PostgreSQL multi-dimensional arrays: the renderer rejects nested braces and the
        //    writer falls back to batched upsert (exercised on cross-product targets; same-pair
        //    runs may take COPY passthrough and still must preserve the value).
        String mSrc = "jync_bin_multidim_src";
        String mDst = "jync_bin_multidim_dst";
        // No primary key: this table cannot take the server-side COPY passthrough, so the
        // JDBC COPY renderer sees the nested array value, rejects it, and the batch writer
        // must still land the row (the renderer's multi-dimensional fallback contract).
        String ddl = " (id INT, matrix INT[][], updated_seq BIGINT NOT NULL)";
        dropPair(env, mSrc, mDst);
        try {
            try (Connection sc = dataSourceManager.getConnection(env.source);
                 Connection tc = dataSourceManager.getConnection(env.target);
                 Statement sst = sc.createStatement();
                 Statement tst = tc.createStatement()) {
                sst.execute("CREATE TABLE " + q(env.srcSchema, mSrc) + ddl);
                tst.execute("CREATE TABLE " + q(env.dstSchema, mDst) + ddl);
                sst.execute("INSERT INTO " + q(env.srcSchema, mSrc)
                        + " VALUES (1, '{{1,2},{3,NULL}}', 1)");
            }
            SyncConfig mConfig = new SyncConfig();
            mConfig.setTables(Set.of(mSrc));
            mConfig.setTableNameMapping(Map.of(mSrc, mDst));
            mConfig.setCursorColumns(Map.of(mSrc, "updated_seq"));
            mConfig.setSyncProcedures(false);
            mConfig.setSyncViews(false);
            mConfig.setSyncIndexes(false);
            Project mProject = new Project();
            mProject.setName("pg-bin-multidim");
            mProject.setSourceDbId(env.source.getId());
            mProject.setTargetDbId(env.target.getId());
            mProject.setSyncConfig(factory.serializeConfig(mConfig));
            mProject.setEnabled(false);
            mProject = projects.save(mProject);
            SyncResult mResult = engine.runCycle(factory.build(mProject, "it-lock", null));
            assertThat(mResult.isSuccess()).as("%s", mResult.getErrors()).isTrue();
            try (Connection tc = dataSourceManager.getConnection(env.target);
                 Statement tst = tc.createStatement()) {
                assertChecks(tst, q(env.dstSchema, mDst), 1, "multi-dimensional array row",
                        "matrix[1][1] = 1", "matrix[1][2] = 2",
                        "matrix[2][1] = 3", "matrix[2][2] IS NULL");
            }
        } finally {
            dropPair(env, mSrc, mDst);
        }
    }

    private record Env(DatabaseConfig source, DatabaseConfig target,
                       String srcSchema, String dstSchema) {
    }

    private Env env() {
        String srcUrl = System.getenv("JYNC_PGBIN_IT_SRC_URL");
        String dstUrl = System.getenv("JYNC_PGBIN_IT_DST_URL");
        assumeTrue(dstUrl != null && !dstUrl.isBlank(), "JYNC_PGBIN_IT_DST_URL is required");
        String srcUser = env("JYNC_PGBIN_IT_SRC_USER", "jync_app");
        String srcPass = env("JYNC_PGBIN_IT_SRC_PASSWORD", "");
        String dstUser = env("JYNC_PGBIN_IT_DST_USER", srcUser);
        String dstPass = env("JYNC_PGBIN_IT_DST_PASSWORD", srcPass);
        assumeTrue(!srcPass.isBlank() && !dstPass.isBlank(), "passwords are required");
        String srcSchema = env("JYNC_PGBIN_IT_SRC_SCHEMA", "public");
        String dstSchema = env("JYNC_PGBIN_IT_DST_SCHEMA", "public");
        DatabaseType srcType = DatabaseType.fromName(env("JYNC_PGBIN_IT_SRC_TYPE", "POSTGRESQL"));
        DatabaseType dstType = DatabaseType.fromName(env("JYNC_PGBIN_IT_DST_TYPE", "POSTGRESQL"));
        String srcJar = env("JYNC_PGBIN_IT_SRC_JAR", "");
        String dstJar = env("JYNC_PGBIN_IT_DST_JAR", "");
        DatabaseConfig source = savedConfig("pgbin-" + System.nanoTime() + "-src", srcType,
                srcUrl, srcSchema, srcUser, srcPass, srcJar, ConnectionRole.SOURCE);
        DatabaseConfig target = savedConfig("pgbin-" + System.nanoTime() + "-dst", dstType,
                dstUrl, dstSchema, dstUser, dstPass, dstJar, ConnectionRole.TARGET);
        return new Env(source, target, srcSchema, dstSchema);
    }

    private void dropPair(Env env, String src, String dst) {
        try (Connection sc = dataSourceManager.getConnection(env.source);
             Connection tc = dataSourceManager.getConnection(env.target);
             Statement sst = sc.createStatement();
             Statement tst = tc.createStatement()) {
            dropQuietly(sst, env.srcSchema, src);
            dropQuietly(tst, env.dstSchema, dst);
        } catch (Exception ignored) {
            // best effort
        }
    }

    private static void insertInitialRows(Statement st, String schema, String table)
            throws Exception {
        String t = q(schema, table);
        st.execute("INSERT INTO " + t + " (id, updated_seq) VALUES (1, 1)");
        st.execute("INSERT INTO " + t + " (id, u, j, jb, t, tz, ts, tstz, ia, ta, va, ba, ua,"
                + " na, da, fa, tma, tsa, tstza, updated_seq) VALUES ("
                + "2, '123e4567-e89b-12d3-a456-426614174000', '{\"a\":1}', '{\"b\":[1,2]}',"
                + " '03:04:05.123456', '03:04:05.123456+08:00',"
                + " '2026-01-02 03:04:05.123456', '2026-01-02 03:04:05.123456+00',"
                + " '{}', '{}', '{}', '{}', '{}', '{}', '{}', '{}', '{}', '{}', '{}', 2)");
        st.execute("INSERT INTO " + t + " (id, u, j, jb, t, tz, ts, tstz, ia, ta, va, ba, ua,"
                + " na, da, fa, tma, tsa, tstza, updated_seq) VALUES ("
                + "3, '123e4567-e89b-12d3-a456-426614174001', '{\"k\":\"v\"}',"
                + " '{\"n\":[1,2,3]}', '23:59:59.654321', '23:59:59.654321-05:00',"
                + " '2026-12-31 23:59:59.123456', '2026-12-31 23:59:59.123456+02',"
                + " '{1,NULL,3}', ARRAY['a,b','q\"uote',E'back\\\\slash',E'line\\nbreak',"
                + "'中文',NULL], ARRAY['v1','v2'], ARRAY[true,false],"
                + " ARRAY['123e4567-e89b-12d3-a456-426614174000'::uuid,"
                + "'123e4567-e89b-12d3-a456-426614174001'::uuid],"
                + " ARRAY[1.250,-3.500], ARRAY[DATE '2026-01-02', DATE '2026-02-03'],"
                + " ARRAY[1.5,-2.25], ARRAY[TIME '01:02:03.123456', TIME '04:05:06'],"
                + " ARRAY[TIMESTAMP '2026-01-02 03:04:05.123456'],"
                + " ARRAY[TIMESTAMPTZ '2026-01-02 03:04:05.123456+00'], 3)");
    }

    private static void insertIncrementalUpdate(Statement st, String schema, String table)
            throws Exception {
        String t = q(schema, table);
        st.execute("UPDATE " + t + " SET"
                + " u = '123e4567-e89b-12d3-a456-426614174002',"
                + " j = '{\"u\":true}', jb = '{\"u\":[9]}',"
                + " t = '12:34:56.123456', tz = '12:34:56.123456+05:30',"
                + " ts = '2027-01-02 12:34:56.123456',"
                + " tstz = '2027-01-02 12:34:56.123456-03',"
                + " ia = '{9,NULL,8}', ta = ARRAY['after,update','第二行',NULL],"
                + " va = ARRAY['v3'], ba = ARRAY[false],"
                + " ua = ARRAY['123e4567-e89b-12d3-a456-426614174002'::uuid],"
                + " na = ARRAY[9.999], da = ARRAY[DATE '2027-01-02'],"
                + " fa = ARRAY[-0.5], tma = ARRAY[TIME '12:34:56.123456'],"
                + " tsa = ARRAY[TIMESTAMP '2027-01-02 12:34:56.123456'],"
                + " tstza = ARRAY[TIMESTAMPTZ '2027-01-02 12:34:56.123456-03'],"
                + " updated_seq = 10 WHERE id = 1");
        st.execute("INSERT INTO " + t + " (id, updated_seq) VALUES (4, 11)");
    }

    private static void verifyInitialRows(Statement st, String schema, String table)
            throws Exception {
        String t = q(schema, table);
        try (ResultSet rs = st.executeQuery("SELECT COUNT(*) FROM " + t)) {
            assertThat(rs.next()).isTrue();
            assertThat(rs.getLong(1)).isEqualTo(3L);
        }
        assertChecks(st, t, 1, "row 1 all nulls",
                "u IS NULL", "j IS NULL", "jb IS NULL", "t IS NULL", "tz IS NULL",
                "ts IS NULL", "tstz IS NULL", "ia IS NULL", "ta IS NULL", "va IS NULL",
                "ba IS NULL", "ua IS NULL", "na IS NULL", "da IS NULL", "fa IS NULL",
                "tma IS NULL", "tsa IS NULL", "tstza IS NULL");
        assertChecks(st, t, 2, "row 2 empty arrays and scalar values",
                "u = '123e4567-e89b-12d3-a456-426614174000'::uuid",
                "j::text = '{\"a\":1}'::json::text",
                "jb = '{\"b\":[1,2]}'::jsonb",
                "t = TIME '03:04:05.123456'",
                "tz = TIMETZ '03:04:05.123456+08'",
                "ts = TIMESTAMP '2026-01-02 03:04:05.123456'",
                "tstz = TIMESTAMPTZ '2026-01-02 03:04:05.123456+00'",
                "ia = '{}'::int[]", "ta = '{}'::text[]", "va = '{}'::varchar[]",
                "ba = '{}'::boolean[]", "ua = '{}'::uuid[]", "na = '{}'::numeric[]",
                "da = '{}'::date[]", "fa = '{}'::double precision[]", "tma = '{}'::time[]",
                "tsa = '{}'::timestamp[]", "tstza = '{}'::timestamptz[]");
        assertChecks(st, t, 3, "row 3 edge arrays and scalar values",
                "u = '123e4567-e89b-12d3-a456-426614174001'::uuid",
                "j::text = '{\"k\":\"v\"}'::json::text",
                "jb = '{\"n\":[1,2,3]}'::jsonb",
                "t = TIME '23:59:59.654321'",
                "tz = TIMETZ '23:59:59.654321-05'",
                "ts = TIMESTAMP '2026-12-31 23:59:59.123456'",
                "tstz = TIMESTAMPTZ '2026-12-31 23:59:59.123456+02'",
                "ia = ARRAY[1,NULL,3]",
                "ta = ARRAY['a,b','q\"uote',E'back\\\\slash',E'line\\nbreak',"
                        + "'中文',NULL]",
                "va = ARRAY['v1','v2']::varchar[]", "ba = ARRAY[true,false]",
                "ua = ARRAY['123e4567-e89b-12d3-a456-426614174000'::uuid,"
                        + "'123e4567-e89b-12d3-a456-426614174001'::uuid]",
                "na = ARRAY[1.250,-3.500]",
                "da = ARRAY[DATE '2026-01-02', DATE '2026-02-03']",
                "fa = ARRAY[1.5,-2.25]::double precision[]",
                "tma = ARRAY[TIME '01:02:03.123456', TIME '04:05:06']",
                "tsa = ARRAY[TIMESTAMP '2026-01-02 03:04:05.123456']",
                "tstza = ARRAY[TIMESTAMPTZ '2026-01-02 03:04:05.123456+00']");
    }

    private static void verifyIncrementalRows(Statement st, String schema, String table)
            throws Exception {
        String t = q(schema, table);
        try (ResultSet rs = st.executeQuery("SELECT COUNT(*) FROM " + t)) {
            assertThat(rs.next()).isTrue();
            assertThat(rs.getLong(1)).isEqualTo(4L);
        }
        assertChecks(st, t, 1, "incremental update of row 1",
                "u = '123e4567-e89b-12d3-a456-426614174002'::uuid",
                "j::text = '{\"u\":true}'::json::text",
                "jb = '{\"u\":[9]}'::jsonb",
                "t = TIME '12:34:56.123456'",
                "tz = TIMETZ '12:34:56.123456+05:30'",
                "ts = TIMESTAMP '2027-01-02 12:34:56.123456'",
                "tstz = TIMESTAMPTZ '2027-01-02 12:34:56.123456-03'",
                "ia = ARRAY[9,NULL,8]",
                "ta = ARRAY['after,update','第二行',NULL]",
                "va = ARRAY['v3']::varchar[]", "ba = ARRAY[false]",
                "na = ARRAY[9.999]", "da = ARRAY[DATE '2027-01-02']",
                "fa = ARRAY[-0.5]::double precision[]");
        assertChecks(st, t, 4, "incremental insert of row 4",
                "u IS NULL", "ia IS NULL", "ta IS NULL");
    }

    private static void assertChecks(Statement st, String table, long id, String label,
                                     String... checks) throws Exception {
        StringBuilder sql = new StringBuilder("SELECT ");
        for (int i = 0; i < checks.length; i++) {
            if (i > 0) {
                sql.append(", ");
            }
            sql.append('(').append(checks[i]).append(") AS c").append(i);
        }
        sql.append(" FROM ").append(table).append(" WHERE id = ").append(id);
        try (ResultSet rs = st.executeQuery(sql.toString())) {
            assertThat(rs.next()).as(label + " row present").isTrue();
            for (int i = 0; i < checks.length; i++) {
                assertThat(rs.getBoolean(i + 1))
                        .as(label + " failed check: " + checks[i]).isTrue();
            }
        }
    }

    private DatabaseConfig savedConfig(String name, DatabaseType type, String url,
                                       String schema, String user, String pass, String jar,
                                       ConnectionRole role) {
        DatabaseConfig c = new DatabaseConfig();
        c.setName(name);
        c.setType(type);
        c.setRole(role);
        c.setCustomUrl(url);
        c.setSchemaName(schema);
        c.setUsername(user);
        c.setPassword(crypto.encrypt(pass));
        if (jar != null && !jar.isBlank()) {
            c.setCustomJarPath(jar);
        }
        return configs.save(c);
    }

    private static String q(String schema, String table) {
        return "\"" + schema + "\".\"" + table + "\"";
    }

    private static void dropQuietly(Statement st, String schema, String table) {
        try {
            st.execute("DROP TABLE IF EXISTS " + q(schema, table));
        } catch (Exception ignored) {
            // best effort
        }
    }

    private static String env(String name, String fallback) {
        String value = System.getenv(name);
        return value == null || value.isBlank() ? fallback : value;
    }
}
