package com.qqmu.jync.model;

import java.util.Collections;
import java.util.EnumSet;
import java.util.Map;
import java.util.Set;

import lombok.Getter;

/**
 * Supported database products.
 *
 * <p>{@code family} groups products that share a SQL dialect so that a single
 * {@link com.qqmu.jync.service.converter.SqlDialect} implementation can serve several
 * products (for example 达梦 is Oracle-compatible, and OpenGauss / 人大金仓 are
 * PostgreSQL-compatible).
 *
 * <p>{@link #CUSTOM} carries no built-in driver or URL template: the user supplies the
 * JDBC URL, driver class name and the path to the driver jar, which is loaded at runtime.
 */
@Getter
public enum DatabaseType {

    /**
     * {@code useAffectedRows=true} is load-bearing, not cosmetic. Connector/J otherwise
     * requests found-rows semantics, under which an {@code ON DUPLICATE KEY UPDATE} that leaves
     * a row exactly as it was still reports one affected row. The sync counts rows changed by
     * reading those update counts, so without this flag a re-scan of an unchanged table would
     * report every row as changed.
     *
     * <p>{@code rewriteBatchedStatements=true} is what makes {@code executeBatch()} one network
     * round trip instead of one per row — Connector/J sends each statement of a batch on its own
     * unless told to rewrite it. Every write this product makes to MySQL is an
     * {@code INSERT ... ON DUPLICATE KEY UPDATE}, a shape the rewrite handles, so a first full
     * load would otherwise be capped by round-trip latency no matter how large its batch is.
     * A rewritten batch travels as one packet: keep the full-load batch size moderate on
     * servers with a small {@code max_allowed_packet} (MySQL 5.7 defaults to 4 MB).
     */
    MYSQL("db.type.MYSQL", "com.mysql.cj.jdbc.Driver",
            "jdbc:mysql://%s:%d/%s?useSSL=false&allowPublicKeyRetrieval=true&serverTimezone=UTC"
                    + "&characterEncoding=utf8&useAffectedRows=true&rewriteBatchedStatements=true"
                    // 客户端 PreparedStatement 缓存：CDC apply 与轮询每轮重备同构语句，
                    // 省去重复的客户端解析开销（纯客户端行为，不改_wire 协议）。
                    + "&cachePrepStmts=true&prepStmtCacheSize=1024&prepStmtCacheSqlLimit=16384",
            3306, DialectFamily.MYSQL),

    MARIADB("db.type.MARIADB", "org.mariadb.jdbc.Driver",
            // useAffectedRows: the driver's default (found rows) answers 1 for an
            // ON DUPLICATE KEY UPDATE that changed nothing, which the safety margin's
            // replay would report as an update every idle cycle; affected-rows semantics
            // answer 0 and also give the 1-insert / 2-update classification.
            "jdbc:mariadb://%s:%d/%s?useAffectedRows=true",
            3306, DialectFamily.MYSQL),

    /**
     * Service-name syntax ({@code @//host:port/service}), not the old colon-SID form
     * ({@code @host:port:SID}): the listener registers services, and under 12c+ CDB/PDB a
     * pluggable database has no SID at all, so the colon form dies with ORA-12505
     * ("listener does not currently know of SID") even when host and port are right.
     * Non-CDB instances register a service equal to the database name, so the same
     * "database name" field keeps working for them; truly SID-only setups can still
     * paste a full descriptor into the custom-URL field.
     */
    ORACLE("db.type.ORACLE", "oracle.jdbc.OracleDriver",
            "jdbc:oracle:thin:@//%s:%d/%s",
            1521, DialectFamily.ORACLE),

    /**
     * SQL Server is the one preset whose port may be left blank. A named instance
     * ({@code host\INSTANCE}, or the {@code instanceName} property) is resolved through the
     * SQL Browser service and has no fixed port; substituting the default-instance port
     * 1433 makes every such connection time out. The portless template is used only when
     * the user clears the port field — an explicit port still wins.
     */
    SQLSERVER("db.type.SQLSERVER", "com.microsoft.sqlserver.jdbc.SQLServerDriver",
            "jdbc:sqlserver://%s:%d;databaseName=%s;encrypt=false;trustServerCertificate=true;sendStringParametersAsUnicode=false",
            "jdbc:sqlserver://%s;databaseName=%s;encrypt=false;trustServerCertificate=true;sendStringParametersAsUnicode=false",
            1433, DialectFamily.SQLSERVER),

    DB2("db.type.DB2", "com.ibm.db2.jcc.DB2Driver",
            "jdbc:db2://%s:%d/%s",
            50000, DialectFamily.DB2),

    POSTGRESQL("db.type.POSTGRESQL", "org.postgresql.Driver",
            "jdbc:postgresql://%s:%d/%s?reWriteBatchedInserts=true&preparedStatementCacheQueries=1024",
            5432, DialectFamily.POSTGRES),

    OPENGAUSS("db.type.OPENGAUSS", "org.opengauss.Driver",
            "jdbc:opengauss://%s:%d/%s?reWriteBatchedInserts=true&preparedStatementCacheQueries=1024",
            5432, DialectFamily.POSTGRES),

    /**
     * Huawei's commercial GaussDB, which is not openGauss under another name: it ships its
     * own driver ({@code gaussdbjdbc.jar}) and URL prefix. Connecting it as CUSTOM would
     * place it in the GENERIC family, losing the PostgreSQL type mapping and metadata
     * reader, so it gets a preset of its own. The driver is not redistributable, hence the
     * external-jar path. The default port is the usual GaussDB instance port; deployments
     * with a different one edit the field.
     *
     * <p>{@code blobMode=off} is added when the URL is assembled (see
     * {@code DataSourceManager}), not here, so a custom {@code jdbc:gaussdb:} URL gets it
     * too; an explicit operator setting wins.
     */
    GAUSSDB("db.type.GAUSSDB", "com.huawei.gaussdb.jdbc.Driver",
            "jdbc:gaussdb://%s:%d/%s?reWriteBatchedInserts=true&preparedStatementCacheQueries=1024",
            8000, DialectFamily.POSTGRES),

    // No path segment: the DM driver treats the URL path as a SCHEMA and rejects the
    // connection with "无效的模式名[DAMENG]" when the user puts the database name there.
    // The schema Jync reads is the connection's schemaName, exactly as for every product.
    DM("db.type.DM", "dm.jdbc.driver.DmDriver",
            "jdbc:dm://%s:%d",
            5236, DialectFamily.ORACLE),

    KINGBASE("db.type.KINGBASE", "com.kingbase8.Driver",
            "jdbc:kingbase8://%s:%d/%s?reWriteBatchedInserts=true&preparedStatementCacheQueries=1024",
            54321, DialectFamily.POSTGRES),

    /**
     * MySQL-mode tenants. The same driver reaches Oracle-mode tenants, but the dialect
     * does not follow, so an Oracle-mode deployment belongs in a CUSTOM connection with
     * an Oracle-family URL rather than this preset. Default port is the OBProxy port;
     * a direct observer connection uses 2881.
     */
    OCEANBASE("db.type.OCEANBASE", "com.oceanbase.jdbc.Driver",
            // 与 MySQL 预设同两个开关：OceanBase 驱动（MariaDB Connector 系）默认
            // rewriteBatchedStatements=false，executeBatch 会逐行发送，全量装载被
            // 往返延迟掐死；useAffectedRows 默认 false（found-rows），ODKU 未改行的
            // 会报 1，既污染增量计数也拿不到 1/2/0 分类。两个都是纯客户端行为。
            "jdbc:oceanbase://%s:%d/%s?useAffectedRows=true&rewriteBatchedStatements=true",
            2883, DialectFamily.MYSQL),

    /**
     * Speaks the MySQL protocol and its vendor points users at the standard Connector/J,
     * so this preset reuses the bundled MySQL driver instead of the third-party
     * repackaged "TiDB driver" that circulates on Maven Central.
     */
    TIDB("db.type.TIDB", "com.mysql.cj.jdbc.Driver",
            "jdbc:mysql://%s:%d/%s?useSSL=false&allowPublicKeyRetrieval=true&serverTimezone=UTC"
                    + "&characterEncoding=utf8&useAffectedRows=true&rewriteBatchedStatements=true"
                    // 客户端 PreparedStatement 缓存：CDC apply 与轮询每轮重备同构语句，
                    // 省去重复的客户端解析开销（纯客户端行为，不改_wire 协议）。
                    + "&cachePrepStmts=true&prepStmtCacheSize=1024&prepStmtCacheSqlLimit=16384",
            4000, DialectFamily.MYSQL),

    /**
     * ZTE GoldenDB speaks the MySQL protocol, and ZTE's own connection examples use the
     * standard Connector/J with a {@code jdbc:mysql://} URL, so this preset reuses the
     * bundled MySQL driver. The default port is the compute node / DBProxy port that
     * applications connect to in a distributed deployment; single-node deployments and
     * proxies mapped to 3306 just edit the port. A deployment that mandates the vendor's
     * own driver ({@code com.goldendb.jdbc.Driver}, {@code jdbc:goldendb://}) keeps this
     * preset: switch on the vendor-driver option on the connection form and fill in the
     * URL, jar path and driver class.
     */
    GOLDENDB("db.type.GOLDENDB", "com.mysql.cj.jdbc.Driver",
            "jdbc:mysql://%s:%d/%s?useSSL=false&allowPublicKeyRetrieval=true&serverTimezone=UTC"
                    + "&characterEncoding=utf8&useAffectedRows=true&rewriteBatchedStatements=true"
                    // 客户端 PreparedStatement 缓存：CDC apply 与轮询每轮重备同构语句，
                    // 省去重复的客户端解析开销（纯客户端行为，不改_wire 协议）。
                    + "&cachePrepStmts=true&prepStmtCacheSize=1024&prepStmtCacheSqlLimit=16384",
            8880, DialectFamily.MYSQL),

    /**
     * Tencent Cloud TDSQL, <b>MySQL edition</b>: the vended protocol is MySQL, so the
     * bundled Connector/J connects it and the MYSQL family supplies dialect and metadata.
     * The console may assign a non-default port (53306 is common); edit the port field.
     * TDSQL's PostgreSQL edition belongs to the POSTGRESQL preset — one preset cannot cover
     * two protocols without failing the connection with a protocol error.
     */
    TDSQL("db.type.TDSQL", "com.mysql.cj.jdbc.Driver",
            "jdbc:mysql://%s:%d/%s?useSSL=false&allowPublicKeyRetrieval=true&serverTimezone=UTC"
                    + "&characterEncoding=utf8&useAffectedRows=true&rewriteBatchedStatements=true"
                    // 客户端 PreparedStatement 缓存：CDC apply 与轮询每轮重备同构语句，
                    // 省去重复的客户端解析开销（纯客户端行为，不改_wire 协议）。
                    + "&cachePrepStmts=true&prepStmtCacheSize=1024&prepStmtCacheSqlLimit=16384",
            3306, DialectFamily.MYSQL),

    /**
     * Alibaba Cloud PolarDB, <b>MySQL edition</b>: same reasoning as {@link #TDSQL}.
     * PolarDB's PostgreSQL edition uses the POSTGRESQL preset; the Oracle-compatible
     * edition is a PostgreSQL-protocol product with its own driver
     * ({@code com.aliyun.polardb2.Driver}) and belongs in CUSTOM.
     */
    POLARDB("db.type.POLARDB", "com.mysql.cj.jdbc.Driver",
            "jdbc:mysql://%s:%d/%s?useSSL=false&allowPublicKeyRetrieval=true&serverTimezone=UTC"
                    + "&characterEncoding=utf8&useAffectedRows=true&rewriteBatchedStatements=true"
                    // 客户端 PreparedStatement 缓存：CDC apply 与轮询每轮重备同构语句，
                    // 省去重复的客户端解析开销（纯客户端行为，不改_wire 协议）。
                    + "&cachePrepStmts=true&prepStmtCacheSize=1024&prepStmtCacheSqlLimit=16384",
            3306, DialectFamily.MYSQL),

    /**
     * 万里 GreatDB states full compatibility with the native MySQL access interface, and its
     * own development guide connects with Connector/J, so this preset reuses the bundled
     * MySQL driver. The vendor driver ({@code com.greatdb.cj.jdbc.Driver},
     * {@code jdbc:greatdb://}) is supplied through the form's vendor-driver option; GM/TLS
     * deployments that also need extra URL parameters stay in this preset because the URL
     * field accepts them.
     */
    GREATDB("db.type.GREATDB", "com.mysql.cj.jdbc.Driver",
            "jdbc:mysql://%s:%d/%s?useSSL=false&allowPublicKeyRetrieval=true&serverTimezone=UTC"
                    + "&characterEncoding=utf8&useAffectedRows=true&rewriteBatchedStatements=true"
                    // 客户端 PreparedStatement 缓存：CDC apply 与轮询每轮重备同构语句，
                    // 省去重复的客户端解析开销（纯客户端行为，不改_wire 协议）。
                    + "&cachePrepStmts=true&prepStmtCacheSize=1024&prepStmtCacheSqlLimit=16384",
            3306, DialectFamily.MYSQL),

    /**
     * UnionPay UPDRDB is compatible with MySQL 5.7 protocol; its documentation connects an
     * instance with any generic MySQL client or JDBC driver, so the bundled Connector/J and
     * the MYSQL family apply unchanged.
     */
    UPDRDB("db.type.UPDRDB", "com.mysql.cj.jdbc.Driver",
            "jdbc:mysql://%s:%d/%s?useSSL=false&allowPublicKeyRetrieval=true&serverTimezone=UTC"
                    + "&characterEncoding=utf8&useAffectedRows=true&rewriteBatchedStatements=true"
                    // 客户端 PreparedStatement 缓存：CDC apply 与轮询每轮重备同构语句，
                    // 省去重复的客户端解析开销（纯客户端行为，不改_wire 协议）。
                    + "&cachePrepStmts=true&prepStmtCacheSize=1024&prepStmtCacheSqlLimit=16384",
            3306, DialectFamily.MYSQL),

    /**
     * Transwarp KunDB exposes a MySQL-protocol mode, which is the only mode this preset
     * covers; an Oracle-mode deployment uses CUSTOM with an Oracle-family URL. The JDBC
     * port depends on the deployment (9669 is the documented JDBC default, 2.1.x behind
     * KunGate commonly listens on 15307), so the form's port field is expected to be edited.
     */
    KUNDB("db.type.KUNDB", "com.mysql.cj.jdbc.Driver",
            "jdbc:mysql://%s:%d/%s?useSSL=false&allowPublicKeyRetrieval=true&serverTimezone=UTC"
                    + "&characterEncoding=utf8&useAffectedRows=true&rewriteBatchedStatements=true"
                    // 客户端 PreparedStatement 缓存：CDC apply 与轮询每轮重备同构语句，
                    // 省去重复的客户端解析开销（纯客户端行为，不改_wire 协议）。
                    + "&cachePrepStmts=true&prepStmtCacheSize=1024&prepStmtCacheSqlLimit=16384",
            9669, DialectFamily.MYSQL),

    /**
     * Ping An RASESQL is fully compatible with PostgreSQL 13/15, so the bundled PostgreSQL
     * driver, dialect and metadata reader apply unchanged.
     */
    RASESQL("db.type.RASESQL", "org.postgresql.Driver",
            "jdbc:postgresql://%s:%d/%s?reWriteBatchedInserts=true&preparedStatementCacheQueries=1024",
            5432, DialectFamily.POSTGRES),

    /**
     * Dongfang Jinxin SeaboxSQL supports the PostgreSQL syntax and driver ecosystem; its
     * documentation gives 5432 as the default service port. SeaBoxMPP is an MPP product
     * built from several SeaboxSQL instances and is reached through the same protocol.
     */
    SEABOXSQL("db.type.SEABOXSQL", "org.postgresql.Driver",
            "jdbc:postgresql://%s:%d/%s?reWriteBatchedInserts=true&preparedStatementCacheQueries=1024",
            5432, DialectFamily.POSTGRES),

    HIGHGO("db.type.HIGHGO", "com.highgo.jdbc.Driver",
            "jdbc:highgo://%s:%d/%s?reWriteBatchedInserts=true&preparedStatementCacheQueries=1024",
            5866, DialectFamily.POSTGRES),

    VASTBASE("db.type.VASTBASE", "cn.com.vastbase.Driver",
            // PG 派生的驱动：与其余 PG 族预设同开批重写，未知属性最坏被忽略。
            "jdbc:vastbase://%s:%d/%s?reWriteBatchedInserts=true&preparedStatementCacheQueries=1024",
            5432, DialectFamily.POSTGRES),

    /**
     * Oracle-compatible: unquoted identifiers fold to upper case and MERGE upserts apply,
     * so it joins the Oracle dialect family. The URL prefix is {@code jdbc:yasdb:},
     * not {@code jdbc:yashandb:} — verified against the driver itself.
     */
    YASHANDB("db.type.YASHANDB", "com.yashandb.jdbc.Driver",
            "jdbc:yasdb://%s:%d/%s",
            1688, DialectFamily.ORACLE),

    GBASE("db.type.GBASE", "com.gbase.jdbc.Driver",
            "jdbc:gbase://%s:%d/%s",
            5258, DialectFamily.MYSQL),

    OSCAR("db.type.OSCAR", "com.oscar.Driver",
            "jdbc:oscar://%s:%d/%s",
            2003, DialectFamily.POSTGRES),

    /**
     * SAP HANA: its own SQL dialect, reachable only through SAP's {@code ngdbc.jar}, which is
     * not redistributable. The driver is on Maven Central
     * ({@code com.sap.cloud.db.jdbc:ngdbc}) but is still supplied by the user, not bundled.
     * The database name travels as a URL property ({@code ?databaseName=}), not a path
     * segment. HANA's grammar is close enough to ANSI to reuse the shared DDL scaffolding,
     * but it rejects the SQL:2008 pagination tail, the ANSI column-alter forms and
     * {@code DROP … IF EXISTS}, so it has a family of its own.
     */
    HANA("db.type.HANA", "com.sap.db.jdbc.Driver",
            "jdbc:sap://%s:%d/?databaseName=%s",
            30015, DialectFamily.HANA),

    /**
     * Apache Doris speaks the MySQL wire protocol, so its frontend query port (9030) accepts
     * the bundled Connector/J. GENERIC, not MYSQL: the MySQL dialect's DDL suffix
     * ({@code ENGINE=InnoDB DEFAULT CHARSET=utf8mb4}) is invalid in Doris, and upsert
     * semantics differ from MySQL's. As an ETL connection the customer writes the extraction
     * and load SQL that fits their table model.
     */
    DORIS("db.type.DORIS", "com.mysql.cj.jdbc.Driver",
            "jdbc:mysql://%s:%d/%s?useSSL=false&allowPublicKeyRetrieval=true&serverTimezone=UTC"
                    + "&characterEncoding=utf8&rewriteBatchedStatements=true",
            9030, DialectFamily.GENERIC),

    /**
     * ClickHouse through its official JDBC driver over the HTTP port (8123; deployments that
     * expose only the native port 9000 edit the field). GENERIC: ClickHouse SQL is its own
     * dialect and takes none of the DDL or upsert statements the full-sync engine emits, so
     * this preset is for ETL.
     */
    CLICKHOUSE("db.type.CLICKHOUSE", "com.clickhouse.jdbc.ClickHouseDriver",
            "jdbc:clickhouse://%s:%d/%s",
            8123, DialectFamily.GENERIC),

    /**
     * Apache Hive via HiveServer2 ({@code hive-jdbc} plus the Hadoop client jars, too large to
     * bundle). GENERIC: HiveQL departs from every family here (no transactions or upsert in
     * the common setups), so it is an ETL source or target driven by the customer's SQL.
     */
    HIVE("db.type.HIVE", "org.apache.hive.jdbc.HiveDriver",
            "jdbc:hive2://%s:%d/%s",
            10000, DialectFamily.GENERIC),

    /**
     * Apache Impala through Cloudera's driver, on the Impala daemon's HS2-compatible port.
     * GENERIC for the same reason as Hive: the dialect and its write semantics are not those
     * of any family, so only ETL uses it.
     */
    IMPALA("db.type.IMPALA", "com.cloudera.impala.jdbc.Driver",
            "jdbc:impala://%s:%d/%s",
            21050, DialectFamily.GENERIC),

    /**
     * TDengine 3.x through the official WebSocket JDBC driver on the REST port (6041).
     * GENERIC: its DDL, upsert and UPDATE semantics belong to no relational family, so the
     * preset takes part in real-time sync as a polling source and otherwise serves ETL.
     * The official {@code -dist} jar (about 25.6 MB, bundling Netty and friends) is supplied
     * by the user and never shipped in the distribution.
     */
    TDENGINE("db.type.TDENGINE", "com.taosdata.jdbc.ws.WebSocketDriver",
            "jdbc:TAOS-WS://%s:%d/%s",
            6041, DialectFamily.GENERIC),

    /**
     * Apache IoTDB 2.0 through its official JDBC driver on the RPC port (6667). GENERIC: the
     * table model's (time, TAG) identity, INSERT-as-upsert and absence of transactions belong
     * to no relational family, so the preset takes part in real-time sync as a polling source
     * only and is not an ETL target yet. The JDBC URL pins {@code sql_dialect=table}; the
     * tree model is not covered. The all-in-one {@code iotdb-jdbc-2.0.10-jar-with-dependencies.jar}
     * (about 22.8 MB, bundling Thrift and friends) is supplied by the user and never shipped
     * in the distribution.
     */
    IOTDB("db.type.IOTDB", "org.apache.iotdb.jdbc.IoTDBDriver",
            "jdbc:iotdb://%s:%d/%s?sql_dialect=table",
            6667, DialectFamily.GENERIC),

    /**
     * Elasticsearch SQL, read-only by nature: the X-Pack SQL JDBC driver answers queries but
     * cannot INSERT, so this connection is an ETL <em>source</em>. The endpoint has no
     * database name — the third format argument is not part of the template, and
     * {@link String#format} ignores extras. GENERIC, like the other engines here.
     */
    ELASTICSEARCH("db.type.ELASTICSEARCH", "org.elasticsearch.xpack.sql.jdbc.EsDriver",
            "jdbc:es://http://%s:%d",
            9200, DialectFamily.GENERIC),

    /**
     * MongoDB through MongoDB's Atlas SQL JDBC driver — the only JDBC access MongoDB offers.
     * There is no relational driver for a standalone {@code mongod}, and the former BI
     * Connector (which spoke the MySQL protocol) is end-of-life, so this preset connects to
     * the SQL interface of MongoDB Atlas. Two differences from every relational preset are
     * handled in {@link com.qqmu.jync.service.connection.DataSourceManager}: the database is a
     * JDBC property rather than a URL path (the driver rejects a database path in the URL),
     * and an Atlas host is normally addressed without a port, so a blank port keeps the
     * port-less template. The driver is a ~40 MB external jar, not bundled.
     */
    MONGODB("db.type.MONGODB", "com.mongodb.jdbc.MongoDriver",
            "jdbc:mongodb://%s:%d",
            "jdbc:mongodb://%s",
            27017, DialectFamily.GENERIC),

    /**
     * MongoDB through the native synchronous driver, for self-hosted Community {@code mongod}
     * and replica sets that expose no JDBC endpoint. The driver is bundled (about 2.2 MB with
     * its bson/core dependencies) and is not a {@link java.sql.Driver}: this preset carries no
     * driver class, and every JDBC-shaped path — {@code DataSourceManager}, the full-sync
     * engine and the ETL target role — refuses it. Only the ETL source adapter uses it.
     *
     * <p>Unlike {@link #MONGODB} (Atlas SQL, whose URL is just a host) the database is a URI
     * path segment, so the template takes the database name.
     */
    MONGODB_NATIVE("db.type.MONGODB_NATIVE", null, "mongodb://%s:%d/%s",
            27017, DialectFamily.GENERIC),

    /**
     * GENERIC, not MYSQL: H2 only understands MySQL syntax when explicitly started with
     * {@code MODE=MySQL}, and the MySQL dialect's DDL suffix
     * ({@code ENGINE=InnoDB DEFAULT CHARSET=utf8mb4}) is rejected by a default-mode H2.
     * The generic dialect emits standard SQL that H2 accepts in any mode.
     */
    H2("db.type.H2", "org.h2.Driver",
            "jdbc:h2:tcp://%s:%d/%s",
            9092, DialectFamily.GENERIC),

    CUSTOM("db.type.CUSTOM", null, null, 0, DialectFamily.GENERIC);

    /**
     * Products that ship their own JDBC driver which is <em>not</em> redistributed here, while
     * a bundled substitute still connects them: the vendor driver is optional, so the form
     * offers it behind a switch instead of demanding a jar.
     *
     * <p>Deliberately narrow. A preset whose driver is bundled (达梦, Kingbase, openGauss,
     * OceanBase, HighGo, Vastbase, YashanDB, ...) has nothing to fill in and gets no card,
     * and neither has a product whose official access already is the bundled driver
     * (TiDB, TDSQL, PolarDB, UPDRDB, KunDB, RASESQL, SeaboxSQL). Presets that cannot connect
     * at all without a jar (GaussDB, GBase, Oscar, DB2) are detected from the classpath and
     * get a required card instead.
     */
    private static final Set<DatabaseType> OPTIONAL_VENDOR_DRIVER_PRESETS =
            Collections.unmodifiableSet(EnumSet.of(GOLDENDB, GREATDB));

    /** Whether the connection form offers an <em>optional</em> vendor URL / jar / class override. */
    public boolean supportsVendorDriver() {
        return OPTIONAL_VENDOR_DRIVER_PRESETS.contains(this);
    }

    /**
     * The exact jar file the vendor publishes for presets whose driver is not bundled.
     *
     * <p>The connection form used to show one placeholder for every product
     * ({@code gbase-jdbc.jar}), which is a file no vendor actually ships: TDengine's plain
     * jar lacks Netty ({@code -dist} bundles it), Hive's plain jar lacks the Hadoop client
     * ({@code -standalone} bundles it), and the MongoDB SQL driver's plain jar lacks its
     * dependencies ({@code -all} bundles them). A user who follows the old placeholder
     * downloads a jar the driver loader accepts and the class loader then fails on. These
     * names are the recommendation; any path the user types still wins.
     *
     * <p>Versions follow the row measured in {@code docs/verification-matrix.md} where one
     * exists (TDengine 3.10.0, ClickHouse 0.11.0, Elasticsearch 7.17.22), otherwise the
     * current vendor release. A bundled-driver preset (and CUSTOM, and the optional
     * vendor-driver presets that default to the bundled Connector/J) answers {@code null}.
     */
    private static final Map<DatabaseType, String> DRIVER_JAR_HINTS = Map.ofEntries(
            Map.entry(GAUSSDB, "gaussdbjdbc.jar"),
            Map.entry(GBASE, "gbase-connector-java-9.5.3.0-build1-bin.jar"),
            Map.entry(OSCAR, "oscarJDBC.jar"),
            Map.entry(HANA, "ngdbc-2.30.12.jar"),
            Map.entry(CLICKHOUSE, "clickhouse-jdbc-0.11.0-all.jar"),
            Map.entry(HIVE, "hive-jdbc-3.1.3-standalone.jar"),
            Map.entry(IMPALA, "ImpalaJDBC42.jar"),
            Map.entry(ELASTICSEARCH, "x-pack-sql-jdbc-7.17.22.jar"),
            Map.entry(MONGODB, "mongodb-jdbc-4.0.3-all.jar"),
            Map.entry(TDENGINE, "taos-jdbcdriver-3.10.0-dist.jar"),
            Map.entry(IOTDB, "iotdb-jdbc-2.0.10-jar-with-dependencies.jar"));

    /** Recommended vendor jar file name, or {@code null} when the driver is bundled. */
    public String driverJarHint() {
        return DRIVER_JAR_HINTS.get(this);
    }

    /**
     * i18n key for the human label, not the label itself.
     *
     * <p>These used to be hardcoded bilingual literals — "达梦 DM", "自定义 Custom" — on the
     * theory that showing both languages suits either reader. It does not: an English user saw
     * Chinese text on every connection form, and because a literal needs no lookup it resolved
     * cleanly and never tripped the bundle guard. The domestic products now carry their own
     * English brand in {@code messages.properties} (DAMENG, KingBase, HighGo…) and their Chinese
     * name in {@code messages_zh_CN.properties}, which is what each reader expects.
     */
    private final String messageKey;

    private final String driverClassName;
    private final String urlTemplate;
    /** Template without a port, for products where a blank port is meaningful. */
    private final String portlessUrlTemplate;
    private final int defaultPort;
    private final DialectFamily family;

    /**
     * Presets with no log-based CDC. They take part in real-time sync as polling / full-compare
     * sources only: the read path is plain SELECT, which they all speak, while the write path
     * (DDL, keyed upsert, delete) has no equivalent on them.
     */
    private static final Set<DatabaseType> POLLING_ONLY_SOURCES =
            Collections.unmodifiableSet(EnumSet.of(
                    DORIS, CLICKHOUSE, HIVE, IMPALA, TDENGINE, IOTDB, ELASTICSEARCH, MONGODB));

    DatabaseType(String messageKey, String driverClassName, String urlTemplate,
                 int defaultPort, DialectFamily family) {
        this(messageKey, driverClassName, urlTemplate, null, defaultPort, family);
    }

    DatabaseType(String messageKey, String driverClassName, String urlTemplate,
                 String portlessUrlTemplate, int defaultPort, DialectFamily family) {
        this.messageKey = messageKey;
        this.driverClassName = driverClassName;
        this.urlTemplate = urlTemplate;
        this.portlessUrlTemplate = portlessUrlTemplate;
        this.defaultPort = defaultPort;
        this.family = family;
    }

    public boolean isCustom() {
        return this == CUSTOM;
    }

    /**
     * Whether this product can be the source of a real-time sync project.
     *
     * <p>The engine decides structure, type mapping, upsert form and schema folding from the
     * {@link DialectFamily}; a product outside every family (H2, or a CUSTOM connection whose
     * family was never declared) leaves it guessing with generic ANSI SQL. Those products stay
     * out of real-time projects and remain usable in ETL, where the customer supplies the
     * extraction SQL and Jync only copies rows.
     *
     * <p>The eight {@linkplain #POLLING_ONLY_SOURCES polling-only engines} are the exception, and
     * only as a source: reading needs nothing more than quoting and pagination, which their
     * read-only dialects supply.
     */
    public boolean supportsSyncSource() {
        return family != DialectFamily.GENERIC || POLLING_ONLY_SOURCES.contains(this);
    }

    /**
     * Whether this product can be the target of a real-time sync project. The polling-only
     * engines are deliberately excluded: a target needs CREATE TABLE, a keyed upsert and
     * DELETE, and none of them has all three.
     */
    public boolean supportsSyncTarget() {
        return family != DialectFamily.GENERIC;
    }

    /** True for the eight engine presets that may only ever be a sync source. */
    public boolean pollingOnlySource() {
        return POLLING_ONLY_SOURCES.contains(this);
    }

    /**
     * Either-role compatibility alias. Prefer {@link #supportsSyncSource()} or
     * {@link #supportsSyncTarget()} at call sites that care which role is being filled.
     */
    public boolean supportsFullSync() {
        return supportsSyncSource() || supportsSyncTarget();
    }

    /**
     * Whether this product can be the target of an ETL task.
     *
     * <p>Elasticsearch's and MongoDB's SQL interfaces are read-only: they answer {@code SELECT}
     * and refuse every DML statement. The native MongoDB preset is likewise source-only — the
     * ETL engine writes through JDBC and it has no JDBC endpoint at all. A task pointed at one
     * of them as its target would save cleanly and then fail on its first write, so all three
     * are refused up front. Apache IoTDB is refused for now as well: its table model has no
     * relational CREATE TABLE / UPDATE / UPSERT forms that Jync's ETL target path emits, and
     * the write path is deliberately out of the first read-only integration. Every other
     * preset — including the analytic engines that are ETL-only — can at least receive writes.
     */
    public boolean supportsEtlTarget() {
        return this != ELASTICSEARCH && this != MONGODB && this != MONGODB_NATIVE
                && this != IOTDB;
    }

    /**
     * Whether this preset connects through a {@link java.sql.Driver}, whether bundled or
     * user-supplied. {@link #CUSTOM} and {@link #MONGODB_NATIVE} return false: the former
     * gets its driver from the form, the latter speaks the Mongo wire protocol through the
     * native synchronous client and never touches JDBC.
     */
    public boolean hasJdbcDriver() {
        return driverClassName != null && !driverClassName.isBlank();
    }

    /**
     * Whether leaving the port blank is a supported choice that must be preserved.
     *
     * <p>Only products with a {@link #portlessUrlTemplate} qualify. For everything else a
     * blank port still means "use the preset default", so the form and the save path keep
     * substituting it.
     */
    public boolean allowsBlankPort() {
        return portlessUrlTemplate != null;
    }

    /**
     * Whether a batched upsert against this target reports enough detail in its JDBC update
     * counts to tell an inserted row from an updated one.
     *
     * <p>MySQL does, and only because {@link #MYSQL}'s URL asks for affected-rows semantics:
     * {@code ON DUPLICATE KEY UPDATE} then answers 1 for an insert, 2 for an update that
     * changed something, and 0 for a row already holding identical values.
     *
     * <p>Every other target here answers 1 for both cases — PostgreSQL's
     * {@code ON CONFLICT DO UPDATE} and the {@code MERGE} statements used by Oracle, SQL Server
     * and DB2 all rewrite the row without saying whether it was already there. MariaDB
     * qualifies through its own Connector/J, which the preset URL also points at
     * affected-rows semantics (verified by {@code MariaDbPollingIT}).
     */
    public boolean upsertCountsDistinguishInsertFromUpdate() {
        // Every preset whose URL carries useAffectedRows=true qualifies: TiDB, GoldenDB,
        // TDSQL, PolarDB, the three domestic MySQL-compatible presets and MariaDB all report
        // 1/2/0 from ON DUPLICATE KEY UPDATE exactly like MySQL.
        return urlTemplate != null && urlTemplate.contains("useAffectedRows=true");
    }

    /**
     * Whether the bundled driver for this preset is MySQL Connector/J, whose result-set
     * streaming requires the {@link Integer#MIN_VALUE} fetch-size sentinel.
     *
     * <p>MariaDB is the exception: it has its own Connector/J, which rejects any negative
     * fetch size with "invalid fetch size" and streams on an ordinary positive one. The
     * rule lives here rather than in a dialect because it follows the driver, not the SQL.
     */
    public boolean needsConnectorJStreamingSentinel() {
        return this != MARIADB && getFamily() == DialectFamily.MYSQL;
    }

    /**
     * Whether this product's driver reports a {@code TINYINT(1)} column as a boolean even
     * though the column is an ordinary 1-byte integer holding 0..127.
     *
     * <p>Connector/J's {@code tinyInt1isBit} default does this; Docker 实测 (mysql 8.4.11 +
     * Connector/J 8.0.33) shows {@code getObject} answering {@code Boolean} while
     * {@code getInt} answers the stored 5, and mariadb-java-client 3.5.10 reports the same
     * column as jdbc {@code BOOLEAN}. Every MySQL-protocol preset therefore answers true,
     * and so does Doris — it speaks the protocol through the bundled Connector/J while
     * carrying {@link DialectFamily#GENERIC} because its DDL and upsert are its own.
     *
     * <p>{@code DataSourceManager.buildJdbcUrl} already forces {@code tinyInt1isBit=false}
     * on {@code jdbc:mysql:} / {@code jdbc:mariadb:} URLs, so the read and bind paths no
     * longer meet the collapsed value on those drivers. This predicate stays as the
     * fallback for the URLs the option cannot cover: vendor drivers that speak the protocol
     * but do not define the property (OceanBase, GBase), and connections opened outside the
     * manager.
     *
     * <p>Products whose own {@code BIT}/{@code BOOLEAN} really is 0/1 (PostgreSQL,
     * SQL Server, H2, Oracle 23c, HANA) answer false: their boolean values must stay
     * booleans.
     */
    public boolean tinyIntOneIsNumeric() {
        return this == DORIS || getFamily() == DialectFamily.MYSQL;
    }

    public static DatabaseType fromName(String name) {
        if (name == null || name.isBlank()) {
            return CUSTOM;
        }
        for (DatabaseType t : values()) {
            if (t.name().equalsIgnoreCase(name.trim())) {
                return t;
            }
        }
        return CUSTOM;
    }

    /**
     * A preset that speaks the given family, standing in for it wherever a family-aware
     * decision is made from a {@link DatabaseType} (type mapping, DDL, schema folding,
     * identity reseed). Null for {@code GENERIC}, {@code CUSTOM} and null: none of them has
     * a preset to represent it, so the generic behavior stays in charge.
     */
    public static DatabaseType representativeOf(DialectFamily family) {
        if (family == null) {
            return null;
        }
        switch (family) {
            case ORACLE:
                return ORACLE;
            case MYSQL:
                return MYSQL;
            case POSTGRES:
                return POSTGRESQL;
            case SQLSERVER:
                return SQLSERVER;
            case DB2:
                return DB2;
            case HANA:
                return HANA;
            default:
                return null;
        }
    }

    /** SQL dialect groupings. Several products map onto one family. */
    public enum DialectFamily {
        MYSQL, ORACLE, POSTGRES, SQLSERVER, DB2, HANA, GENERIC
    }
}
