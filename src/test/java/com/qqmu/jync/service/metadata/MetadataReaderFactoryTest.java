package com.qqmu.jync.service.metadata;

import static org.assertj.core.api.Assertions.assertThat;

import java.util.List;

import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import com.qqmu.jync.model.DatabaseType;

/**
 * Each product family stores view text and routine bodies in its own catalogs; a type that
 * silently lands on the JDBC-only generic reader keeps tables and indexes but loses view
 * definitions (INFORMATION_SCHEMA only) and all routine bodies. Every type with a family
 * reader must be routed to it.
 */
class MetadataReaderFactoryTest {

    private final MetadataReaderFactory factory = new MetadataReaderFactory(List.of(
            new MySQLMetadataReader(),
            new PostgresMetadataReader(),
            new OracleMetadataReader(),
            new SqlServerMetadataReader(),
            new Db2MetadataReader(),
            new HanaMetadataReader(),
            new KeylessEngineMetadataReader(),
            new TdengineMetadataReader(),
            new IotdbMetadataReader(),
            new GenericMetadataReader()));

    @Test
    @DisplayName("MySQL 协议系（含 OceanBase、TiDB、GBase、GoldenDB、TDSQL、PolarDB、"
            + "万里 GreatDB、银联 UPDRDB、星环 KunDB）走 MySQL 读取器")
    void mysqlProtocolTypesGetTheMysqlReader() {
        for (DatabaseType type : List.of(DatabaseType.MYSQL, DatabaseType.MARIADB,
                DatabaseType.GBASE, DatabaseType.OCEANBASE, DatabaseType.TIDB,
                DatabaseType.GOLDENDB, DatabaseType.TDSQL, DatabaseType.POLARDB,
                DatabaseType.GREATDB, DatabaseType.UPDRDB, DatabaseType.KUNDB)) {
            assertThat(factory.forType(type))
                    .as("%s 应路由到 MySQLMetadataReader", type)
                    .isInstanceOf(MySQLMetadataReader.class);
        }
    }

    @Test
    @DisplayName("PostgreSQL 系（含 openGauss、华为 GaussDB、瀚高、海量、平安 RASESQL、"
            + "东方金信 SeaboxSQL）走 PostgreSQL 读取器")
    void postgresDerivedTypesGetThePostgresReader() {
        for (DatabaseType type : List.of(DatabaseType.POSTGRESQL, DatabaseType.OPENGAUSS,
                DatabaseType.GAUSSDB, DatabaseType.KINGBASE, DatabaseType.OSCAR,
                DatabaseType.HIGHGO, DatabaseType.VASTBASE,
                DatabaseType.RASESQL, DatabaseType.SEABOXSQL)) {
            assertThat(factory.forType(type))
                    .as("%s 应路由到 PostgresMetadataReader", type)
                    .isInstanceOf(PostgresMetadataReader.class);
        }
    }

    @Test
    @DisplayName("Oracle 字典系（达梦、崖山）走 Oracle 读取器")
    void oracleDictionaryTypesGetTheOracleReader() {
        for (DatabaseType type : List.of(DatabaseType.ORACLE, DatabaseType.DM,
                DatabaseType.YASHANDB)) {
            assertThat(factory.forType(type))
                    .as("%s 应路由到 OracleMetadataReader", type)
                    .isInstanceOf(OracleMetadataReader.class);
        }
    }

    @Test
    @DisplayName("SQL Server 与 DB2 各走专属读取器")
    void sqlServerAndDb2GetTheirOwnReaders() {
        assertThat(factory.forType(DatabaseType.SQLSERVER))
                .isInstanceOf(SqlServerMetadataReader.class);
        assertThat(factory.forType(DatabaseType.DB2))
                .isInstanceOf(Db2MetadataReader.class);
    }

    @Test
    @DisplayName("TDengine 走 information_schema 读取器")
    void tdengineGetsItsOwnReader() {
        assertThat(factory.forType(DatabaseType.TDENGINE))
                .isInstanceOf(TdengineMetadataReader.class);
    }

    @Test
    @DisplayName("Apache IoTDB 走表模型字典读取器")
    void iotdbGetsItsOwnReader() {
        assertThat(factory.forType(DatabaseType.IOTDB))
                .isInstanceOf(IotdbMetadataReader.class);
    }

    @Test
    @DisplayName("SAP HANA 走字典读取器，声明 HANA 家族的 CUSTOM 也一样")
    void hanaGetsItsOwnReader() {
        assertThat(factory.forType(DatabaseType.HANA)).isInstanceOf(HanaMetadataReader.class);
        assertThat(factory.forType(DatabaseType.CUSTOM, DatabaseType.DialectFamily.HANA))
                .isInstanceOf(HanaMetadataReader.class);
    }

    @Test
    @DisplayName("六个分析型 / 搜索型引擎走无主键读取器，其余仍落到通用读取器")
    void pollingOnlyEnginesGetTheKeylessReader() {
        for (DatabaseType type : List.of(DatabaseType.DORIS, DatabaseType.CLICKHOUSE,
                DatabaseType.HIVE, DatabaseType.IMPALA,
                DatabaseType.ELASTICSEARCH, DatabaseType.MONGODB)) {
            assertThat(factory.forType(type))
                    .as("%s 应路由到 KeylessEngineMetadataReader", type)
                    .isInstanceOf(KeylessEngineMetadataReader.class);
        }
        // H2 and the native MongoDB driver stay on the generic reader: neither takes part in
        // real-time sync, but the fallback must not be widened by the new reader.
        for (DatabaseType type : List.of(DatabaseType.H2, DatabaseType.MONGODB_NATIVE)) {
            assertThat(factory.forType(type)).as("%s", type)
                    .isExactlyInstanceOf(GenericMetadataReader.class);
        }
    }

    @Test
    @DisplayName("自定义类型与 null 回落到通用读取器，不抛异常")
    void customAndNullFallBackToTheGenericReader() {
        assertThat(factory.forType(DatabaseType.CUSTOM))
                .isExactlyInstanceOf(GenericMetadataReader.class);
        assertThat(factory.forType(null))
                .isExactlyInstanceOf(GenericMetadataReader.class);
    }
}
