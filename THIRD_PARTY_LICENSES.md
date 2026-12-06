# 第三方组件许可

Jync（捷同，原 SyncTool）自身以 Apache License, 2.0 发布（见 `pom.xml` 中的声明）。发行包（可执行 jar）内除本项目代码外，还内置了下列第三方 JDBC 驱动。这些驱动均**未经修改**，全部来自 Maven Central，各自适用其原厂许可证；jar 内自带的许可与版权声明文件原样保留在可执行包的 `BOOT-INF/lib/` 中。本文件只是摘要，一切以各许可证原文为准。

## 内置 JDBC 驱动

| 数据库 | Maven 坐标：版本 | 许可证 | 驱动 jar 内的许可文件 |
|---|---|---|---|
| MySQL | `mysql:mysql-connector-java:8.0.33`（实际构件为 `com.mysql:mysql-connector-j`） | GPLv2 + Universal FOSS Exception 1.0 | `LICENSE` |
| PostgreSQL | `org.postgresql:postgresql:42.3.8` | BSD-2-Clause | `META-INF/LICENSE` |
| MariaDB | `org.mariadb.jdbc:mariadb-java-client:3.1.4` | LGPL-2.1 | — |
| Microsoft SQL Server | `com.microsoft.sqlserver:mssql-jdbc:10.2.3.jre8` | MIT | — |
| Oracle | `com.oracle.database.jdbc:ojdbc8:21.5.0.0` | Oracle Free Use Terms and Conditions (FUTC) | `META-INF/license.txt` |
| Oracle 字符集转换（NLS） | `com.oracle.database.nls:orai18n:21.5.0.0` | Oracle Free Use Terms and Conditions (FUTC) | `META-INF/license.txt` |
| IBM DB2 | `com.ibm.db2:jcc:11.5.9.0` | IBM International Program License Agreement (IPLA) | — |
| openGauss | `org.opengauss:opengauss-jdbc:6.0.0-og` | BSD-2-Clause | `META-INF/LICENSE` |
| 达梦 DM | `com.dameng:DmJdbcDriver18:8.1.3.140` | Apache License 2.0 | — |
| 人大金仓 KingbaseES | `cn.com.kingbase:kingbase8:9.0.1.jre7` | Apache License 2.0 | — |
| OceanBase | `com.oceanbase:oceanbase-client:2.4.14` | LGPL-2.1 | `META-INF/LICENSE` |
| 瀚高 HighGo | `com.highgo:HgdbJdbc:6.2.4` | Apache License 2.0 | `META-INF/LICENSE` |
| 海量 Vastbase | `cn.com.vastdata:vastbase-jdbc:2.11v` | Apache License 2.0 | `META-INF/LICENSE` |
| 崖山 YashanDB | `com.yashandb:yashandb-jdbc:1.7.10` | Apache License 2.0 | `META-INF/LICENSE` |
| H2（本工具的元数据库） | `com.h2database:h2:2.1.214` | MPL 2.0 / EPL 1.0（双许可） | — |

其中 PostgreSQL、MariaDB、SQL Server、ojdbc8、orai18n、DB2 jcc 的版本由 Spring Boot 2.7.18 的依赖管理统一锁定（orai18n 与 ojdbc8 版本必须一致）。TiDB、中兴 GoldenDB、腾讯 TDSQL（MySQL 版）与阿里 PolarDB（MySQL 版）预置类型复用 MySQL 驱动（MySQL 协议兼容），不单独内置构件。

各许可证原文：

- GPLv2：<https://www.gnu.org/licenses/old-licenses/gpl-2.0.html>；Universal FOSS Exception 1.0：<http://oss.oracle.com/licenses/universal-foss-exception>。该例外明确允许在满足条件时将 Connector/J 与适用 FOSS 例外的独立开源程序组合分发
- BSD-2-Clause：<https://opensource.org/licenses/BSD-2-Clause>
- LGPL-2.1：<https://www.gnu.org/licenses/old-licenses/lgpl-2.1.html>
- MIT：<https://opensource.org/licenses/MIT>
- Apache License 2.0：<https://www.apache.org/licenses/LICENSE-2.0>
- MPL 2.0：<https://www.mozilla.org/MPL/2.0/>；EPL 1.0：<https://opensource.org/licenses/eclipse-1.0.php>

### Oracle ojdbc8 与 orai18n（FUTC）的再分发说明

ojdbc8 与 orai18n 均按 Oracle Free Use Terms and Conditions 发布，其中明确允许再分发未修改的程序与文档（原文）：

> "(b) redistribute unmodified Programs and Programs Documentation, under the terms of this License, provided that You do not charge Your end users any additional fees for the use of the Programs."

条件包括：再分发时必须附带该许可证副本；不得移除 Oracle 或许可方的专有权标识与声明。Jync 为免费开源软件，不就驱动程序另行收费，jar 未经修改原样打包，`META-INF/license.txt` 保留，并在此附上许可证全文链接：<https://www.oracle.com/downloads/licenses/oracle-free-license.html>。

### IBM DB2 jcc（IPLA）的说明

`com.ibm.db2:jcc` 由 IBM 发布到 Maven Central，POM 中声明适用 International Program License Agreement（IPLA）：<https://www.ibm.com/support/customer/csol/terms/?ref=L-AJVM-KLN94L-01-11-2023-zz-en>。本项目仅将该未经修改的构件随包提供，相关商标与版权归 IBM 所有。

## 未内置的驱动

以下数据库的 JDBC 驱动**不随本项目分发**，需要在连接配置中填写服务器本地的驱动 jar 路径，运行时动态加载：

- **GBase（南大通用）**：`com.gbase.jdbc.Driver`
- **神通 Oscar**：`com.oscar.Driver`
- **华为 GaussDB**：`com.huawei.gaussdb.jdbc.Driver`（`gaussdbjdbc.jar`；注意与 openGauss 的 `org.opengauss.Driver` 不是同一个驱动）。部分发行包的 `gsjdbc200.jar` / `gsjdbc4.jar` 驱动类名不同（如 `com.huawei.gauss200.jdbc.Driver`），可在连接表单的驱动 jar 卡片里覆盖驱动类，留空则使用预设值
- **自定义（CUSTOM）**类型：任意第三方驱动

原因是这些厂商未在 Maven Central 发布可再分发的官方构件，本项目也未获得其驱动的再分发授权。请从数据库厂商处获取驱动 jar。

## 商标与兼容性说明

本项目对第三方数据库的提及仅用于说明**兼容性**：预置类型只记录厂商公开的 JDBC 驱动类名、URL 前缀和默认端口，用于通过标准 JDBC 接口连接用户自己部署的数据库；不包含、也不分发这些厂商的驱动代码，不复制其产品代码，不涉及对驱动内部实现的逆向工程。各产品名称与商标归各自权利人所有，本项目与这些厂商**没有隶属、赞助或官方认证关系**。使用这些数据库仍需遵守其自身的产品许可，驱动 jar 的获取与使用授权由用户自行向厂商确认。

## 其他第三方依赖

除 JDBC 驱动外，发行包还包含 Spring Framework / Spring Boot、Hibernate、HikariCP、Quartz、Thymeleaf 等开源依赖，各自适用其构件中声明的许可证。完整的依赖清单可用以下命令生成：

```bash
mvn dependency:tree
```

- **io.debezium:mysql-binlog-connector-java 0.41.5** — Apache License 2.0。MySQL binlog 复制协议客户端(v1.5.0 CDC 捕获),https://github.com/debezium/mysql-binlog-connector-java
- **com.github.luben:zstd-jni 1.5.0-2** — BSD 2-Clause(Java 绑定);内嵌的 Facebook zstd 原生库为 BSD-3-Clause 与 GPLv2 双许可。mysql-binlog-connector-java 的唯一运行时依赖,用于解压 binlog 事务压缩事件,https://github.com/luben/zstd-jni
- **org.mongodb:mongodb-driver-sync 4.6.1** — Apache License 2.0。MongoDB 原生驱动预置(`MONGODB_NATIVE`)的 ETL 源读取,以及 MongoDB → MongoDB / MongoDB → KingbaseES 专属迁移的连接与复制;运行时依赖 `mongodb-driver-core`、`bson`、`bson-record-codec` 同版本、同许可,随发行包内置,https://github.com/mongodb/mongo-java-driver
- **org.apache.rocketmq:rocketmq-client 5.3.2 / rocketmq-acl 5.3.2** — Apache License 2.0。RocketMQ 5.x 经典客户端（目标同步发送与源 push consumer）及其 ACL 支持；运行时依赖的 `rocketmq-common`、`rocketmq-remoting`、`netty-*` 等同一版本、同许可，随发行包内置，https://github.com/apache/rocketmq
