# Jync v2.5.0 · 用户管理、ETL 批次写入方式与克隆、原生 uuid、CDC 部分列更新

## 本版概要

v2.5.0 是 2.4.9 之后的功能版本：新增管理员用户管理（改名、建号、改角色、重置密码、删除、资源归属转移）、ETL 批次的新建写入方式 / 批量修改 / 克隆 / 加表继承、PostgreSQL 与 openGauss 的原生 uuid 目标，以及 PostgreSQL CDC 对未变化 TOAST 列的部分列更新；同时修复 GaussDB A 兼容绑定、LOB 物化与 MySQL 协议 tinyint(1) 校验等问题。建议所有 2.4.x 用户升级。

## 新增

- **管理员用户管理**：管理员可新建账号、修改登录名（连同名下项目、连接、ETL 任务、批次、迁移任务与迁移连接的归属一起迁移并记审计）、调整角色、重置密码、删除账号；删除前检查名下资源，资源可自由输入接手登录名转移（支持统一认证账号）。用户管理页改为弹窗交互，列表自动刷新。
- **ETL 批次写入方式**：新建批次时可为生成的表任务统一指定写入方式（默认覆盖）；选「主键更新」且留空主键列时按各表源库主键生成，无主键的表整批拒绝并列名；编辑页可批量修改全部成员（范围覆盖除外，需逐表设置）。
- **ETL 批次克隆**：复制批次设置与全部表任务，可指定新的源/目标连接；副本默认停用，不继承检查点与上次运行结果，供核对后再启用。
- **加表继承**：向批次添加表时继承现有成员一致的写入方式；主键列一致则沿用，否则按新表主键生成；无主键的新表按覆盖加入并在提示中点名。主键推导支持 schema 限定表名，目标表改名时回退用成员名称重查。
- **原生 uuid 目标**：PostgreSQL 与 openGauss 目标的源 uuid 列映射为原生 `uuid`（此前是 varchar(36)）；连接 URL 自动追加 `stringtype=unspecified`，文本参数由服务端按列类型推断。主键更新时 uuid / jsonb 列继续保留「未变化不重写」守卫。
- **PostgreSQL CDC 部分列更新**：`test_decoding` 对未变化的 TOAST 列只输出 `unchanged-toast-datum`；默认（`sync.cdc.pg.partial-lob-update=true`，仅直连 JDBC 目标）只更新流里有值的列，大字段保留目标原值，不再整行跳过。INSERT、主键变更、fan-out / Redis 目标与关闭开关时保持整行跳过并按表计数。
- **AI 助手知识库**：中英文补充 ETL 批次、用户管理、PostgreSQL 缺失 LOB / 部分列更新与相关排障说明。

## 优化

- CDC 目标批量耗时按量级自适应显示单位，0ms 峰值不再显示为「无数据」。
- CDC 物化 LOB 改为按字节预算分批执行，长事务不再一次性撑高堆内存。
- 用户管理操作（改名 / 改角色 / 重置密码）在自操作时结束当前会话并要求重新登录。
- ETL 批次写入方式切换时主键列按模式显示，文案统一为「写入方式」。

## 修复

- GaussDB A 兼容 `blob` 列按目标目录绑定，同一批次内二进制类型保持一致；连接固定 `blobMode=off`，方言决策与 openGauss / PostgreSQL 解耦。
- GaussDB 数值按目标列类型绑定；绑定失败的错误提示补充 `batchMode=off` 建议。
- 无主键表不再生成非法 UPDATE 语句；模拟 upsert 不再出现空 EXISTS 语句；全主键表在 openGauss / GaussDB 改走模拟 upsert。
- PostgreSQL bytea 按字节绑定；物化按已知长度预分配并清理误导告警。
- MySQL 协议的 tinyint(1) 源列不再因驱动上报 BIT / BOOLEAN 被判为不兼容。
- 保存未变化的角色不再提示「角色已修改」。
- PostgreSQL 未知长度的 uuid 列不再误触发 LOB force-inline。

## 升级

- jar：备份 `data/` 后替换 `jync.jar` 并重启；或使用「系统信息 → 一键升级」。
- 容器：拉取 `vfaner/jync:2.5.0`（或 `latest`）后重建容器，数据卷保持不动。
- 从 2.4.x 升级无需手工迁移元数据（`ddl-auto: update` 自动演进）。
- 行为变化：
  - PostgreSQL / openGauss 连接（含自定义 URL）会自动追加 `stringtype=unspecified`，除非 URL 已显式设置该参数。
  - 新建目标表的源 uuid 列映射为原生 `uuid`；已有目标表不会被自动改列。
  - PostgreSQL CDC 默认启用部分列更新；需要回退为整行跳过时设置 `sync.cdc.pg.partial-lob-update=false`。
  - 新建批次或批量设置「主键更新」时，没有主键的表会被拒绝并列出表名。

## 测试

7207 个测试，0 失败；1 个仅限 Linux 的用例在 macOS 上跳过（150 个 TLS 证书用例依赖部署环境的证书与口令，需在发布环境复跑）。
