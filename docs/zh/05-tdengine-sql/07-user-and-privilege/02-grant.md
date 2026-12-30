---
title: 权限管理
sidebar_label: 权限管理
description: 数据库与对象授权、RBAC 角色、三权分立及高级安全策略
toc_max_heading_level: 4
---

TDengine 的权限管理包括 [用户管理](./01-user.md)、数据库授权以及消息订阅授权。本节说明数据库授权与订阅授权。权限管理仅在 TDengine 企业版中可用，社区版在 `3.3.x.y` 及更早版本中可解析授权语法但不生效；自 `v3.4.0.0` 起，社区版执行授权语法会报错。

自 `v3.4.0.0` 起，企业版通过基于角色的访问控制（RBAC）实现三权分立。`v3.4.0.0` 至 `v3.4.0.10` 与 `3.3.x.y` 的部分授权语法不兼容；自 `v3.4.0.11` 起逐步兼容旧语法。精细化权限管理建议使用 `v3.4.0.0` 及之后的新语法。下文按版本分别说明。

## 版本对比

| 特性 | `3.3.x.y` 及更早 | `v3.4.0.0` 及之后 |
|------|---------|----------|
| 基础用户管理 | ✓ | ✓ |
| RBAC 角色管理 | ✗ | ✓ |
| 三权分立（SYSDBA/SYSSEC/SYSAUDIT） | ✗ | ✓ |
| 细粒度权限 | ✗ | ✓ |
| 审计库权限 | ✗ | ✓ |
| 表权限 | ✓ | ✓ |
| 行权限 | ✗ | ✓ |
| 列权限 | ✗ | ✓ |

---

## 权限管理 - `3.3.x.y` 及之前版本

### 数据库访问授权

系统管理员可以根据业务需要对系统中的每个用户针对每个数据库进行特定的授权，以防止业务数据被不当用户读取或修改。对某个用户进行数据库访问授权的语法如下：

```sql
GRANT privileges ON priv_level TO user_name

privileges : {
    ALL
  | priv_type [, priv_type] ...
}

priv_type : {
    READ
  | WRITE
}

priv_level : {
    dbname.tbname
  | dbname.*
  | *.*
}
```

对数据库的访问权限包含读和写两种权限，它们可以被分别授予，也可以被同时授予。

**说明**

- `priv_level` 格式中 `.` 之前为数据库名称，`.` 之后为表名称，表示表级授权。若 `.` 之后为 `*`，表示指定数据库中的所有表
- `dbname.*`：名为 `dbname` 的数据库中的所有表
- `*.*`：所有数据库中的所有表

#### 数据库权限说明

对 root 用户和普通用户的权限的说明如下表

| 用户     | 描述                               | 权限说明                        |
| -------- | --------------------------------- | -- |
| 超级用户 | 只有 root 是超级用户               |<br/>DB 外部：所有操作权限，例如 user、dnode、udf、qnode 等的 CRUD <br/>DB 权限：包括创建、删除、修改 Option、移动 Vgroup、读、写、Enable/Disable 用户  |
| 普通用户 | 除 root 以外的其它用户均为普通用户 | <br/>在可读的 DB 中：普通用户可以进行读操作 select、describe、show、subscribe <br/>在可写 DB 的内部，用户可以进行写操作，创建、删除、修改超级表，创建、删除、修改子表，创建、删除、修改 topic。写入数据 <br/>被限制系统信息时，不可进行如下操作 show dnode、mnode、vgroups、qnode、snode、修改用户包括自身密码、`show db` 时只能看到自己的 db，并且不能看到 vgroups、副本、cache 等信息 <br/>无论是否被限制系统信息，都可以管理 udf，可以创建 DB、自己创建的 DB 具备所有权限、非自己创建的 DB，参照读、写列表中的权限 |

### 消息订阅授权

任意用户都可以在自己拥有读权限的数据库上创建 topic。超级用户 root 可以在任意数据库上创建 topic。每个 topic 的订阅权限都可以被独立授权给任何用户，不管该用户是否拥有该数据库的访问权限。删除 topic 只能由 root 用户或者该 topic 的创建者进行。topic 只能由超级用户、topic 的创建者或者被显式授予 subscribe 权限的用户订阅。

具体的 SQL 语法如下：

```sql
GRANT SUBSCRIBE ON topic_name TO user_name

REVOKE SUBSCRIBE ON topic_name FROM user_name
```

### 基于标签的授权（表级授权）

从 `v3.0.5.0` 开始，支持按标签授权某个超级表中部分特定的子表。具体的 SQL 语法如下。

```sql
GRANT privileges ON priv_level [WITH tag_condition] TO user_name

privileges : {
    ALL
  | priv_type [, priv_type] ...
}

priv_type : {
    READ
  | WRITE
}

priv_level : {
    dbname.tbname
  | dbname.*
  | *.*
}

REVOKE privileges ON priv_level [WITH tag_condition] FROM user_name

privileges : {
    ALL
  | priv_type [, priv_type] ...
}

priv_type : {
    READ
  | WRITE
}

priv_level : {
    dbname.tbname
  | dbname.*
  | *.*
}
```

上面 SQL 的语义为：

- 用户可以通过 dbname.tbname 来为指定的表（包括超级表和普通表）授予或回收其读写权限，不支持直接对子表授予或回收权限。
- 用户可以通过 dbname.tbname 和 WITH 子句来为符合条件的所有子表授予或回收其读写权限。使用 WITH 子句时，权限级别必须为超级表。

### 表级权限和数据库权限的关系

下表列出了在不同的数据库授权和表级授权的组合下产生的实际权限。

|                | **表无授权** | **表读授权** | **表读授权有标签条件** | **表写授权** | **表写授权有标签条件** |
| -------------- | ------------- | --------------------------------- | ------------------------------------------------- | ---------------------------------- | -------------------- |
| **数据库无授权** | 无授权         | 对此表有读权限，对数据库下的其他表无权限 | 对此表符合标签权限的子表有读权限，对数据库下的其他表无权限  | 对此表有写权限，对数据库下的其他表无权限 | 对此表符合标签权限的子表有写权限，对数据库下的其他表无权限 |
| **数据库读授权** | 对所有表有读权限 | 对所有表有读权限                    | 对此表符合标签权限的子表有读权限，对数据库下的其他表有读权限 | 对此表有写权限，对所有表有读权限        | 对此表符合标签权限的子表有写权限，所有表有读权限           |
| **数据库写授权** | 对所有表有写权限 | 对此表有读权限，对所有表有写权限       | 对此表符合标签权限的子表有读权限，对所有表有写权限         | 对所有表有写权限                      | 对此表符合标签权限的子表有写权限，数据库下的其他表有写权限 |

### 查看用户授权

使用下面的命令可以显示一个用户所拥有的授权：

```sql
SHOW USER PRIVILEGES
```

### 撤销授权

1. 撤销数据库访问的授权

```sql
REVOKE privileges ON priv_level FROM user_name

privileges : {
    ALL
  | priv_type [, priv_type] ...
}

priv_type : {
    READ
  | WRITE
}

priv_level : {
    dbname.tbname
  | dbname.*
  | *.*
}
```

2. 撤销数据订阅的授权

```sql
REVOKE privileges ON priv_level FROM user_name

privileges : {
    ALL
  | priv_type [, priv_type] ...
}

priv_type : {
    SUBSCRIBE
}

priv_level : {
    topic_name
}
```

---

## 权限管理 - `v3.4.0.0` 及后续版本

### 三权分立概述

从 `v3.4.0.0` 开始，TDengine 企业版通过基于角色的访问控制（RBAC）实现了三权分立机制，将 root 用户的管理权限拆分为 SYSDBA、SYSSEC 和 SYSAUDIT 三种系统管理权限，从而实现权限的有效隔离和制衡。

| 角色 | 全称 | 职责 |
|------|------|------|
| **SYSDBA** | 数据库管理员 | 数据库日常运维、系统管理、用户角色创建。不能执行与 SYSSEC/SYSAUDIT 相关操作 |
| **SYSSEC** | 数据库安全员 | 用户角色权限授予/撤销、安全策略制定 |
| **SYSAUDIT** | 数据库审计员 | 独立审计监督、审计数据库管理、审计日志查看。不能查看业务数据 |

**关键约束**

```text
❌ 不允许将 SYSDBA/SYSSEC/SYSAUDIT 中任意两个同时授予同一用户
✓ 系统允许多个用户拥有同一系统角色
✓ 系统管理角色权限范围不可通过命令行更改，支持升级自动更新
```

### root 用户与系统角色

**初始状态** root 用户默认拥有 SYSDBA、SYSSEC、SYSAUDIT 的全部权限

**推荐做法** 在系统初始配置后，立即分离角色，之后停用 root 进行日常操作

```sql
-- 创建专用管理员
CREATE USER dba_user
  PASS 'DbaPass123!@#';

CREATE USER sec_user
  PASS 'SecPass123!@#';

CREATE USER audit_user
  PASS 'AuditPass123!@#';

-- 分离授权
GRANT ROLE `SYSDBA` TO dba_user;

GRANT ROLE `SYSSEC` TO sec_user;

GRANT ROLE `SYSAUDIT` TO audit_user;
```

### 数据库管理员（SYSDBA）

**职责**

- 数据库的日常运维、系统管理
- 创建和管理用户、角色
- 管理数据库、表、索引等对象
- 管理节点、流式计算、订阅等系统资源

**限制**

- 不能授予 SYSSEC/SYSAUDIT 权限
- 不能执行与审计数据库相关的操作
- 默认不拥有查看业务数据的权限（但可查看元数据）

### 数据库安全员（SYSSEC）

**职责**

- 用户与角色权限管理（除 SYSDBA/SYSAUDIT 外）
- 安全参数配置
- TOTP 密钥管理
- 用户安全信息设置

**权限示例**

```sql
GRANT/REVOKE SYSSEC PRIVILEGE
ALTER SECURITY VARIABLE
CREATE TOTP_SECRET / DROP TOTP_SECRET
SET USER SECURITY INFORMATION
READ INFORMATION_SCHEMA SECURITY
```

### 数据库审计员（SYSAUDIT）

**职责**

- 独立审计监督
- 审计数据库管理
- 审计日志查看
- 审计相关参数配置

**权限示例**

```sql
GRANT/REVOKE SYSAUDIT PRIVILEGE
ALTER/DROP/USE AUDIT DATABASE
SELECT AUDIT TABLE
SET USER AUDIT INFORMATION
READ INFORMATION_SCHEMA AUDIT
```

### 角色管理

#### 创建角色

```sql
CREATE ROLE [IF NOT EXISTS] role_name;
```

**约束**

- 创建者需具有 CREATE ROLE 权限
- 角色名长度 1-63 字符
- 角色名不能与已存在用户名重名

#### 删除和查看角色

```sql
-- 删除角色
DROP ROLE [IF EXISTS] role_name;

-- 查看角色列表
SHOW ROLES;
SELECT * FROM information_schema.ins_roles;

-- 查看角色权限
SHOW ROLE PRIVILEGES;
SELECT * FROM information_schema.ins_role_privileges;
```

#### 角色禁用/启用

```sql
LOCK ROLE role_name;

UNLOCK ROLE role_name;
```

#### 角色授予和回收

```sql
GRANT ROLE role_name TO user_name;

REVOKE ROLE role_name FROM user_name;
```

### 系统内置角色

除三大系统管理角色外，TDengine 还提供下述系统内置角色：

| 角色 | 说明 |
|------------------|------|
| **SYSAUDIT_LOG** | 可在审计库建表、写入数据，但不能删表/改表/删数据。不能与 SYSDBA/SYSSEC/SYSAUDIT 同时授予某一用户 |
| **SYSINFO_0**    | 对应 SYSINFO=0 权限，查看基础系统信息 |
| **SYSINFO_1**    | 对应 SYSINFO=1 权限，查看更多系统信息，可修改自身密码 |

#### SYSINFO 属性与角色的联动

自 TDengine 企业版 `v3.4.2.1` 开始，用户的 `SYSINFO` 属性（见 [用户管理](./01-user.md)）与 `SYSINFO_0`/`SYSINFO_1` 及高阶系统角色之间存在联动，以简化操作，避免属性与角色需要分别设置。规则如下：

1. 执行 `ALTER USER user_name SYSINFO {0|1}` 时，会联动修改对应角色：设为 `1` 时授予 `SYSINFO_1` 并回收 `SYSINFO_0`；设为 `0` 时授予 `SYSINFO_0` 并回收 `SYSINFO_1`。
2. 授予高阶系统角色（`SYSINFO_1`、`SYSDBA`、`SYSSEC`、`SYSAUDIT`、`SYSAUDIT_LOG`）时，会联动将用户的 `SYSINFO` 属性提升为 `1`。授予 `SYSINFO_0` 或用户自定义角色时，`SYSINFO` 属性不变。
3. 回收（`REVOKE`）任何角色时，都不会联动修改 `SYSINFO` 属性。如需降低，请显式执行 `ALTER USER user_name SYSINFO 0`。

:::note
上述联动是为提升易用性而设计，并非完全可逆。例如：某用户 `SYSINFO` 为 `0`，授予 `SYSDBA` 角色后 `SYSINFO` 变为 `1`，之后回收 `SYSDBA` 角色，`SYSINFO` 仍保持 `1`，不会回退为 `0`。
:::

### 系统权限管理

自 `v3.4.0.0` 起新增细粒度系统权限：

```sql
-- 授予系统权限
GRANT privileges TO {user_name | role_name};
-- 撤销系统权限
REVOKE privileges FROM {user_name | role_name};

privileges: {
  priv_type [, priv_type] ...
}

priv_type: {
    -- 数据库权限
    CREATE DATABASE

    -- 函数权限
  | CREATE FUNCTION | DROP FUNCTION | SHOW FUNCTIONS

    -- 挂载权限
  | CREATE MOUNT | DROP MOUNT | SHOW MOUNTS

    -- 用户权限
  | CREATE USER | DROP USER | ALTER USER
  | SET USER BASIC INFORMATION | SET USER SECURITY INFORMATION | SET USER AUDIT INFORMATION
  | UNLOCK USER | LOCK USER | SHOW USERS | SHOW USERS SECURITY INFORMATION

    -- 令牌权限
  | CREATE TOKEN | DROP TOKEN | ALTER TOKEN | SHOW TOKENS

    -- 角色权限
  | CREATE ROLE | DROP ROLE | SHOW ROLES | LOCK ROLE | UNLOCK ROLE

    -- 密钥权限
  | CREATE TOTP_SECRET | DROP TOTP_SECRET
  
    -- 密码权限
  | ALTER PASS | ALTER SELF PASS

    -- 节点权限
  | CREATE NODE | ALTER NODE | DROP NODE | SHOW NODES

    -- 权限授予回收权限
  ｜GRANT PRIVILEGE ｜ REVOKE PRIVILEGE | SHOW PRIVILEGES

    -- 系统参数权限
  | ALTER SECURITY VARIABLE | ALTER AUDIT VARIABLE   | ALTER SYSTEM VARIABLE | ALTER DEBUG VARIABLE
  | SHOW SECURITY VARIABLES | SHOW AUDIT VARIABLES | SHOW SYSTEM VARIABLES | SHOW DEBUG VARIABLES

    -- 系统管理权限
  | READ INFORMATION_SCHEMA BASIC | READ INFORMATION_SCHEMA PRIVILEGED
  | READ INFORMATION_SCHEMA SECURITY | READ INFORMATION_SCHEMA AUDIT 
  | READ PERFORMANCE_SCHEMA BASIC | READ PERFORMANCE_SCHEMA PRIVILEGED
  | SHOW TRANSACTIONS | KILL TRANSACTION
  | SHOW CONNECTIONS | KILL CONNECTION
  | SHOW QUERIES | KILL QUERY
  | SHOW GRANTS | SHOW CLUSTER | SHOW APPS

    -- XNODE 任务权限
  | CREATE XNODE TASK

    -- 安全策略权限
  | SHOW SECURITY POLICIES | ALTER SECURITY POLICY

   -- 组件权限
  | READ ADAPTER METRICS

}
```

### 对象权限管理

自 `v3.4.0.0` 起支持更细粒度的对象权限：

```sql
-- 授予对象权限
GRANT privileges ON [priv_obj] priv_level [WITH condition] TO {user_name | role_name}

-- 撤销对象权限
REVOKE privileges ON [priv_obj] priv_level [WITH condition] FROM {user_name | role_name}

-- 权限作用对象
priv_obj: {
    database           -- 数据库
  | table              -- 表
  | view               -- 视图
  | index              -- 索引
  | tsma               -- 窗口预聚集
  | rsma               -- 降采样存储
  | topic              -- 主题
  | stream             -- 流式计算
  | xnode task         -- xnode 任务
}
-- 说明：
-- 不指定 priv_obj 时：1）在 `v3.4.0.0` 至 `v3.4.0.10` 版本，priv_obj 默认为 table。2）自 `v3.4.0.11` 版本起，如果 enableGrantLegacySyntax 为 1，兼容 `3.3.x.y` 版本语法的功能，根据 privileges 中的权限类型 和 priv_level，自适应地扩展为 database/table/view/index/tsma/rsma/topic/stream/xnode task 对应的权限；如果 enableGrantLegacySyntax 为 0 (默认值)，不兼容 `3.3.x.y` 版本语法的功能，仅自适应地扩展为 table/view 对应的权限。
-- 为了更精细地控制权限对象，推荐明确指定 priv_obj。

priv_level: {
    *                  -- 所有库或所有 xnode 任务
  | dbname             -- 指定库
  | *.*                -- 所有库，所有对象
  | dbname.*           -- 指定库，所有对象
  | dbname.objname     -- 指定库，指定对象
  | xnode_task_id      -- xnode 任务 ID
}

privileges: {
    ALL [PRIVILEGES]
  | read | write       -- 为兼容 `3.3.x.y` 版本的语法，自 `v3.4.0.11` 版本开始支持 read/write
  | priv_type [, priv_type] ...
}

column_list: {
    columnName [,columnName] ...
}

priv_type: {
    ALTER | DROP
  | SELECT [(column_list)] | INSERT [(column_list)] | DELETE
  | CREATE TABLE | CREATE VIEW | CREATE INDEX | CREATE TSMA | CREATE RSMA | CREATE TOPIC | CREATE STREAM
  | USE | SHOW | SHOW CREATE
  | FLUSH | COMPACT | TRIM | ROLLUP | SCAN | SSMIGRATE
  | SUBSCRIBE | SHOW CONSUMERS | SHOW SUBSCRIPTIONS
  | START | STOP | RECALCULATE
}
```

> **说明（省略 priv_obj 时的行为）**
>
> - **`v3.4.0.0` 至 `v3.4.0.10`**：省略 `priv_obj` 时，默认视为 `table`。
> - **`v3.4.0.11` 及之后**：省略 `priv_obj` 时的扩展行为由参数 [`enableGrantLegacySyntax`](../../12-operations-and-tooling/03-components/01-taosd.md#enablegrantlegacysyntax) 控制（默认 `0`）。为避免歧义，推荐始终明确指定 `priv_obj`。

#### 对象类型与权限类型对应关系

不同的对象类型支持的权限类型不同，具体对应关系如下：

| 权限类型               | database | table | view | index | tsma | rsma | topic | stream | xnode task |
| ---------------------- | :------: | :---: | :--: | :---: | :--: | :--: | :---: | :----: | :--------: |
| ALTER                  |    ✓     |   ✓   |  ✓   |       |      |  ✓   |       |        |     ✓      |
| DROP                   |    ✓     |   ✓   |  ✓   |   ✓   |  ✓   |  ✓   |   ✓   |   ✓    |     ✓      |
| SELECT [(column_list)] |          |   ✓   |  ✓   |       |      |      |       |        |            |
| INSERT [(column_list)] |          |   ✓   |      |       |      |      |       |        |            |
| DELETE                 |          |   ✓   |      |       |      |      |       |        |            |
| CREATE TABLE           |    ✓     |       |      |       |      |      |       |        |            |
| CREATE VIEW            |    ✓     |       |      |       |      |      |       |        |            |
| CREATE INDEX           |          |   ✓   |      |       |      |      |       |        |            |
| CREATE TSMA            |          |   ✓   |      |       |      |      |       |        |            |
| CREATE RSMA            |          |   ✓   |      |       |      |      |       |        |            |
| CREATE TOPIC           |    ✓     |       |      |       |      |      |       |        |            |
| CREATE STREAM          |    ✓     |       |      |       |      |      |       |        |            |
| USE                    |    ✓     |       |      |       |      |      |       |        |            |
| SHOW                   |    ✓     |   ✓   |  ✓   |   ✓   |  ✓  |  ✓   |   ✓   |   ✓    |     ✓      |
| SHOW CREATE            |    ✓     |   ✓   |  ✓   |       |      |  ✓   |       |        |            |
| FLUSH                  |    ✓     |       |      |       |      |      |       |        |            |
| COMPACT                |    ✓     |       |      |       |      |      |       |        |            |
| TRIM                   |    ✓     |       |      |       |      |      |       |        |            |
| ROLLUP                 |    ✓     |       |      |       |      |      |       |        |            |
| SCAN                   |    ✓     |       |      |       |      |      |       |        |            |
| SSMIGRATE              |    ✓     |       |      |       |      |      |       |        |            |
| SUBSCRIBE              |          |       |      |       |      |      |   ✓   |        |            |
| SHOW CONSUMERS         |          |       |      |       |      |      |   ✓   |        |            |
| SHOW SUBSCRIPTIONS     |          |       |      |       |      |      |   ✓   |        |            |
| START                  |          |       |      |       |      |      |       |   ✓    |            |
| STOP                   |          |       |      |       |      |      |       |   ✓    |            |
| RECALCULATE            |          |       |      |       |      |      |       |   ✓    |            |

> `SSMIGRATE` 权限用于执行 [`SSMIGRATE DATABASE`](../08-cluster-management/04-recovery.md#共享存储迁移) 语句。

**说明**

- 使用 `GRANT` 授权时，需要通过 `ON [priv_obj]` 指定对象类型，系统会自动校验该权限是否适用于指定的对象类型。
- `[(column_list)]` 表示可选的列名列表，用于实现列级权限控制。`view` 只支持 `SELECT`，不支持指定列名列表。
- 同一表相同类型的权限只能设置一条规则。
- 撤销权限时，精确匹配 priv_level，不支持递归撤销。例如，`revoke select on d0.* from u1` 只撤销 `d0.*` 对应的权限，不撤销 `d0.t1` 对应的权限。

#### 用户权限和角色权限说明

- 大多数情况下，用户权限和角色权限叠加生效，即取并集。
- 针对行/列权限，只取一条规则，即不取并集也不取交集：
  - 如果用户和角色均设置了某一类型的行/列权限，优先取用户的权限；
  - 如果用户未设置而多个角色均设置了该类型权限，取更新时间靠后的角色权限。

#### 数据库权限

数据库权限用于控制用户对数据库的访问和操作。数据库权限可以在不同级别应用。

**权限应用级别**

- `*`：所有数据库
- `dbname`：指定数据库

**常用权限组合**

| 权限组合      | 说明        | 使用场景      |
| ------------- | --------- | --------- |
| USE           | 使用（访问）数据库 | 数据库基本访问   |
| ALTER         | 修改数据库参数   | 数据库配置调整   |
| DROP          | 删除数据库     | 数据库清理、卸载  |
| CREATE TABLE  | 创建表       | 表结构创建     |
| CREATE VIEW   | 创建视图      | 视图创建      |
| CREATE TOPIC  | 创建主题      | 主题创建      |
| CREATE STREAM | 创建流       | 流式计算创建    |
| SHOW          | 查看数据库信息   | 列出数据库中的对象 |
| FLUSH         | 刷新数据库     | 强制持久化数据   |
| COMPACT       | 压缩数据库     | 数据库维护、优化  |

**示例 - 数据库权限授权**

```sql
-- 用户 developer 可以使用 power 数据库
GRANT USE ON DATABASE power TO developer;

-- 用户可以访问所有数据库
GRANT USE ON DATABASE * TO analyst;

-- 用户可以在 power 数据库创建表和视图
GRANT CREATE TABLE, CREATE VIEW ON DATABASE power TO creator;

-- 用户可以修改数据库配置
GRANT ALTER ON DATABASE power TO dba_user;

-- 用户可以通过 show databases 命令查看数据库对象 power
GRANT SHOW ON DATABASE power TO viewer;

-- 用户对数据库有完整管理权限
GRANT ALL ON DATABASE power TO admin_user;

-- 撤回用户的数据库权限
REVOKE ALL ON DATABASE power FROM developer;
```

**数据库权限特殊说明**

- **所有者概念**：数据库创建者默认拥有该数据库的全部权限

#### 表权限

表权限用于控制用户对表的访问和操作。表权限可以在不同级别应用：

**权限应用级别**

- `*.*`：所有数据库的所有表
- `dbname.*`：指定数据库的所有表
- `dbname.tbname`：指定数据库的指定表

**常用权限组合**

| 权限组合                | 说明    | 使用场景        |
| ---------------------- | ----- | ----------- |
| SELECT                 | 查询表数据 | 数据分析、报表查询   |
| INSERT                 | 写入表数据 | 数据采集、实时写入   |
| SELECT, INSERT         | 读写数据  | 数据处理、ETL 操作 |
| SELECT, INSERT, DELETE | 完整操作  | 数据维护、数据清理   |
| ALTER, DROP            | 修改表结构 | 表结构管理、维护    |

**示例 - 表权限授权**

```sql
-- 用户只能查询 power 库的 meters 表
GRANT SELECT ON power.meters TO analyst;

-- 用户可以向 power 库的所有表写入数据
GRANT INSERT ON power.* TO collector;

-- 用户对 power 库的 devices 表有 SELECT,INSERT,DELETE 操作权限
GRANT SELECT, INSERT, DELETE ON power.devices TO operator;

-- 用户对 power 库的 devices 表有完整操作权限
GRANT ALL ON power.devices TO operator;

-- 用户可以修改 power 库中所有表的结构
GRANT ALTER ON power.* TO dba_user;
```

**表权限策略及优先级**

- 子表权限 > 超级表权限。如果没有子表权限，子表继承超级表的权限。
- 显式指定表名的权限 > 隐含的通配符 * 权限。
- 表的 owner 拥有该表的完整操作权限，子表继承超级表的 owner。

#### 行权限

行权限用于限制用户只能访问表中满足特定条件的行数据。通过 `WITH` 子句指定行过滤条件。

**语法**

```sql
GRANT SELECT ON table_name WITH condition TO user_name;
REVOKE SELECT ON table_name FROM user_name; // revoke 时无论是否指定 condition，均会撤销对应表的 select 权限。
REVOKE ALL ON table_name FROM user_name;
```

**条件规则**

- 条件适用于超级表或普通表
- 不能指定子表的条件
- 同一表只能设置一条条件规则
- 多个条件可使用 `AND/OR` 组合
- 可以与 tag 子表条件组合使用
- 可以与列权限组合使用

**示例 - 按数据源分行权限**

```sql
-- 用户 u1 只能查看来自传感器 sensor_001 的数据
GRANT SELECT ON power.meters WITH source = 'sensor_001' TO u1;

-- 用户 u2 只能查看温度大于 30°C 的数据
GRANT SELECT ON power.meters WITH temperature > 30 TO u2;

-- 用户 u3 可查看/写入/删除时间范围内的数据
GRANT SELECT, INSERT, DELETE ON power.meters WITH ts >= '2024-01-01' AND ts < '2024-02-01' TO u3;
```

#### 列权限

列权限用于限制用户只能访问表中的特定列，只支持在 `SELECT` 或 `INSERT` 权限中指定列。对于 `SELECT` 权限，还支持使用 `mask(col)` 对敏感列进行数据脱敏，查询时返回 `'*'` 代替真实值。

**语法**

```sql
GRANT SELECT (col1, col2, ...) ON table_name TO user_name;
GRANT SELECT (col1, mask(col2), ...) ON table_name TO user_name;
GRANT INSERT (col1, col2, ...) ON table_name TO user_name;
REVOKE SELECT,INSERT ON table_name FROM user_name;
REVOKE ALL ON table_name FROM user_name;
```

**列权限规则**

- 只适用于 `SELECT` 和 `INSERT` 操作
- 只能指定超级表或普通表，不能指定子表
- 同一表相同类型的操作只能设置一条规则
- 可配合行权限一起使用
- `mask()` 仅支持 VARCHAR 和 NCHAR 类型的列，其他类型（如 INT、VARBINARY、GEOMETRY、JSON）暂不支持脱敏
- **脱敏作用域**：`mask()` 采用展示层动态脱敏（Display-Level Dynamic Data Masking）策略。当前实现是对 `SELECT` 投影列表中的列引用进行改写；因此，凡是出现在投影列表中的表达式（如函数调用、`CASE WHEN`、`DISTINCT`、聚合参数等）只要引用了被脱敏列，都会基于脱敏后的表达式计算。相对地，`WHERE`、`GROUP BY`、`HAVING`、`ORDER BY` 等非投影子句中的列引用 **不做脱敏改写**，仍以原始值参与计算。例如：
  - `SELECT length(masked_col)` 返回 `1`（投影中 `masked_col` 被替换为 `'*'`）
  - `SELECT CASE WHEN masked_col = 'hello' THEN 1 ELSE 0 END` 在投影改写中按脱敏后的值比较，而非原始列值
  - `SELECT CASE WHEN masked_col IS NULL THEN 0 ELSE length(masked_col) END` 中，若 `masked_col` 出现在投影表达式内，也会按脱敏后的值参与计算
  - `WHERE masked_col = 'hello'` 仍可匹配到原始值为 `'hello'` 的行
  - `GROUP BY masked_col` 按原始值的基数分组，输出中若直接投影该列，每组仍显示为 `'*'`
  - `SELECT DISTINCT masked_col` 或 `COUNT(DISTINCT masked_col)` 会基于脱敏后的投影表达式计算，结果可能收敛
- **设计考量**：展示层脱敏的目标是在尽量不影响筛选、分组、排序等分析语义的前提下隐藏结果展示中的敏感值。因此，`WHERE`、`GROUP BY`、`HAVING`、`ORDER BY` 仍基于真实数据执行；但投影列表内若直接引用脱敏列，相关表达式、`DISTINCT` 以及 `COUNT(DISTINCT)` 等结果会受到脱敏改写影响。若改为全链路脱敏（即对所有子句统一改写），则过滤、分组、排序等语义也会整体改变，更不适用于数据分析场景
- **防数据探测建议**：由于非投影子句仍基于原始值执行，展示层脱敏无法阻止用户通过 `WHERE masked_col = 'xxx'` 等条件子句试探原始值。若需防范此类旁路推断攻击，建议采取以下措施：
  - 结合列权限控制，不授予用户对敏感列的直接查询权限（即不将该列列入 GRANT 列表），从根本上阻断访问路径
  - 使用行权限（`WITH` 子句）限定可访问的数据范围，缩小探测面
  - 启用审计日志，监控对脱敏列的高频条件查询行为

**示例 - 按列分权限**

```sql
-- 用户 analyst 只能查看功率和时间戳列
GRANT SELECT (ts, power) ON power.meters TO analyst;

-- 用户 writer 只能向温度列写入数据
GRANT INSERT (ts, temperature) ON power.meters TO writer;

-- 用户 limited_user 只能查看设备 ID 和状态列
GRANT SELECT (device_id, status) ON power.meters TO limited_user;
```

**示例 - 列级数据脱敏**

```sql
-- 用户可以查看时间戳和设备 ID，但姓名和地址列被脱敏为 '*'
GRANT SELECT (ts, device_id, mask(name), mask(address)) ON power.meters TO analyst;

-- 结合行权限和列脱敏
GRANT SELECT (ts, mask(phone), mask(email)) ON power.users WITH region = 'cn' TO support;
```

**示例 - 结合行权限和列权限**

```sql
-- 用户只能查看特定时间范围内的功率和状态列
GRANT SELECT (ts, power, status) ON power.meters WITH ts >= '2024-01-01' TO analyst;

-- 用户只能向特定来源的传感器操作温度数据
GRANT SELECT, INSERT (ts, temperature), DELETE ON power.meters WITH source = 'sensor_001' TO collector;
```

**行/列权限优先级**

- 更新时间靠后的规则生效
- 相同更新时间，用户权限优先于角色权限
- 用户和角色不同类型的权限取并集

### 视图权限

视图权限用于控制用户对视图的访问和操作。视图权限需要单独授权，数据库权限不包含视图权限。

**常用权限组合**

| 权限               | 说明     | 使用场景       |
| ------------------ | ------ | ---------- |
| SELECT [VIEW]      | 查询视图数据 | 数据分析、报表查询  |
| DROP [VIEW]        | 删除视图   | 视图清理和维护    |
| ALTER [VIEW]       | 修改视图定义 | 视图结构调整     |
| SHOW [VIEWS]       | 查看视图列表 | 查看系统中已有的视图 |
| SHOW CREATE [VIEW] | 查看视图定义 | 了解视图的创建语句  |

**示例 - 视图权限授权**

```sql
-- 用户 analyst 可以查询 power 库中的视图 meter_stats
GRANT SELECT ON VIEW power.meter_stats TO analyst;

-- 用户可以修改视图定义
GRANT ALTER ON VIEW power.meter_stats TO maintainer;

-- 用户可以查看视图列表和定义
GRANT SHOW, SHOW CREATE ON VIEW power.meter_stats TO viewer;

-- 用户对视图有完整操作权限
GRANT ALL ON VIEW power.meter_stats TO admin_user;

-- 撤回用户的针对该视图的所有权限
REVOKE ALL ON VIEW power.meter_stats FROM analyst;
```

**视图权限特殊说明**

- **创建权限**：视图创建权通过 `CREATE VIEW` 数据库权限控制
- **所有者权限**：视图创建者默认拥有该视图的全部权限，可使用嵌套视图（视图有效用户概念）
- **嵌套视图**：被授权用户可使用视图有效用户的库、表及嵌套视图的读写权限
- **权限继承**：视图权限需单独授权，通过 `dbname.*` 进行的授权不包含视图权限

**权限优先级**

- 显式指定视图名的权限 > 通配符权限

### 主题权限

主题权限用于控制用户对消息主题的访问和操作。TDengine 支持对主题进行细粒度权限控制。

**权限应用级别**

- `*.*`：所有主题
- `dbname.topicname`：指定数据库的指定主题

**常用权限组合**

| 权限               | 说明     | 使用场景       |
| ------------------ | ------ | ---------- |
| SUBSCRIBE          | 订阅主题   | 数据消费者订阅消息流 |
| SHOW TOPICS        | 查看主题列表 | 查看系统中已有的主题 |
| SHOW CREATE TOPIC  | 查看主题定义 | 了解主题的创建语句  |
| DROP TOPIC         | 删除主题   | 主题清理和维护    |
| SHOW CONSUMERS     | 查看消费者  | 监控订阅状态     |
| SHOW SUBSCRIPTIONS | 查看订阅信息 | 了解订阅关系     |

**示例 - 主题权限授权**

```sql
-- 用户 consumer1 可以订阅 power 数据库中的 device_events 主题
GRANT SUBSCRIBE ON power.device_events TO consumer1;

-- 用户 consumer2 可以订阅所有数据库中的所有主题
GRANT SUBSCRIBE ON *.* TO consumer2;

-- 用户可以查看 power 库的所有主题信息
GRANT SHOW ON TOPIC power.* TO viewer;

-- 用户可以查看主题定义和消费者信息
GRANT SHOW CREATE, SHOW CONSUMERS ON TOPIC power.device_events TO inspector;

-- 用户对主题有完整管理权限
GRANT ALL ON TOPIC power.device_events TO admin_user;

-- 撤回 inspector 拥有的所有主题权限
REVOKE ALL ON TOPIC power.device_events FROM inspector;
```

**主题权限特殊说明**

- **创建权限**：主题创建权通过 `CREATE TOPIC` 数据库权限控制，任意用户在拥有 `CREATE TOPIC` 权限的数据库上都可以创建主题
- **删除权限**：仅主题创建者和拥有 `DROP TOPIC` 权限的用户可以删除主题
- **消费者管理**：拥有 `SHOW CONSUMERS` 权限可查看订阅该主题的消费者信息

**权限优先级**

- 显式指定主题名的权限 > 通配符 `*` 权限

### 流式计算权限

流式计算权限用于控制用户对流（Stream）的访问和操作。

**权限应用级别**

- `*.*`：所有流
- `dbname.*`：指定数据库的所有流
- `dbname.stream_name`：指定数据库的指定流

**常用权限组合**

| 权限                 | 说明    | 使用场景        |
| -------------------- | ----- | ----------- |
| SHOW [STREAMS]       | 查看流列表 | 查看系统中已有的流   |
| SHOW CREATE [STREAM] | 查看流定义 | 了解流的创建语句和配置 |
| DROP [STREAM]        | 删除流   | 流清理和维护      |
| START [STREAM]       | 启动流   | 启动数据处理      |
| STOP [STREAM]        | 停止流   | 暂停数据处理      |
| RECALCULATE [STREAM] | 重新计算流 | 流数据重新处理     |

**示例 - 流式计算权限授权**

```sql
-- 用户 processor 可以查看 power 库中的所有流
GRANT SHOW ON STREAM power.* TO processor;

-- 用户可以启动和停止特定流
GRANT START, STOP ON STREAM power.realtime_agg TO operator;

-- 用户可以查看流定义和操作流
GRANT SHOW CREATE, START, STOP ON STREAM power.* TO manager;

-- 用户对流有完整管理权限
GRANT ALL ON STREAM power.realtime_agg TO admin_user;

-- 撤回用户的启动权限
REVOKE START ON STREAM power.realtime_agg FROM operator;

-- 撤回用户针对该流的所有权限
REVOKE ALL ON STREAM power.realtime_agg FROM operator;
```

### 审计数据库

自 `v3.4.0.0` 起专门支持审计数据库：

**特性**

- 系统仅允许一个审计库
- 审计库通过 `is_audit` 属性标识（非固定名称）
- 仅 SYSAUDIT 可删除和修改审计库
- 为防止误删库，新增了 allow_drop 属性。审计库默认为 0，普通库默认为 1。删除审计库时，需要将 allow_drop 属性修改为 1。
- 审计库的时间精度默认为纳秒（ns），不允许指定为其他精度

**权限限制**

```text
❌ 任何人不允许删除审计表
❌ 任何人不允许修改审计表
❌ 任何人不允许删除审计表中的数据
✓ 仅 SYSAUDIT_LOG 角色可向审计库写入数据
✓ 仅 SYSAUDIT 角色可以查看审计库中的表数据
```

### 所有者（Owner）概念

自 `v3.4.0.0` 起明确了对象所有者的权限：

- **所有者**：数据库对象的创建者或被转移所有权的接收者
- **隐含权限**：所有者对该对象拥有无需授权的全量权限
- **管理权限**：可修改对象结构、删除对象

---

## 权限查看

```sql
-- 查看用户权限（`v3.4.0.0` 及之后）
SHOW USER PRIVILEGES
SELECT * FROM information_schema.ins_user_privileges
```

```sql
taos> SHOW user privileges;
 user_name |    priv_type    |  priv_scope | db_name | table_name | condition |  notes | columns |        update_time         |
===============================================================================================================================
 u1        | CREATE DATABASE | CLUSTER     |         |            |           |        |         |                            |
 u1        | SUBSCRIBE       | TOPIC       | d0      | topic1     |           |        |         |                            |
 u1        | USE DATABASE    | DATABASE    | d0      |            |           |        |         |                            |
 u1        | CREATE TABLE    | DATABASE    | d0      |            |           |        |         |                            |
 u1        | ALTER           | VIEW        | d0      | v1         |           |        |         |                            |
 u1        | SELECT VIEW     | VIEW        | d0      | v1         |           |        |         |                            |
 u1        | SELECT          | TABLE       | d0      | stb0       |           |        | ts,c0   | 2026-01-28 14:39:56.960258 |
 u1        | INSERT          | TABLE       | d0      | stb0       |           |        | ts,c0   | 2026-01-28 14:39:56.977788 |
 u2        | CREATE DATABASE | CLUSTER     |         |            |           |        |         |                            |
```

```sql
-- 查看角色权限（`v3.4.0.0` 及之后）
SHOW ROLE PRIVILEGES
SELECT * FROM information_schema.ins_role_privileges
```

```sql
taos> SHOW role privileges;
 role_name    |    priv_type        |  priv_scope | db_name | table_name | condition |  notes | columns | update_time |
 ======================================================================================================================
 SYSSEC       | SHOW CREATE         | TABLE       |  *      |  *         |           |        |         |             |
 SYSSEC       | SHOW                | VIEW        |  *      |  *         |           |        |         |             |
 SYSSEC       | SHOW CREATE         | VIEW        |  *      |  *         |           |        |         |             |
 SYSSEC       | SHOW                | TSMA        |  *      |  *         |           |        |         |             |
 SYSSEC       | SHOW CREATE         | TSMA        |  *      |  *         |           |        |         |             |
 SYSAUDIT_LOG | USE AUDIT DATABASE  | CLUSTER     |         |            |           |        |         |             |
 SYSAUDIT_LOG | CREATE AUDIT TABLE  | CLUSTER     |         |            |           |        |         |             |
 SYSAUDIT_LOG | INSERT AUDIT TABLE  | CLUSTER     |         |            |           |        |         |             |
```

---

## 高级安全特性

### 强制三权分立（SoD Mandatory）

#### 可用性

从 `v3.4.1.6` 起可用（企业版）。

强制三权分立（Mandatory Separation of Duties，简称 SoD mandatory）在"三权分立"基础上进一步强制执行：一旦启用，系统将持续验证三位安全角色均有在线并启用的持有者，禁止将三个角色中的任意两个同时授予同一用户，并自动禁用 root 账户。

#### 启用 SoD Mandatory

```sql
-- 启用强制三权分立（执行者须拥有 ALTER SECURITY POLICY 权限或 SYSSEC 角色）
ALTER CLUSTER 'sod' 'mandatory';

-- 或使用全称
ALTER CLUSTER 'separation_of_duties' 'mandatory';
```

**前置条件** 执行前系统必须已存在：

- 至少一个持有 SYSDBA 角色、状态为启用的非 root 用户
- 至少一个持有 SYSSEC 角色、状态为启用的非 root 用户
- 至少一个持有 SYSAUDIT 角色、状态为启用的非 root 用户

否则报错（示例）：

```text
No enabled non-root user with SYSDBA role found to satisfy SoD policy
```

#### SoD Mandatory 激活后的行为

| 行为 | 说明 |
|------|------|
| root 账户自动禁用 | 激活后 root 不可用于日常操作 |
| 三权持续验证 | 任何使三权缺失角色的操作（DROP USER、REVOKE ROLE、禁用用户）均报错 |
| 不可停用 | SoD mandatory 一旦激活不可撤销 |
| 重复激活幂等 | 已激活状态下再次执行无副作用 |

**查看 SoD 状态**

```sql
SELECT
  name,
  mode
FROM information_schema.ins_security_policies
WHERE name = 'SoD';

-- 或
SHOW SECURITY_POLICIES;
```

### 强制访问控制（MAC）

#### 可用性

从 `v3.4.1.6` 起可用（企业版）。

强制访问控制（Mandatory Access Control，简称 MAC）通过对用户和数据库对象分配 **安全等级**（Security Level），强制执行"禁止上读（No-Read-Up，NRU）"和"禁止下写（No-Write-Down，NWD）"规则，防止高密级数据流向低密级用户。

#### 安全等级定义

安全等级取值范围为 0～4（integers，递增为敏感级别递增）。用户定义为区间 `[min_level, max_level]`，数据库对象定义为单一级别。

| 等级 | 含义             |
| --- | ---------------- |
| 0  | 公开（Public）       |
| 1  | 内部（Internal）     |
| 2  | 保密（Confidential） |
| 3  | 机密（Secret）       |
| 4  | 绝密（Top Secret）   |

#### 设置安全等级

```sql
-- 创建时可指定安全等级（持有 ALTER SECURITY POLICY 权限方可指定 > 0；SYSSEC 角色默认拥有该权限）
CREATE USER user_name PASS 'password' SECURITY_LEVEL min_level, max_level;
CREATE DATABASE db_name SECURITY_LEVEL level;
CREATE STABLE db_name.stb_name (...) TAGS (...) SECURITY_LEVEL level;

-- 创建后修改（需 ALTER SECURITY POLICY 权限）
ALTER USER user_name SECURITY_LEVEL min_level, max_level;
ALTER DATABASE db_name SECURITY_LEVEL level;
ALTER TABLE db_name.stb_name SECURITY_LEVEL level;
```

**默认值**

| 对象 | MAC 未激活 | MAC 已激活 |
|------|-----------|-----------|
| user（普通） | `[0,0]` | `[0,0]` |
| user（root） | `[0,4]`，不可修改 | `[0,4]`，不可修改 |
| db（普通） | `0` | 创建者的 `maxSecLevel` |
| db（audit） | `4`，不可修改 | `4`，不可修改 |
| stb | `0` | `max(creator.maxSecLevel, db.security_level)` |
| child table | 继承所属 stb | 继承所属 stb |
| normal table | 继承所属 db | 继承所属 db |

**角色等级下限（Role Floor Constraint）**

| 角色 | minSecLevel 最低要求 | maxSecLevel 最低要求 |
|------|----------------------|----------------------|
| SYSDBA | 0 | 3 |
| SYSSEC | 4 | 4 |
| SYSAUDIT | 4 | 4 |
| SYSAUDIT_LOG | 4 | 4 |
| 直接持有 `ALTER SECURITY POLICY` 权限的用户（非角色继承） | 无约束 | 4 |
| 普通用户 | 无约束（默认 `[0,0]`）| 无约束 |

- MAC **未激活** 时：GRANT 角色和 ALTER USER security_level 均不检查等级下限。NRU、NWD 以及等级压制规则均 **不生效**。用户的 SECURITY_LEVEL 可正常设置；数据库与超级表的 SECURITY_LEVEL **不允许设置为 >0**（设置为 0 始终允许）。
- MAC **已激活** 时：GRANT 角色要求用户的 `minSecLevel` 和 `maxSecLevel` 均满足该角色的下限约束，否则报错。ALTER USER security_level 不得将 minSecLevel 或 maxSecLevel 降低至当前已持有角色的下限以下。**此外，直接持有 `ALTER SECURITY POLICY`（非角色继承）的用户，其 maxSecLevel 不得降至 4 以下。**
- **受信主体豁免**：持有 `ALTER SECURITY POLICY` 权限的用户（即持有 SYSSEC 角色者）在设置安全等级时不受升级防护（escalation prevention）限制，可自由设置目标用户的安全等级。设置该权限是为了 taosX 数据同步，使用时，建议限制账户登录的 [IP 白名单](./01-user.md#ip-白名单与黑名单)，除此之外，不建议为用户授予 `ALTER SECURITY POLICY` 权限。

#### 启用 MAC

```sql
-- 启用强制访问控制（需 ALTER SECURITY POLICY 权限，SYSSEC 角色默认拥有该权限）
ALTER CLUSTER 'MAC' 'mandatory';

-- 或使用全称
ALTER CLUSTER 'mandatory_access_control' 'mandatory';
```

**激活预检查（Pre-activation Check）：** 执行前系统扫描 **所有持有系统角色的用户** 以及 **直接持有 `ALTER SECURITY POLICY` 权限的用户**（**含已禁用的用户**）。
其中：系统角色持有者按角色下限检查 `minSecLevel` 和 `maxSecLevel`；直接持有 `ALTER SECURITY POLICY`（非角色继承）的用户仅检查 `maxSecLevel=4`。遇到第一个不满足的用户立即中止并返回错误，错误消息中包含该用户的名称，例如：

```text
Cannot enable MAC: user 'u_sec1' maxSecLevel(1) < required maxFloor(4) (role constraint). Please ALTER USER u_sec1 SECURITY_LEVEL 4,4 to satisfy constraints first.
```

> **注意**：若存在多个阻塞用户，每次激活只报告第一个。修复后重试可能仍报新的阻塞用户名。

**排查方式**

```sql
-- 查看当前系统角色持有者及其安全等级
SELECT name, sec_levels FROM information_schema.ins_users;

-- 方式一：将阻塞用户的安全等级提升至满足角色下限
-- SYSSEC/SYSAUDIT/SYSAUDIT_LOG（下限=[4,4]）：
ALTER USER u_sec1 SECURITY_LEVEL 4,4;
-- SYSDBA（下限=[0,3]）：
ALTER USER u_dba1 SECURITY_LEVEL 0,3;

-- 方式二：撤销系统角色，使该用户不再触发下限检查
REVOKE ROLE `SYSSEC` FROM u_sec1;
```

> **重要**：撤销角色 **不会** 自动重置用户的 `security_level`。撤销系统角色后，用户保留原有安全等级，如需重置请手动执行 `ALTER USER ... SECURITY_LEVEL`。

#### MAC 访问控制规则

MAC 激活后，所有数据访问均额外受到以下规则约束（在 DAC 权限检查之后执行）：

| 规则 | 描述 | 说明 |
|------|------|------|
| NRU（禁止上读）| 用户 maxSecLevel **≥** 对象 secLevel → 允许 SELECT | 高密级数据不可被低密级用户读取 |
| NWD（禁止下写）| 用户 minSecLevel **≤** 对象 secLevel → 允许 INSERT | 高密级用户不可向低密级对象写入 |

- 子表继承父超级表的 secLevel；普通表继承所在数据库的 secLevel。
- 用户 security_level 为 `[0, 4]`（即 minSecLevel=0, maxSecLevel=4）时命中 **快速路径**（无需查询元数据），对性能无任何影响。

**查看 MAC 状态**

```sql
SELECT
  name,
  mode,
  operator,
  activate_time
FROM information_schema.ins_security_policies
WHERE name = 'MAC';
```

#### MAC 相关错误码

| 错误码（内部宏名）                        | 用户可见错误信息 | 触发场景 |
| ---------------------------------------- | --- | --- |
| `TSDB_CODE_MAC_INSUFFICIENT_LEVEL`       | `Insufficient user security level for the operation` | SELECT 时用户 maxSecLevel 低于对象 secLevel（NRU 读拒绝）；或 CREATE/ALTER USER SECURITY_LEVEL 时目标 maxSecLevel 超过操作者自身 maxSecLevel（MAC 激活且操作者非受信主体时） |
| `TSDB_CODE_MAC_NO_WRITE_DOWN`            | `User security level is too high to write (No-Write-Down)` | INSERT 时用户 minSecLevel 高于对象 secLevel（NWD 写拒绝） |
| `TSDB_CODE_MAC_SEC_LEVEL_CONFLICTS_ROLE` | `Security level is below the minimum required by user's current roles` | MAC 激活时：GRANT 角色给 minSecLevel/maxSecLevel 不满足该角色等级下限的用户；或 ALTER USER SECURITY_LEVEL 使 minSecLevel/maxSecLevel 低于用户已持有角色的等级下限 |
| `TSDB_CODE_MAC_OBJ_LEVEL_BELOW_DB`       | `Object level below database security level` | 设置超级表 secLevel 低于所在 DB 的 secLevel（DB 作为容器，对象等级不得低于 DB 等级） |
| `TSDB_CODE_MAC_PRECHECK_FAILED`          | `Cannot enable MAC: user with security policy privilege has insufficient security level; upgrade user level first` | MAC 激活预检查失败：系统角色持有者不满足角色下限，或直接持有 `ALTER SECURITY POLICY` 权限的用户 `maxSecLevel < 4` |
| `TSDB_CODE_MAC_INVALID_LEVEL`            | `Security level out of valid range [0-4]` | secLevel 超出有效范围 [0,4] |

---

## 最佳实践

### `3.3.x.y` 及更早版本

1. 使用 root 创建业务用户，按最小权限原则授权
2. 只读应用仅授予 READ 权限
3. 写入应用仅授予 WRITE 权限
4. 利用标签过滤限制用户访问特定子表

### `v3.4.0.0` 及之后版本

1. **立即分离三权限**：初始化后，将 SYSDBA/SYSSEC/SYSAUDIT 分配给不同用户
2. **禁用 root 日常操作**：配置完成后，不再使用 root 进行日常运维
3. **使用角色简化权限**：创建通用角色，授权给用户
4. **启用 SoD Mandatory**：分离三权后，执行 `ALTER CLUSTER 'sod' 'mandatory'` 强制执行三权分立；激活后 root 自动禁用，系统持续验证三权存续
5. **启用 MAC**（可选）：先执行 `ALTER CLUSTER 'MAC' 'mandatory'`，如果报错，则根据提示信息调整相关用户的 security_level；激活后不可停用

**示例 - 创建只读分析角色**

```sql
CREATE ROLE analyst_role;

GRANT SHOW, SELECT ON power.* TO analyst_role;

GRANT SHOW, USE ON DATABASE power TO analyst_role;

GRANT ROLE analyst_role TO analyst_user;
```

**示例 - 创建数据写入角色**

```sql
CREATE ROLE writer_role;

GRANT INSERT ON power.* TO writer_role;

GRANT SHOW, USE, CREATE TABLE ON DATABASE power TO writer_role;

GRANT ROLE writer_role TO writer_user;
```

**示例 - 安全审计配置**

```sql
-- 创建审计库
CREATE DATABASE audit_db
  KEEP 36500d
  IS_AUDIT 1
  ENCRYPT_ALGORITHM 'SM4-CBC'
  WAL_LEVEL 2;

-- 创建审计员
CREATE USER audit_user
  PASS 'AuditPass123!@#';

GRANT ROLE `SYSAUDIT` TO audit_user;

-- 创建审计日志角色（用于应用写入）
CREATE ROLE audit_logger;

GRANT ROLE `SYSAUDIT_LOG` TO audit_logger;
```

---

## 兼容性与升级

| 特性 | `3.3.x.y` 及更早 | `v3.4.0.0` 及之后 | `v3.4.0.11` 及之后 | `v3.4.1.6` 及之后 |
|------|---------|----------|-----------|----------|
| CREATE/ALTER/DROP USER | ✓ | ✓ | ✓ | ✓ |
| GRANT/REVOKE READ/WRITE | ✓ | ✗ | ✓ | ✓ |
| 视图/订阅权限 | ✓ | ✓ | ✓ | ✓ |
| 角色管理 | ✗ | ✓ | ✓ | ✓ |
| 三权分立 | ✗ | ✓ | ✓ | ✓ |
| 强制三权分立（SoD Mandatory）| ✗ | ✗ | ✗ | ✓ |
| 强制访问控制（MAC）| ✗ | ✗ | ✗ | ✓ |
| 细粒度权限 | ✗ | ✓ | ✓ | ✓ |
| 审计数据库 | ✗ | ✓ | ✓ | ✓ |

### 升级说明

从 `3.3.x.y` 或更早版本升级到 `v3.4.0.0` 及之后时，系统会自动完成以下迁移操作：

#### 1. 权限自动转换

低版本中已设置的权限会自动转换为 `v3.4.0.0` 及之后版本的权限格式：

- 升级前后可通过 `SHOW USER PRIVILEGES` 命令查看和验证权限转换结果

#### 2. 用户角色映射

低版本中已创建的用户会根据其权限状态自动映射：

- root 用户默认拥有 SYSDBA、SYSSEC、SYSAUDIT 三个系统角色的全部权限
- 升级后可通过 `SHOW USERS` 命令查看用户列表及其角色信息

#### 3. 系统角色初始化

升级时会自动创建系统内置角色并配置相应权限：

- 自动创建 SYSDBA、SYSSEC、SYSAUDIT、SYSAUDIT_LOG、SYSINFO_0、SYSINFO_1 等系统角色
- 系统角色权限由系统预定义，不可通过命令行修改（支持升级自动更新）
- 升级后可通过 `SHOW ROLES` 和 `SHOW ROLE PRIVILEGES` 命令查看系统角色及其权限

#### 4. 升级后权限配置

升级至 `v3.4.0.0` 及之后版本后，如需为用户或角色设置权限，请参照新的权限管理模型：

- 系统权限配置请参考[系统权限管理](#系统权限管理)章节
- 对象权限配置请参考[对象权限管理](#对象权限管理)章节
- 权限配置示例请参考[最佳实践](#最佳实践)章节
- 配置完成后可通过 `SHOW USER PRIVILEGES` 和 `SHOW ROLE PRIVILEGES` 命令验证权限设置

#### 升级注意事项

| 项目 | 说明 |
|------|------|
| ✓ 自动升级 | 支持从低版本停机后自动升级到 `v3.4.0.0` 及之后 |
| ✗ 滚动升级 | 不支持滚动升级，必须停机升级 |
| ✗ 版本回退 | 升级后无法降级到低版本 |
| ⚠️ 升级前备份 | 建议执行 `SHOW USER PRIVILEGES` 并保存输出结果 |
| ⚠️ 升级后验证 | 建议验证权限转换是否符合预期，特别是关键业务用户的权限 |
| ⚠️ 三权分离 | 升级后建议立即执行[三权分立](#三权分立概述)配置，停用 root 日常使用 |
