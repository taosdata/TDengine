---
sidebar_label: 虚拟表
title: 虚拟表
description: 对虚拟表的各种管理操作
---

## 虚拟表概述

虚拟表是一类逻辑表，不直接存储数据。查询虚拟表时，TDengine 会根据虚拟表定义，从一个或多个真实表或已有虚拟表中读取列数据，并按时间戳对齐后生成结果。

虚拟表包括以下几类：

- 虚拟普通表：独立存在的虚拟表，可直接定义列与数据源的对应关系。
- 虚拟超级表：作为模板定义一组虚拟子表的公共列和标签，本身不直接保存数据。
- 虚拟子表：以虚拟超级表为模板创建，列数据来自其他表，标签可以是常量，也可以引用其他表的标签。此外，虚拟子表还可以拥有独立于虚拟超级表的自有列与自有标签，详见[创建虚拟子表](#创建虚拟子表)与[修改虚拟子表](#修改虚拟子表)。

## 创建虚拟表

`CREATE VTABLE` 语句用于创建虚拟普通表和以虚拟超级表为模板创建虚拟子表。

### 创建虚拟超级表

见 [创建超级表](./03-stable.md#创建超级表) 中的 `VIRTUAL` 参数。

### 创建虚拟普通表

```sql
CREATE VTABLE [IF NOT EXISTS] [db_name.]vtb_name (
  ts_col_name timestamp,
  create_definition[ ,create_definition] ...
)
  [reference_definition | series_definition] ...
  [TAGS (vtag_def [, vtag_def] ...)]

  create_definition:
    vtb_col_name column_definition

  column_definition:
    type_name [FROM column_reference]

  column_reference:
    [db_name.]table_name.col_name
    | ext_source_name.db_name.table_name.col_name [WHERE filter_condition]
    | ext_source_name.db_name.schema_name.table_name.col_name [WHERE filter_condition]
    | reference_alias.col_name [WHERE filter_condition]
    | series_alias.col_name

  reference_definition:
    REFERENCE reference_alias AS external_table_path TIMESTAMP time_column

  series_definition:
    SERIES series_alias AS ext_source_name.db_name.measurement_name
        (tag_name = 'tag_value' [, tag_name = 'tag_value'] ...)

  vtag_def:
    tag_name type_name = const_value
    | tag_name type_name FROM [db_name.]table_name.tag_name
```

引用 TDengine 表或已有虚拟表时，`column_reference` 使用 `[db_name.]table_name.col_name`，因此列定义仍为 `type_name [FROM [db_name.]table_name.col_name]`。`ext_source_name` 表示已创建的外部数据源，`series_alias` 表示 InfluxDB 的 `SERIES` 声明别名，`reference_alias` 表示指定外部时间列的 `REFERENCE` 声明别名。外部引用的可选 `WHERE filter_condition` 见 [外部列引用条件过滤](#外部列引用条件过滤)。SQL Server 外部列引用支持三种形式：三段式 `ext_source_name.table_name.col_name`（需源配置默认 `DATABASE` 和 `SCHEMA`）、四段式 `ext_source_name.schema.table_name.col_name`（需源配置默认 `DATABASE`）和五段式 `ext_source_name.database.schema.table_name.col_name`；相对形式在创建时会展开为五段式完整命名空间存储。

InfluxDB 1.8 和 3.x 的列引用均使用 `ext_source_name.table_name.col_name`（需源配置默认 `DATABASE`）或 `ext_source_name.db_name.table_name.col_name`。1.8 的 RP 由外部源的 `retention_policy` 选择，不写入列路径；`SERIES` 目标仍为三段式。配置和示例见 [联邦查询的 InfluxDB SERIES 列引用](../04-data-query/06-federated-query.md#influxdb-series-列引用)。

上述 `column_reference` 定义也适用于虚拟子表的列引用列表，以及 `ALTER VTABLE` 的 `ADD COLUMN ... FROM` 和 `ALTER COLUMN ... SET`。

创建虚拟普通表时可以通过 `TAGS` 子句声明标签，详见下方“虚拟普通表标签”章节。

### 创建虚拟子表

```sql
CREATE VTABLE [IF NOT EXISTS] [db_name.]vtb_name (create_definition[ ,create_definition] ...)
  USING [db_name.]stb_name
    [(tag_definition [, tag_definition] ...)]
    TAGS (tag_value [, tag_value] ...)
    [reference_definition | series_definition] ...

create_definition:
    [stb_col_name FROM] column_reference
  | owned_col_name type_name [FROM column_reference]

tag_definition:
    tag_name
  | owned_tag_name type_name

tag_value:
    const_value
  | [tag_name] FROM [db_name.]table_name.tag_name
  | [db_name.]table_name.tag_name
```

#### 批量创建虚拟子表

一条 `CREATE VTABLE` 语句可以包含多个虚拟子表建表子句。各子句之间不使用逗号分隔，每个子句都可以独立指定 `IF NOT EXISTS`、虚拟超级表、列引用、标签值、标签引用、`REFERENCE` 和 `SERIES`。

```sql
CREATE VTABLE IF NOT EXISTS meter_v1 (
  voltage FROM source_meter_1.voltage,
  current FROM source_meter_1.current
)
  USING meters_vst
  TAGS ('beijing', 1)
IF NOT EXISTS meter_v2(
  voltage FROM s2.voltage,
  current FROM s2.current
)
  USING meters_vst
  TAGS ('shanghai', 2)
  SERIES s2 AS influx_src.metrics.meters(site = 'shanghai');
```

批量创建虚拟子表时应注意：

- `IF NOT EXISTS` 只作用于紧随其后的一个虚拟子表。
- 每个目标虚拟子表必须与其 `USING` 指定的虚拟超级表位于同一数据库；不同子句可以使用不同的数据库、虚拟超级表或 vgroup。
- 系统会在发送建表请求前校验全部子句。任一子句存在语法、元数据、权限或引用错误时，不创建任何虚拟子表。
- 请求进入服务端后不保证整批原子性。部分虚拟子表创建成功后发生错误时，已经创建的虚拟子表不会自动回滚。可为所有子句指定 `IF NOT EXISTS` 后重试。
- 一个子句不能引用同一批量语句中创建的另一个虚拟子表；所有引用源必须在执行语句前存在。
- 虚拟普通表和虚拟超级表不支持批量创建，一条语句中也不能混合创建普通子表、虚拟普通表和虚拟子表。

**`tag_value` 语法说明**

- `const_value`：使用字面量常量作为标签值，与普通子表行为一致。
- `FROM [db_name.]table_name.tag_name`：标签引用（tag-ref），引用指定表的标签列。省略 `tag_name` 前缀时，目标标签名与源标签名相同；指定 `tag_name FROM ...` 时，可将源标签映射到不同名称的目标标签。
- `[db_name.]table_name.tag_name`：不带 `FROM` 的标签引用简写，常用于 `ALTER VTABLE ... SET TAG`。

此语法与列引用的 `[stb_col_name FROM] table_name.col_name` 设计一致：`FROM` 关键字前的名称为虚拟表侧的名称，`FROM` 后为数据源侧的名称。

**自有列与自有标签（owned column / owned tag）**

虚拟子表可以拥有独立于虚拟超级表的成员。语法上靠是否携带显式类型区分：

- `create_definition` 中**不带类型**的 `[stb_col_name FROM] table_name.col_name` 为对齐列（既有语义，按名或按位置对齐虚拟超级表列）；**带显式类型**的 `owned_col_name type_name [FROM table_name.col_name]` 声明**自有列**——列名不在虚拟超级表 schema 中。携带 `FROM` 时该列绑定数据源；省略 `FROM` 时声明为**未绑定**的自有列（自 `v3.4.3.10` 起支持），其状态与绑定后执行 `ALTER COLUMN ... SET NULL` 相同，之后可用 `ALTER COLUMN ... SET` 绑定。未绑定列在已有时间轴上返回 `NULL`。对虚拟超级表已有的列再声明类型会报错。
- `tag_definition` 中**不带类型**的 `tag_name` 为按名绑定虚拟超级表标签（既有语义）；**带显式类型**的 `owned_tag_name type_name` 声明**自有标签**，其值在 `TAGS(...)` 中按位置给出，可为字面量、`NULL` 或标签引用。位置式标签绑定（不写标签清单）不支持声明自有标签。

**示例**

```sql
CREATE TABLE ev_log (
  ts    TIMESTAMP,
  event BIGINT
);

CREATE VTABLE v_d1 (
  switch FROM p10.val,  -- 对齐列：不带类型
  ext_ev BIGINT FROM ev_log.event -- 自有列：显式类型 + 引用
)
    USING v_devices (device, -- 对齐标签：按名绑定
    owner VARCHAR(16) -- 自有标签：显式类型
  )
  TAGS ('d1', 'alice');
```

自有列、自有标签只存在于该虚拟子表本身：直接查询该子表时可见（`SELECT *` 的结果中自有列排在虚拟超级表列之后），查询虚拟超级表时**不可见**，虚拟超级表的 schema 不受影响。

未绑定的自有列没有数据源，不提供数据，也不参与时间戳并集；与其他列一起查询时，该列取值为 `NULL`。裸声明不能携带 `WHERE` 过滤条件（`WHERE` 只能紧跟 `FROM` 引用），自有列也不能声明 `PRIMARY KEY`。

**使用说明**

1. 虚拟表（列）名命名规则参见 [名称命名规则](../11-appendix/02-limit.md#名称命名规则)。
2. 虚拟表中列的最大个数为 32767。
3. 表名最大长度为 192。
4. 表的第一个字段必须是 `TIMESTAMP`，并且系统自动将其设为主键。
5. 表的每行长度不能超过 512 KiB。每个 `VARCHAR`、`NCHAR`、`GEOMETRY` 类型的列还会额外占用 2 个字节的存储位置。
6. 使用 `VARCHAR`、`NCHAR`、`GEOMETRY` 数据类型时，需指定其最长字节数。例如 `VARCHAR(20)` 表示最长 20 字节。
7. 虚拟表不支持 `BLOB` 和 `MEDIUMBLOB` 数据类型。
8. 创建虚拟表时使用 `FROM` 指定列的数据源，支持使用 `db_name` 跨库指定数据源。不指定 `db_name` 时默认使用当前数据库；若未使用数据库且未指定 `db_name`，则会报错。
9. 创建虚拟表时不能显式指定 `ts` 列的数据源。`ts` 列的取值是参与查询的列对应时间轴的并集。`REFERENCE` 绑定使用声明选定的时间列，其他绑定使用其既有时间轴。
10. 虚拟超级表下只支持创建虚拟子表，虚拟子表也只能以虚拟超级表为模板创建。
11. 创建虚拟表时需要保证虚拟表中的列、标签与指定的数据源列、标签的数据类型相同，否则会报错。
12. 在同一个数据库内，虚拟表名称不允许重名，虚拟表名和表名也不允许重名。虚拟表名和视图名允许重名但不推荐；当视图与虚拟表重名时，写入、查询、授权、回收权限等操作优先使用同名表。
13. 创建虚拟子表和虚拟普通表时，使用 `FROM` 指定某一列的数据来源时，该列支持来源于普通表、普通子表以及已有虚拟表；不支持来源于 TDengine 超级表、视图或有复合主键的 TDengine 表。MySQL、PostgreSQL、SQL Server 外部表的引用规则见 [外部列引用条件过滤](#外部列引用条件过滤)。
14. 创建虚拟子表时，`TAGS (...)` 中的标签既可以使用常量值，也可以使用标签引用（语法见上方 `tag_value` 定义）。跨库时可写成 `db_name.table.tag`。
15. 引用相关的限制和行为详见下方“当前支持的引用能力”章节。
16. 虚拟普通表的标签（`TAGS` 子句）规则详见下方“虚拟普通表标签”章节。
17. 自有列可以不携带 `FROM`，声明为未绑定状态，但不支持存储本地数据；绑定时引用目标必须是数据列（不能是标签列），类型必须与声明一致，且不允许形成引用环。
18. 自有标签不支持 `JSON` 和 `DECIMAL` 类型；虚拟超级表仅有单个 `JSON` 标签时，不可再为虚拟子表声明自有标签。
19. 列名与标签名共享同一个名字空间：自有列/自有标签的名称不得与虚拟超级表的列、标签及其他自有成员重名。此外，`ALTER STABLE` 为虚拟超级表引入的新列名/标签名若被任一虚拟子表的自有成员占用，该 `ALTER` 会失败。
20. 虚拟普通表的列定义必须带类型（`name TYPE [FROM ...]`）；不带类型的 `name FROM ...` 形式仅用于虚拟子表的对齐列。

### 显式指定外部时间列

虚拟普通表和虚拟子表可以通过 `REFERENCE` 选择 MySQL、PostgreSQL、SQL Server 或 Oracle 外部表或视图中的时间列。源对象可以没有主键，选定的时间列也可以是普通数据列。该列的连接器映射类型必须为 `TIMESTAMP`，虚拟表所在数据库的 `PRECISION` 必须满足所选列的精度要求。时间值转换、时区解释和精度校验沿用联邦查询规则。

`REFERENCE` 声明保存源对象和时间列，各数据列通过 `reference_alias.column_name` 绑定值列，并分别保存自己的可选 `WHERE` 条件。过滤条件沿用下节的表达式和类型规则，允许按业务需要过滤任意列，也允许仅过滤部分主键列。每次查询根据参与读取的列绑定生成时间轴，未被列使用的声明不产生时间戳。

```sql
CREATE VTABLE readings (
  ts    TIMESTAMP,
  value DOUBLE FROM r1.value WHERE device = 'd1'
) REFERENCE r1 AS sqlsrc.telemetry.dbo.readings_view TIMESTAMP EventTime;

CREATE STABLE readings_vst (
  ts    TIMESTAMP,
  value DOUBLE
) TAGS (
  device VARCHAR(16)
)
  VIRTUAL 1;

CREATE VTABLE readings_d1 (
  value FROM r1.value WHERE device = 'd1',
  extra_value DOUBLE
)
  USING readings_vst
  TAGS ('d1') REFERENCE r1 AS sqlsrc.telemetry.dbo.readings_view TIMESTAMP EventTime;
```

示例假设 SQL Server 视图 `readings_view` 的 `EventTime` 可映射为 `TIMESTAMP`，`value` 可映射为 `DOUBLE`。同一外部对象可以通过多个别名选择相同或不同的时间列。虚拟普通表的声明位于列列表之后、`TAGS` 之前，虚拟子表的声明位于 `TAGS` 之后。多个 `REFERENCE` 和 `SERIES` 可以交错声明，以空白分隔。

未加反引号的别名转换为小写，加反引号的别名保留大小写。`REFERENCE` 和 `SERIES` 共享别名空间，并沿用既有重名检查。对于两段式 `alias.column`，依次尝试精确匹配的 `REFERENCE` 别名、同名本地表、按声明顺序忽略大小写匹配的 `REFERENCE` 别名，然后进入既有来源解析。混合声明同时产生不同的 `REFERENCE` 与 `SERIES` 候选时返回名称歧义错误。可使用 `db_name.table_name.column_name` 指定同名本地表。源对象和值列、时间列的大小写规则由对应外部源决定。

每张虚拟普通表或虚拟子表最多保存 128 个 `REFERENCE` 声明，包含暂时没有依赖列的声明。声明保存创建或修改时展开的完整源对象身份，后续 `USE` 或源默认命名空间变更不改变已保存的绑定。

已有虚拟普通表和虚拟子表也支持以下操作。

```sql
ALTER VTABLE readings ADD REFERENCE r2 AS sqlsrc.telemetry.dbo.readings_view
    TIMESTAMP CollectedAt;
ALTER VTABLE readings ALTER COLUMN value SET r2.value WHERE device = 'd1';
ALTER VTABLE readings MODIFY REFERENCE r2 AS sqlsrc.telemetry.dbo.readings_view
    TIMESTAMP EventTime;
ALTER VTABLE readings ALTER COLUMN value SET NULL;
ALTER VTABLE readings REMOVE REFERENCE r2;
```

`ADD REFERENCE` 保存新声明，已有列通过显式绑定变更使用它。`MODIFY REFERENCE` 必须完整指定源对象与时间列，校验全部依赖列的列名、类型和保存的过滤条件后统一生效。`MODIFY` 和 `REMOVE` 使用标识符处理后的保存别名精确查找。删除声明前，需要先解除或迁移全部依赖列。`SET NULL` 清除列绑定及其过滤条件，声明由 `REMOVE REFERENCE` 单独删除。删除虚拟表时，其引用声明一并删除。

查询按选定时间列读取，经列级过滤后实际消费的原始记录在时间对齐之前进行检查。时间为 `NULL`、重复或逆序时，查询返回错误。检查跨取数批次持续进行，覆盖本次实际消费的输入。符合既有优化条件的 `LIMIT` 可以下推，`OFFSET` 在本地时间校验、对齐和查询过滤之后执行。查询成功表示本次消费的输入通过检查。

### 外部列引用条件过滤

虚拟普通表和虚拟子表可以直接引用 MySQL、PostgreSQL 或 SQL Server 外部表的数据列，并在列引用后指定 `WHERE`。条件保存在虚拟表定义中，每次查询先在外部表上过滤，再将各引用列的数据按时间戳对齐。

```sql
filter_condition:
  column_name comparison_operator literal
  | (filter_condition)
  | filter_condition AND filter_condition

comparison_operator: = | != | <> | < | <= | > | >=
```

**过滤条件限制**

- `WHERE` 支持直接引用 MySQL、PostgreSQL 或 SQL Server 外部表的数据列，以及 MySQL、PostgreSQL、SQL Server 或 Oracle 的 `REFERENCE` 数据列绑定。引用 TDengine 表、其他虚拟表、标签列或 InfluxDB `SERIES` 时不能追加此条件。通过其他虚拟表间接引用时，底层已经保存的过滤条件仍然有效。
- 使用直接外部列路径时，外部表必须有主键，且主键中恰好有一个可映射为 TDengine `TIMESTAMP` 的列。若有其他主键列，必须在每个列引用的 `WHERE` 中用 `列名 = 字面量` 覆盖所有这些列，以保证过滤后每个时间戳至多一行。主键只有时间戳列时，可以省略 `WHERE`。
- 比较式左侧必须是当前外部表中不带表名或数据库名前缀的列名，右侧必须是数字、字符串或布尔字面量。条件也可以使用未被引用的外部列；字面量必须能转换为该列的数据类型，时间戳值必须使用字符串字面量。
- 同一过滤条件内，每个外部列只能出现一次。MySQL 和 SQL Server 列名匹配不区分大小写（SQL Server 由 database 排序规则决定）；PostgreSQL 列名匹配区分大小写，未加反引号的标识符会转为小写，引用包含大写字母的列名时须用反引号保留大小写。例如，PostgreSQL 中的 `device` 和 `Device` 是不同列，可以分别用于同一过滤条件。直接外部列路径的非时间戳主键列只允许 `=`；其他列可以使用上方列出的比较运算符。多个比较式只能用 `AND` 连接，允许括号。
- 不支持 `OR`、`NOT`、`IN`、`LIKE`、`IS NULL`、`NULL` 值、函数、算术表达式、子查询或参数占位符。`BETWEEN` 会展开为对同一列的两次比较，因此也不支持。
- 查询语句中的 `WHERE` 不能代替列定义中必需的主键过滤条件。不同列可以引用同一外部表的不同过滤结果；各列独立过滤，时间戳取参与查询的引用列过滤结果的并集，缺失值填充为 `NULL`。

假设已创建 MySQL 外部数据源 `mysql_src`，其中 `metrics.readings` 有 `ts`、`device`、`tenant`、`v`、`w` 列，主键为 `(ts, device, tenant)`，`ts` 映射为 `TIMESTAMP`，`v` 和 `w` 映射为 `INT`：

```sql
CREATE VTABLE filtered_readings (
  ts TIMESTAMP,
  a  INT FROM mysql_src.metrics.readings.v WHERE device = 'd1' AND tenant = 1,
  b  INT FROM mysql_src.metrics.readings.w WHERE device = 'd2' AND tenant = 1
);

CREATE STABLE filtered_stable (
  ts TIMESTAMP,
  a  INT
) TAGS (
  site INT
)
  VIRTUAL 1;

CREATE VTABLE filtered_child (
  a FROM mysql_src.metrics.readings.v WHERE device = 'd1' AND tenant = 1
)
  USING filtered_stable
  TAGS (1);

ALTER VTABLE filtered_readings ADD COLUMN c INT FROM mysql_src.metrics.readings.v WHERE device = 'd1' AND tenant = 1 AND v >= 10;

ALTER VTABLE filtered_readings ALTER COLUMN a SET mysql_src.metrics.readings.v WHERE device = 'd2' AND tenant = 1;

ALTER VTABLE filtered_readings ALTER COLUMN b SET NULL;

SHOW CREATE VTABLE filtered_readings;
```

`ALTER COLUMN ... SET` 会替换整个列引用及其条件，不能单独修改 `WHERE`。使用直接外部列路径重新绑定时，省略 `WHERE` 会清除旧条件，该路径仍须满足主键要求。上例的复合主键不能省略 `device` 和 `tenant` 的等值条件。`SET NULL` 同时清除数据源引用和过滤条件。`SHOW CREATE VTABLE` 会输出保存的 `WHERE`，便于重建表定义。

查询时会用当前外部元数据重新校验保存的条件。若过滤列被删除、字面量与新类型不兼容，或新的主键不再被条件完整覆盖，受影响的查询会报错；外部过滤执行失败也会报错，不会返回未过滤的数据。

### 虚拟普通表标签

虚拟普通表的标签与列类似，也有两种形态，二者可以混用于同一张表：

- **自有标签（owned tag）**：表自有的标签，值在创建时内联指定（`tag_name type_name = const_value`，`= NULL` 表示 NULL 值）或创建后经 `SET TAG` 写入，存储于本表。自有标签是表级常量：投影时对每行返回该常量，用于 `WHERE` 过滤时按常量语义求值。
- **标签引用（tag-ref）**：`tag_name type_name FROM [db_name.]table_name.tag_name`，引用底层真实表的某个标签，查询时实时解析为源标签的当前值；用于 `WHERE` 过滤时，谓词下推到源表的标签索引，只扫描匹配的子表。

**示例**

以智能电表场景为例，底层超级表 `meters` 的子表作为标签引用的数据源：

```sql
CREATE STABLE meters (
  ts TIMESTAMP,
  v  INT
) TAGS (
  region VARCHAR(16),
  gid    INT
);

CREATE TABLE d0
  USING meters
  TAGS ('us-east', 1);

-- 创建虚拟普通表，同时声明自有标签与标签引用
CREATE VTABLE vntb (
  ts TIMESTAMP,
  v  INT FROM db.d0.v -- 列引用
) TAGS (
  owner  VARCHAR(16) = 'alice',  -- 自有标签
  level  INT = 0,  -- 自有标签
  region VARCHAR(16) FROM db.d0.region -- 标签引用，值随 d0.region
);

SELECT
  owner,
  level
FROM vntb;  -- 自有标签，投影本表值
SELECT region
FROM vntb;  -- 标签引用，取源表 region 值
SELECT *
FROM vntb
WHERE region = 'us-east';  -- 过滤条件下推到源表标签索引
```

**使用说明**

1. `TAGS` 子句中每个标签必须带显式值：自有标签写 `= const_value`（`= NULL` 是合法的显式值），标签引用写 `FROM [db_name.]table_name.tag_name`；裸 `tag_name type_name`（既无 `=` 也无 `FROM`）会报错。
2. 标签引用的源对象必须是 TDengine 表（子表或虚拟子表）的标签列，不能是数据列；声明的类型必须与源标签类型一致；不支持引用外部数据源。
3. 标签引用与列引用遵循同一套权限规则：创建或修改标签引用时，需要对源表有 `READ` 权限。
4. 标签类型不支持 `DECIMAL`；标签数量与总长度限制与其他表一致，见 [一般限制](../11-appendix/02-limit.md#一般限制)。
5. `JSON` 类型标签只允许在建表时声明，且必须是表中唯一的标签；不能通过 `ALTER` 追加 `JSON` 标签。
6. 标签定义不支持 `PRIMARY KEY`、`ENCODE`、`COMPRESS`、`COMMENT` 等列选项。

### 虚拟表引用能力

#### 引用的含义

“引用”指虚拟表的列或标签不存储实际数据，而是在查询时动态从源表获取数据。引用是动态绑定而非快照：

- **标签引用（tag-ref）**：虚拟子表的标签值引用另一张表的标签列，查询时实时解析为源标签的当前值。如果源表标签被 `ALTER TABLE ... SET TAG` 修改，虚拟表查询结果会立即反映新值。
- **列引用（col-ref）**：虚拟表的数据列引用另一张表（含虚拟表）的数据列，查询时从源表读取对应数据。如果源表有新数据写入，虚拟表查询即可看到。

#### 引用链

- 虚拟表列支持引用已有虚拟表的列，因此可以构建多跳引用链（虚拟表 → 虚拟表 → 物理表）。
- 标签引用与列引用可以混合多跳；当前引用深度上限为 32，超过时校验或查询会返回错误码 `0x8000620C`。
- 支持同库和跨库引用场景。

#### 变更场景下的行为

| 变更操作 | 对虚拟表的影响 |
| --- | --- |
| 源表标签被修改（`ALTER TABLE ... SET TAG`） | 标签引用查询立即反映新值 |
| 源表写入新数据 | 列引用查询可见新数据 |
| 源表被删除（`DROP TABLE`） | 虚拟表查询报错（引用源不存在） |
| 源表列被删除（`ALTER TABLE ... DROP COLUMN`） | 虚拟表查询报错（引用列不存在） |
| 虚拟表自身被删除 | 引用它的其他虚拟表查询报错 |
| 源表标签列类型变更 | 不允许：有标签引用依赖时 `ALTER` 会拒绝 |

#### 限制

- 标签引用只能引用标签列，不能引用数据列；源标签与目标标签数据类型必须一致。
- 列引用只能引用数据列，不能引用标签列；源列与目标列数据类型必须一致。
- 不支持引用 TDengine 超级表、视图或有复合主键的 TDengine 表。MySQL、PostgreSQL、SQL Server 外部表支持满足 [主键过滤要求](#外部列引用条件过滤) 的复合主键。
- 引用链中不允许出现环（A→B→A），创建时会校验。
- 引用深度上限为 32 跳。

## 虚拟超级表继承

虚拟超级表可以通过 `BASE ON` 子句从一个或多个父虚拟超级表继承列和标签，用于构建层次化的虚拟表模型。例如，一个设备类型虚拟超级表可以从基础设备虚拟超级表继承公共字段，再添加自身的特有列。

### 创建继承的虚拟超级表

```sql
CREATE STABLE [IF NOT EXISTS] [db_name.]stb_name (col_name col_type [, ...])
  [TAGS (tag_name tag_type [, ...])]
  BASE ON [db_name.]parent_stb_name [, [db_name.]parent_stb_name] ...
  VIRTUAL 1
```

`BASE ON` 子句指定一个或多个父虚拟超级表。子虚拟超级表会继承每个父虚拟超级表除主时间戳列以外的列以及全部标签，子虚拟超级表自身的列和标签追加在继承列和继承标签之后。

示例：

```sql
-- 父虚拟超级表：通用设备字段
CREATE STABLE p_device (
  ts     TIMESTAMP,
  status INT
) TAGS (
  region INT
)
  VIRTUAL 1;

-- 子虚拟超级表：继承 status 和 region，增加温度列
CREATE STABLE p_temp (
  ts   TIMESTAMP,
  temp FLOAT
) TAGS (
  sensor_id INT
)
  BASE ON test_db.p_device
  VIRTUAL 1;

-- 在子虚拟超级表下创建虚拟子表
CREATE VTABLE vct_t1 (
  status FROM src.c1,
  temp FROM src.c2
)
  USING test_db.p_temp
  TAGS (100, 1);

-- 查询子虚拟超级表（叶子）
SELECT *
FROM test_db.p_temp;

-- 查询父虚拟超级表（非叶子）
SELECT COUNT(*)
FROM test_db.p_device;
```

### 修改继承关系

```sql
-- 添加父表
ALTER STABLE [db_name.]stb_name ADD BASE ON [db_name.]parent_stb_name;

-- 移除父表（该父表贡献的列和标签会被级联删除）
ALTER STABLE [db_name.]stb_name DROP BASE ON [db_name.]parent_stb_name;
```

### 非叶子虚拟超级表查询

查询非叶子虚拟超级表（即有子虚拟超级表继承的虚拟超级表）时，引擎会按其后代虚拟子表展开查询：

- `SELECT * FROM parent_vst` 返回所有后代虚拟子表的数据。
- `SELECT count(*) FROM parent_vst` 跨所有后代聚合。
- 支持多层继承（祖父→父→叶子）——查询祖父会遍历整个后代树。

### 查看继承关系

```sql
SHOW VTABLE INHERITS;
```

显示虚拟超级表之间的父子继承关系，包括数据库名、子表名、父表名。

### 约束条件

1. **仅限虚拟超级表**：`BASE ON` 要求父表和子表都是虚拟超级表（`VIRTUAL 1`）。
2. **同库限制**：父表和子表必须在同一个数据库中。
3. **列名/标签名冲突**：子表自身的列名和标签名不能与继承自任何父表的名称冲突。
4. **循环继承**：循环依赖链会被检测并拒绝。
5. **最大父表数**：一个虚拟超级表最多可继承 10 个父虚拟超级表。
6. **非叶子限制**：非叶子虚拟超级表不能直接创建虚拟子表；已有虚拟子表的虚拟超级表也不能作为 `BASE ON` 目标。
7. **Schema 变更**：有子虚拟超级表继承的父虚拟超级表不支持执行 `ADD COLUMN`、`DROP COLUMN`、`ADD TAG`、`DROP TAG`、`RENAME TAG` 和修改标签宽度等 Schema 变更。

## 查询虚拟表

虚拟表与普通表的查询语法基本一致。不同之处在于，虚拟表所呈现的数据集会根据查询中选择的列动态生成，具体规则参见下方“虚拟表数据生成规则”。

**引用数据列时，虚拟表的时间精度不得低于源表的时间精度。** 虚拟普通表和虚拟子表按各源表的时间戳对齐数据，因此即使只引用整数等非时间列，也要检查对应源表的时间精度。如果只引用某个源表的标签，该源表不受此限制。多级引用逐级检查。对于外部表，检查所用时间列的映射精度。

例如，微秒虚拟表可以同时引用毫秒和微秒源表。毫秒时间戳会补零到微秒后再对齐。毫秒虚拟表不能引用微秒源表的数据列，否则不同的源时间戳可能合并到同一毫秒。创建虚拟表、修改数据源引用或使用已有虚拟表查询和建流时，发现此类引用会报错。请更换为符合要求的数据源，或在精度足够的数据库中重新创建虚拟表。

### 虚拟表数据生成规则

1. 虚拟表以时间戳为基准，对多个原始表的数据进行对齐。
2. 如果多个原始表在相同时间戳下有数据，则这些列的值组合成同一行；否则，对于缺失的列，填充 `NULL`。
3. 虚拟表的时间戳的值是查询中包含的所有列所在的原始表的时间戳的并集，因此当不同查询选择列不同时可能出现结果集行数不一样的情况。
4. 你可以从多个表中选择任意列进行组合，未选择的列不会出现在虚拟表中。

**示例**

假设有表 t1、t2、t3 结构和数据如下：

<table>
    <tr>
        <th colspan="2" align="center">t1</th>
        <th rowspan="7" align="center"></th>
        <th colspan="2" align="center">t2</th>
        <th rowspan="7" align="center"></th>
        <th colspan="3" align="center">t3</th>
    </tr>
    <tr>
        <td align="center">ts</td>
        <td align="center">value</td>
        <td align="center">ts</td>
        <td align="center">value</td>
        <td align="center">ts</td>
        <td align="center">value1</td>
        <td align="center">value2</td>
    </tr>
    <tr>
        <td align="center">0:00:01</td>
        <td align="center">1</td>
        <td align="center"></td>
        <td align="center"></td>
        <td align="center"></td>
        <td align="center"></td>
    </tr>
    <tr>
        <td align="center"></td>
        <td align="center"></td>
        <td align="center">0:00:02</td>
        <td align="center">20</td>
        <td align="center"></td>
        <td align="center"></td>
        <td align="center"></td>
    </tr>
    <tr>
        <td align="center"></td>
        <td align="center"></td>
        <td align="center"></td>
        <td align="center"></td>
        <td align="center">0:00:03</td>
        <td align="center">300</td>
        <td align="center">3000</td>
    </tr>
    <tr>
        <td align="center">0:00:04</td>
        <td align="center">4</td>
        <td align="center">0:00:04</td>
        <td align="center">40</td>
        <td align="center"></td>
        <td align="center"></td>
        <td align="center"></td>
    </tr>
    <tr>
        <td align="center"></td>
        <td align="center"></td>
        <td align="center">0:00:05</td>
        <td align="center">50</td>
        <td align="center">0:00:05</td>
        <td align="center">500</td>
        <td align="center">5000</td>
    </tr>
</table>

并且有虚拟普通表 v1，创建方式如下：

```sql
CREATE VTABLE v1 (
  ts TIMESTAMP,
  c1 INT FROM t1.value,
  c2 INT FROM t2.value,
  c3 INT FROM t3.value1,
  c4 INT FROM t3.value2
);
```

那么根据虚拟表对于多表数据的整合规则，执行如下查询时：

```sql
SELECT *
FROM v1;
```

结果如下：

<table>
    <tr>
        <th colspan="5" align="center">v1</th>
    </tr>
    <tr>
        <td align="center">ts</td>
        <td align="center">c1</td>
        <td align="center">c2</td>
        <td align="center">c3</td>
        <td align="center">c4</td>
    </tr>
    <tr>
        <td align="center">0:00:01</td>
        <td align="center">1</td>
        <td align="center"></td>
        <td align="center"></td>
        <td align="center"></td>
    </tr>
    <tr>
        <td align="center">0:00:02</td>
        <td align="center"></td>
        <td align="center">20</td>
        <td align="center"></td>
        <td align="center"></td>
    </tr>
    <tr>
        <td align="center">0:00:03</td>
        <td align="center"></td>
        <td align="center"></td>
        <td align="center">300</td>
        <td align="center">3000</td>
    </tr>
    <tr>
        <td align="center">0:00:04</td>
        <td align="center">4</td>
        <td align="center">40</td>
        <td align="center"></td>
        <td align="center"></td>
    </tr>
    <tr>
        <td align="center">0:00:05</td>
        <td align="center"></td>
        <td align="center">50</td>
        <td align="center">500</td>
        <td align="center">5000</td>
    </tr>
</table>

如果没有选择全部列，只是选择了部分列，查询结果只会包含所选列对应原始表的时间戳。例如执行如下查询：

```sql
SELECT
  c1,
  c2
FROM v1;
```

得到的结果如下图所示：

<table>
    <tr>
        <th colspan="5" align="center">v1</th>
    </tr>
    <tr>
        <td align="center">ts</td>
        <td align="center">c1</td>
        <td align="center">c2</td>
    </tr>
    <tr>
        <td align="center">0:00:01</td>
        <td align="center">1</td>
        <td align="center"></td>
    </tr>
    <tr>
        <td align="center">0:00:02</td>
        <td align="center"></td>
        <td align="center">20</td>
    </tr>
    <tr>
        <td align="center">0:00:04</td>
        <td align="center">4</td>
        <td align="center">40</td>
    </tr>
    <tr>
        <td align="center">0:00:05</td>
        <td align="center"></td>
        <td align="center">50</td>
    </tr>
</table>

因为 `c1`、`c2` 列对应的原始表 `t1`、`t2` 中没有 `0:00:03` 这个时间戳，所以最后的结果也不会包含这个时间戳。

## 修改虚拟普通表

```sql
ALTER VTABLE [db_name.]vtb_name alter_table_clause

alter_table_clause: {
  ADD COLUMN vtb_col_name vtb_column_type [FROM column_reference]
  | DROP COLUMN vtb_col_name
  | ALTER COLUMN vtb_col_name SET {column_reference | NULL}
  | MODIFY COLUMN col_name column_type
  | RENAME COLUMN old_col_name new_col_name
  | ADD TAG tag_name tag_type [FROM [db_name.]table_name.tag_name]
  | SET TAG tag_name = {new_tag_value | [db_name.]table_name.tag_name}
  | DROP TAG tag_name
  | RENAME TAG old_tag_name new_tag_name
  | ADD REFERENCE reference_alias AS external_table_path TIMESTAMP time_column
  | MODIFY REFERENCE reference_alias AS external_table_path TIMESTAMP time_column
  | REMOVE REFERENCE reference_alias
}
```

### 使用说明

对虚拟普通表可以进行如下修改操作：

1. `ADD COLUMN`：添加列。
2. `DROP COLUMN`：删除列。
3. `MODIFY COLUMN`：修改列定义。如果数据列是可变长类型，可以使用此指令修改宽度，只能改大，不能改小。如果虚拟表该列已指定数据源，修改列宽会因为修改后的列宽与数据源列宽不匹配而报错，可以先将数据源置为空后再修改列宽。
4. `RENAME COLUMN`：修改列名称。
5. `ALTER COLUMN ... SET`：修改列的数据源。`SET NULL` 表示将虚拟表某列的数据源置为空。
6. `ADD TAG`：添加标签。不带 `FROM` 时添加自有标签（初值为 `NULL`）；带 `FROM` 时添加标签引用。
7. `SET TAG`：修改标签。设置为字面量（含 `NULL`）时，如果该标签原本是标签引用，则引用被清除并转为自有标签；设置为 `[db_name.]table_name.tag_name` 时，将自有标签转为标签引用，或将已有标签引用重指向其他源标签。源标签不存在、类型不一致或目标是数据列时报错。
8. `DROP TAG`：删除标签，自有标签与标签引用均可删除。
9. `RENAME TAG`：修改标签名称，自有标签与标签引用均可改名。仅改变标签的显示名称：自有标签的值保持不变，标签引用仍指向原源标签。新名称不能与该表已有的列名或标签名重复。自 3.4.3.0 版本开始支持。

### 增加列

```sql
ALTER VTABLE vtb_name ADD COLUMN vtb_col_name vtb_col_type [FROM column_reference]
```

### 删除列

```sql
ALTER VTABLE vtb_name DROP COLUMN vtb_col_name
```

### 修改列宽

```sql
ALTER VTABLE vtb_name MODIFY COLUMN vtb_col_name data_type(length);
```

### 修改列名

```sql
ALTER VTABLE vtb_name RENAME COLUMN old_col_name new_col_name
```

### 修改列的数据源

```sql
ALTER VTABLE vtb_name ALTER COLUMN vtb_col_name SET {column_reference | NULL}
```

### 增加标签

```sql
-- 添加自有标签（初值为 NULL）
ALTER VTABLE vtb_name ADD TAG tag_name tag_type;

-- 添加标签引用
ALTER VTABLE vtb_name ADD TAG tag_name tag_type FROM [db_name.]table_name.tag_name;
```

### 修改标签

```sql
-- 设置自有标签的值；对标签引用则清除引用并转为自有标签
ALTER VTABLE vtb_name SET TAG tag_name = new_tag_value;

-- 将自有标签转为标签引用，或将标签引用重指向其他源标签
ALTER VTABLE vtb_name SET TAG tag_name = [db_name.]table_name.tag_name;
```

`SET TAG` 的互转语义与虚拟子表一致，详见下方“修改虚拟子表”章节。

### 删除标签

```sql
ALTER VTABLE vtb_name DROP TAG tag_name;
```

### 修改标签名

```sql
ALTER VTABLE vtb_name RENAME TAG old_tag_name new_tag_name;
```

## 修改虚拟子表

```sql
ALTER VTABLE [db_name.]vtb_name alter_table_clause

alter_table_clause: {
  ALTER COLUMN vtb_col_name SET {column_reference | NULL}
  | ADD COLUMN owned_col_name type_name FROM column_reference
  | ADD TAG owned_tag_name type_name
  | SET TAG tag_name = {new_tag_value | [db_name.]table_name.tag_name}
  | DROP COLUMN owned_col_name
  | DROP TAG owned_tag_name
  | ADD REFERENCE reference_alias AS external_table_path TIMESTAMP time_column
  | MODIFY REFERENCE reference_alias AS external_table_path TIMESTAMP time_column
  | REMOVE REFERENCE reference_alias
}
```

**使用说明**

1. 对虚拟子表上来自虚拟超级表的列和标签（级联成员）的修改，需要通过虚拟超级表进行。
2. 对虚拟子表的**自有列**和**自有标签**，可以直接在本表上执行 `ADD COLUMN`、`ALTER COLUMN ... SET`、`ADD TAG`、`SET TAG`、`DROP COLUMN`、`DROP TAG`。
3. `DROP COLUMN` / `DROP TAG` 仅对自有成员合法；对级联成员执行会报错，需改用 `ALTER STABLE`（会级联影响该虚拟超级表下的全部虚拟子表）。
4. 删除自有成员后名字立即释放，可被列或标签任意一侧复用；删除自有标签时若其携带标签引用，引用关系同步清除。
5. `MODIFY COLUMN`、`RENAME COLUMN`、`RENAME TAG` 对虚拟子表不支持；自有成员的列宽和名称不可修改，只能删除后重新创建。

### 修改虚拟子表标签值

```sql
ALTER VTABLE tb_name SET TAG tag_name1 = new_tag_value1, tag_name2 = new_tag_value2 ...;
```

`SET TAG` 既可以把标签改成静态字面量值，也可以把标签改成标签引用。对**自有标签**同样适用：设为字面量时若原为引用则清除引用关系；设为标签引用时值随源表动态变化。

#### 把标签设置为字面量

```sql
ALTER VTABLE v0 SET TAG local_tag = 'local0_updated';
```

将标签设置为字面量值时，如果该标签原本是标签引用，则其引用关系会被清除，之后该标签变为一个静态值，不再随源表变化。

#### 把标签设置为标签引用（设置或重设引用）

```sql
-- 同库引用：引用同库中 src0 表的 city 标签
ALTER VTABLE v0 SET TAG ref_city = src0.city;

-- 跨库引用：使用 db_name.table.tag 三段式
ALTER VTABLE v0 SET TAG ref_city = db1.src1.city;
```

将标签设置为标签引用后，查询时会实时解析为被引用标签的当前值。该操作既可以为一个原本是字面量的标签新增引用，也可以把一个已有的标签引用重新指向另一个源标签。约束与 `CREATE VTABLE` 时的标签引用一致：

- 被引用对象必须是标签列（普通子表或虚拟子表的标签），不能是数据列。
- 源标签与目标标签的数据类型必须一致。
- 不允许形成引用环（例如把 `v_a` 的标签指向最终又引用回 `v_a` 的虚拟表），创建或修改时会校验并报错。
- 引用链总深度不能超过 32 跳，超过会返回错误码 `0x8000620C`。

#### 多跳引用链下的重设行为

当虚拟子表的标签是多跳引用链的一环时（例如 `v2_0.l2_ref_city -> v0.ref_city -> src0.city`），可以在任意一层用 `SET TAG` 调整引用，变更会按照动态绑定的规则在查询时向上传导：

- 重设链路中间层的引用（如 `ALTER VTABLE v0 SET TAG ref_city=src1.city`），上层引用它的虚拟表查询结果会随之改变。
- 重设最上层的引用（如 `ALTER VTABLE v2_0 SET TAG l2_ref_city=db.v1.ref_city`），可以让其指向另一条引用链，甚至直接指向物理表标签从而“压平”引用链。
- 把链路中间层的标签设置为字面量，会清除该层的引用，从而切断上层对原始物理源的传导，上层将解析为该字面量值。

> **说明**：通过虚拟超级表批量修改标签的形式 `ALTER VTABLE USING stb_name SET TAG ... WHERE ...` 只接受字面量值，不支持把标签设置为标签引用。如需设置或重设标签引用，请使用上面针对单个虚拟子表的 `ALTER VTABLE vtb_name SET TAG ...` 语法。

### 修改列的数据源

```sql
ALTER VTABLE vtb_name ALTER COLUMN vtb_col_name SET {column_reference | NULL}
```

`ALTER COLUMN ... SET` 替换列的数据源绑定，对级联列和自有列都适用。对自有列，`SET column_reference` 完成（重新）绑定，`SET NULL` 解除绑定并保留该列及其类型；解除后可以再次绑定，状态与创建时省略 `FROM` 的裸声明相同。级联列执行 `SET NULL` 只清空本表的数据源，虚拟超级表的 schema 不变。

```sql
-- 将自有列 ext_ev 改绑到另一张事件表
ALTER VTABLE v_d1 ALTER COLUMN ext_ev SET db.ev_log_2.event;

-- 解除绑定：列保留，但不再提供数据
ALTER VTABLE v_d1 ALTER COLUMN ext_ev SET NULL;

-- 重新绑定
ALTER VTABLE v_d1 ALTER COLUMN ext_ev SET db.ev_log.event;
```

### 增加自有列

```sql
ALTER VTABLE vtb_name ADD COLUMN owned_col_name type_name FROM column_reference
```

为虚拟子表追加自有列。`ADD COLUMN` 追加时必须携带 `FROM` 数据源引用，不带引用会报错；如需未绑定的自有列，可以在创建虚拟子表时使用裸声明，或追加后执行 `SET NULL`。引用目标必须是数据列，类型必须与声明一致，校验规则与创建时一致。

```sql
ALTER VTABLE v_d1 ADD COLUMN ext_v2 INT FROM p20.val;
```

### 增加自有标签

```sql
ALTER VTABLE vtb_name ADD TAG owned_tag_name type_name
```

为虚拟子表追加自有标签，初值为 `NULL`；字面量值或标签引用通过 `SET TAG` 设置（见上方“修改虚拟子表标签值”）。

```sql
ALTER VTABLE v_d1 ADD TAG dept VARCHAR(16);

ALTER VTABLE v_d1 SET TAG dept = 'rd';
```

### 删除自有列或自有标签

```sql
ALTER VTABLE vtb_name DROP COLUMN owned_col_name;

ALTER VTABLE vtb_name DROP TAG owned_tag_name;
```

仅能删除自有成员。若要删除来自虚拟超级表的级联列或标签，使用 `ALTER STABLE stb_name DROP COLUMN/DROP TAG`（会级联影响全部虚拟子表，不影响其他自有成员）。

## 删除虚拟表

可以在一条 SQL 语句中删除一个或多个虚拟表（虚拟普通表或虚拟子表），各表可以分属不同的数据库。

```sql
DROP VTABLE [IF EXISTS] [db_name.]vtb_name [, [IF EXISTS] [db_name.]vtb_name] ...;
```

**说明**

- 批量删除时，语句会先对列表中的所有表完成校验（表是否存在、是否为虚拟表、是否为虚拟超级表），任一表校验失败则整条语句失败，不会删除任何表。
- `IF EXISTS` 只保护其标注的单个表。例如 `DROP VTABLE IF EXISTS vtb1, vtb2` 中，`vtb1` 不存在会被跳过，`vtb2` 不存在仍会报错。
- 列表中出现重复表名时，第一次出现正常删除，其后出现会因表不存在而报错（与 `DROP TABLE` 的行为一致）。
- 虚拟超级表不能通过 `DROP VTABLE` 删除，请使用 `DROP STABLE`。

## 查看虚拟表的信息

### 显示某个数据库下所有虚拟表

如下 SQL 语句可以列出当前数据库中的所有虚拟表名。

```sql
SHOW [NORMAL | CHILD] [db_name.]VTABLES [LIKE 'pattern'];
```

**使用说明**

1. 如果没有指定 `db_name`，显示当前数据库下的所有虚拟普通表和虚拟子表的信息。若没有使用数据库并且没有指定 `db_name`，则会报错 `database not specified`。可以使用 `LIKE` 对表名进行模糊匹配。`NORMAL` 指定只显示虚拟普通表信息，`CHILD` 指定只显示虚拟子表信息。
2. `SHOW TABLES` 不会返回这里展示的虚拟普通表和虚拟子表，请使用 `SHOW VTABLES` 查看。

### 显示虚拟表创建语句

```sql
SHOW CREATE VTABLE [db_name.]vtable_name;
```

显示 `vtable_name` 指定的虚拟表的创建语句。支持虚拟普通表和虚拟子表。常用于数据库迁移。对一个已经存在的虚拟表，返回其创建语句；在另一个集群中执行该语句，就能得到一个结构完全相同的虚拟表。
对于使用标签引用创建的虚拟子表，返回结果会保留对应的标签引用定义。
对于包含自有成员的虚拟子表，返回结果同样包含自有列（含其数据源引用）与自有标签（含其值或引用）的完整定义，`DECIMAL` 列输出精度标度 `DECIMAL(p,s)`；数据源已置空的自有列输出为不带 `FROM` 的 `name TYPE`，重放后保持未绑定状态；数据源为空的级联列由虚拟超级表提供 schema，不会出现在输出中。输出为单条完整可回放的 DDL。
对于带标签的虚拟普通表，返回结果包含 `TAGS(...)` 子句：自有标签内联输出 `= value`（`NULL` 值输出 `= NULL`），标签引用输出 `FROM db_name.table_name.tag_name`，单条语句即可完整重建该虚拟表。

`SHOW CREATE VTABLE` 保留 `REFERENCE` 别名绑定、列级过滤条件、完整源对象路径与所选时间列，并按原顺序输出混合的 `REFERENCE` 和 `SERIES` 声明，包含零依赖声明。

### 获取虚拟表结构信息

```sql
DESCRIBE [db_name.]vtb_name;
```

`DESCRIBE` 会展示虚拟表的列与标签结构；对于标签引用和列引用，结果中会包含对应的引用来源信息。标签行带 `TAG` 标记（虚拟普通表的自有标签、虚拟子表的自有标签均是）；对于包含自有成员的虚拟子表，自有列显示为普通数据列，排在虚拟超级表列之后。

对于 `REFERENCE` 绑定，`DESCRIBE` 和 `information_schema.ins_columns.col_source` 展示完整值列路径、`(TIMESTAMP time_column)` 及保存的 `WHERE` 条件。展示长度不足时保留有效字符边界，并追加 `... [truncated]`。`information_schema.ins_virtual_child_columns` 的来源字段继续使用纯列路径。

### 查看虚拟子表当前标签值

```sql
SHOW TAGS FROM child_table_name [FROM db_name];
SHOW TAGS FROM [db_name.]child_table_name;
```

对于使用标签引用的虚拟子表，`SHOW TAGS` 返回的是当前解析后的标签值。`SHOW TAGS` 同样支持虚拟普通表：自有标签返回本表的值，标签引用返回解析后的源表值。

### 校验虚拟表引用关系

```sql
SHOW VTABLE VALIDATE FOR [db_name.]vtb_name [LIKE 'pattern'];
```

`SHOW VTABLE VALIDATE` 用于检查虚拟普通表、虚拟子表或虚拟超级表的列和标签引用关系，并返回与 `information_schema.ins_virtual_tables_referencing` 一致的校验结果（包括 `err_code`、`err_msg`）。可选 `LIKE 'pattern'` 仅对虚拟表列名 `virtual_col_name` 做模糊匹配，支持 `%` 和 `_` 通配符；省略时返回该虚拟表的全部引用关系。

例如，仅校验列名中包含 `voltage` 的引用：

```sql
SHOW VTABLE VALIDATE FOR db.vtb LIKE '%voltage%';
```

该语句等价于查询系统表 [`INS_VIRTUAL_TABLES_REFERENCING`](../09-system-info/01-meta.md#ins_virtual_tables_referencing)：

```sql
SELECT * FROM information_schema.ins_virtual_tables_referencing
WHERE virtual_db_name = 'db' AND virtual_table_name = 'vtb' AND virtual_col_name LIKE '%voltage%';
```

因此也可以不用 `SHOW` 语句，直接查询该系统表完成同样的过滤，且过滤条件可以自由组合（如只看校验失败的行 `err_code <> 0`，或一次查询多张虚拟表）；虚拟普通表和虚拟子表按 `virtual_table_name` 过滤，虚拟超级表按 `virtual_stable_name` 过滤。

`REFERENCE` 校验结果另含 `reference_alias`、`reference_object` 和 `reference_time_column`。零依赖声明以 `type = 2` 返回，`virtual_col_name` 和 `src_column_name` 为 `NULL`。校验检查当前外部对象、时间列、类型、精度和权限，时间值的有效性在实际查询读取时检查。

### 查看虚拟普通表和虚拟子表信息

```sql
SELECT ... FROM information_schema.ins_tables WHERE type = 'VIRTUAL_NORMAL_TABLE' OR type = 'VIRTUAL_CHILD_TABLE';
```

```sql
SELECT ... FROM information_schema.ins_virtual_tables_referencing;
```

其中 `ins_virtual_tables_referencing` 可用于批量查询虚拟表列和标签的源库、源表、源列以及校验状态。

## 写入虚拟表

不支持向虚拟表中写入数据，以及不支持删除虚拟表中的数据。虚拟表只是对原始表进行运算后的计算结果，是一张逻辑表，因此只能对其进行查询，不可以写入或删除数据。

## 虚拟表与视图

虚拟表与视图看起来相似，但是有很多不同点：

| 属性 | 虚拟表（Virtual Table） | 视图（View） |
| --- | --- | --- |
| 定义 | 根据多表的列和时间戳组合规则生成逻辑表。 | 基于 SQL 查询保存查询逻辑定义。 |
| 数据来源 | 来自多个原始表，可以动态选择列，并通过时间戳对齐数据。 | 来自单个或多个表的查询结果。 |
| 数据存储 | 不实际存储数据，所有数据在查询时动态生成。 | 不实际存储数据，仅保存 SQL 查询逻辑。 |
| 时间戳处理 | 通过时间戳对齐将不同表的列整合到统一的时间轴上。 | 不提供虚拟表的时间戳对齐规则，数据由查询逻辑决定。 |
| 更新机制 | 原始表数据变更时，虚拟表查询结果动态反映变化。 | 依赖视图定义的查询逻辑，不涉及虚拟表的对齐或数据整合。 |
| 特殊功能 | 支持 `NULL` 填充和插值（`prev` / `next` / `linear`）。 | 不提供内置插值能力。 |
| 应用场景 | 时间序列对齐、跨表数据整合、多源数据对比分析等场景。 | 简化复杂查询逻辑、限制用户访问、封装业务逻辑等场景。 |
| 性能 | 复杂度可能更高。 | 与底层查询复杂度接近。 |

不支持虚拟表和视图之间的相互转化，如根据虚拟表建立视图或者根据视图建立虚拟表。

## 虚拟表的权限

### 权限说明

虚拟表的权限分为 `READ`、`WRITE` 两种，查询操作需要具备 `READ` 权限，对虚拟表本身的删除和修改操作需要具备 `WRITE` 权限。

### 语法

#### 授权

```sql
GRANT privileges ON [db_name.]vtable_name TO user_name
privileges: {
    ALL,
  | priv_type [, priv_type] ...
}
priv_type: {
    READ
  | WRITE
}
```

#### 回收权限

```sql
REVOKE privileges ON [db_name.]vtable_name FROM user_name
privileges: {
    ALL,
  | priv_type [, priv_type] ...
}
priv_type: {
    READ
  | WRITE
}
```

### 权限规则

1. 虚拟表的创建者和 `root` 用户默认具备所有权限。
2. 用户可以通过 `db_name.vtb_name` 来为指定的虚拟表（包括虚拟超级表和虚拟普通表）授予或回收其读写权限，不支持直接对虚拟子表授予或回收权限。
3. 虚拟子表和虚拟超级表不支持基于标签的授权（表级授权），虚拟子表继承虚拟超级表的权限。
4. 对其他用户进行授权与回收权限可以通过 `GRANT` 和 `REVOKE` 语句进行，该操作只能由 `root` 用户进行。
5. 具体相关权限控制细则总结如下：

| 序号 | 操作 | 权限要求 |
| --- | --- | --- |
| 1 | `CREATE VTABLE` | 用户对虚拟表所属数据库有 `WRITE` 权限，且用户对虚拟表数据源对应的源表或源虚拟表有 `READ` 权限。 |
| 2 | `DROP VTABLE` / `ALTER VTABLE` | 用户对虚拟表有 `WRITE` 权限；若在操作中指定列引用或标签引用的数据源，需要同时对对应的源表或源虚拟表有 `READ` 权限。 |
| 3 | `SHOW VTABLES` | 无 |
| 4 | `SHOW CREATE VTABLE` | 无 |
| 5 | `DESCRIBE VTABLE` | 无 |
| 6 | 系统表查询 | 无 |
| 7 | `SELECT FROM VTABLE` | 操作用户对虚拟表有 `READ` 权限。 |
| 8 | `GRANT` / `REVOKE` | 只有 `root` 用户有权限。 |

## 使用场景

| SQL 查询 | SQL 写入 | STMT 查询 | STMT 写入 |
| --- | --- | --- | --- |
| 支持 | 不支持 | 不支持 | 不支持 |
