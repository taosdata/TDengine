---
title: "虚拟表与时间对齐"
sidebar_position: 3
toc_max_heading_level: 4
---

电压表在第 0 秒上报 220 V，电流表在第 1 秒上报 2 A。两条读数的采样时间不同。若电压在两次上报之间保持不变，`TIME_ALIGN` 可以用最近一次电压配上当前电流，得到 440 W。若业务不允许沿用过早的电压值，应给前值设置有效期。

普通虚拟表、虚拟子表和虚拟超级表均可作为对齐触发源。

```sql
FROM TABLE(TIME_ALIGN(TABLE [db_name.]virtual_table [, output_raw] [, 'column_list']))
```

以 `'voltage:PREV(2s):_p;current_a:PREV:_p'` 为例。分号分隔各列的规则，每条规则依次写列名、填充方式、输出列后缀。

| 写法 | 对结果的影响 |
| --- | --- |
| `voltage:PREV(2s):_p` | 生成 `voltage_p`。沿用最近一次非 `NULL` 的电压，恰好 2 秒仍有效，超过 2 秒则为 `NULL`。 |
| `current_a:PREV:_p` | 生成 `current_a_p`。沿用最近一次非 `NULL` 的电流，不限制前值的年龄。 |
| `output_raw` | 默认 `FALSE`，参与对齐的列决定有哪些时间戳。`TRUE` 时保留原始列，所有原始数据列都贡献时间戳，可以用 `current_a IS NOT NULL` 识别本次确实有电流上报的行。 |

对齐按虚拟子表独立进行。先合并时间戳、填充前值，再判断 `PRE_FILTER` 和窗口。因此，只有电压的行即使未通过过滤，也能为下一条电流读数提供前值。

**计算查询需要单独指定对齐规则。** 按 `tbname` 分组后，`%%tbname` 指向实际表。若报表也需要对齐和过滤，在 `AS SELECT` 中再写一次 `TIME_ALIGN` 和对应的 `WHERE` 条件。

- 流的触发源和计算查询都只支持 `PREV` 和 `PREV(duration)`。在[普通 TIME_ALIGN 查询](../../05-tdengine-sql/04-data-query/03-function.md#time_align)中还可用 `NEXT`、`LINEAR` 和 `LINEAR(duration)`。
- 对齐触发源不支持 `%%trows`，也不支持同时使用 `PERIOD` 和 `PRE_FILTER`。单用 `PERIOD` 时，选中的来源决定是否有输入。
- 对齐、贡献时间戳、分组或过滤所需的列必须引用本地来源。未使用的虚拟列所引用的表或数据库已删除时，仍可重建流。

## 用异步电压和电流计算平均功率

准备好运行中的流节点。示例使用毫秒精度，时间戳从 UTC 2026-01-01 00:00:00 开始，数据库保留期覆盖示例数据。

```sql
CREATE DATABASE manual_align_power PRECISION 'ms' KEEP 3650;
USE manual_align_power;
CREATE TABLE volts (ts TIMESTAMP, value DOUBLE);
CREATE TABLE amps (ts TIMESTAMP, value DOUBLE);
CREATE VTABLE meter (ts TIMESTAMP, voltage DOUBLE FROM volts.value,
                     current_a DOUBLE FROM amps.value);

CREATE STREAM power_10s INTERVAL(10s)
FROM TABLE(TIME_ALIGN(TABLE meter, TRUE, 'voltage:PREV:_p;current_a:PREV:_p'))
PARTITION BY tbname INTO power_10s_out AS
SELECT _twstart AS ws, COUNT(voltage_p * current_a_p) AS samples,
       AVG(voltage_p * current_a_p) AS power_avg
FROM TABLE(TIME_ALIGN(TABLE %%tbname, TRUE, 'voltage:PREV:_p;current_a:PREV:_p'))
WHERE ts >= _twstart AND ts < _twend;

SELECT status FROM information_schema.ins_stream_tasks
WHERE stream_name = 'power_10s' AND type = 'Trigger';
```

触发任务显示 `Running` 后写入读数，等第一个窗口关闭后查询结果。

```sql
INSERT INTO volts VALUES (1767225600000, 220);
INSERT INTO amps VALUES (1767225601000, 2) (1767225602000, 3);
INSERT INTO amps VALUES (1767225611000, 4);
SELECT CAST(ws AS BIGINT) AS start_ms, samples, power_avg
FROM power_10s_out WHERE ws = 1767225600000;
```

第 11 秒的读数使首个十秒窗口关闭。第 0 秒只有电压，乘积为 NULL。随后两次采样得到 220 × 2 和 220 × 3，结果为 `1767225600000 | 2 | 550`。

### 限制电压前值的有效时间

继续使用同一个数据库。现在只统计新上报的电流，且只取对齐后电压为 220 V 的样本。`PRE_FILTER` 决定哪些行能推动窗口。查询也要用 `voltage_p = 220 AND current_a IS NOT NULL`，否则其他电压下的读数或只有电压更新的行也可能进入均值。

```sql
DROP STREAM power_10s;
CREATE STREAM bounded_power INTERVAL(10s)
FROM TABLE(TIME_ALIGN(TABLE meter, TRUE, 'voltage:PREV(2s):_p;current_a:PREV:_p'))
PARTITION BY tbname
STREAM_OPTIONS(PRE_FILTER(voltage_p = 220 AND current_a IS NOT NULL))
INTO bounded_power_out AS
SELECT _twstart AS ws, COUNT(voltage_p * current_a_p) AS samples,
       AVG(voltage_p * current_a_p) AS power_avg
FROM TABLE(TIME_ALIGN(TABLE %%tbname, TRUE, 'voltage:PREV(2s):_p;current_a:PREV:_p'))
WHERE ts >= _twstart AND ts < _twend
  AND voltage_p = 220 AND current_a IS NOT NULL;
SELECT status FROM information_schema.ins_stream_tasks
WHERE stream_name = 'bounded_power' AND type = 'Trigger';
```

触发任务显示 `Running` 后写入电压。在恰好两秒和两秒零一毫秒时分别写入电流。

```sql
INSERT INTO volts VALUES (1767225660000, 220);
INSERT INTO amps VALUES (1767225662000, 2) (1767225662001, 3);
INSERT INTO volts VALUES (1767225671000, 220);
INSERT INTO amps VALUES (1767225672000, 4);
SELECT CAST(ws AS BIGINT) AS start_ms, samples, power_avg
FROM bounded_power_out WHERE ws = 1767225660000;
```

只有电压的行被触发过滤排除，但它仍为下一条电流读数提供前值。恰好两秒时电压仍然有效，两秒零一毫秒时已经过期。查询结果为 `1767225660000 | 1 | 440`。

![第 0 秒上报的 220 V 能用于第 2 秒的 2 A，得到 440 W。第 2.001 秒上报 3 A 时，电压前值已经过期。](../../assets/stream-align-expiry.svg)

在这个例子里，`PREV(2s)` 限制的是电压读数的有效期，`INTERVAL(10s)` 决定按多长时间汇总一次。两次电流采样只差 1 毫秒，也在同一个时间窗口内，却只有第一次能配到电压。

### 切换电压来源

替代源表预先写入一条 100 伏的读数。下面的流选择对齐后电压为 100 的电流读数。

```sql
DROP STREAM bounded_power;
CREATE TABLE replacement (ts TIMESTAMP, value DOUBLE);
INSERT INTO replacement VALUES (1767225700000, 100);
CREATE STREAM rebound_power INTERVAL(10s)
FROM TABLE(TIME_ALIGN(TABLE meter, TRUE, 'voltage:PREV:_p;current_a:PREV:_p'))
PARTITION BY tbname
STREAM_OPTIONS(PRE_FILTER(voltage_p = 100 AND current_a IS NOT NULL))
INTO rebound_power_out AS
SELECT _twstart AS ws, COUNT(voltage_p * current_a_p) AS samples,
       AVG(voltage_p * current_a_p) AS power_avg
FROM TABLE(TIME_ALIGN(TABLE %%tbname, TRUE, 'voltage:PREV:_p;current_a:PREV:_p'))
WHERE ts >= _twstart AND ts < _twend AND voltage_p = 100 AND current_a IS NOT NULL;
SELECT status FROM information_schema.ins_stream_tasks
WHERE stream_name = 'rebound_power' AND type = 'Trigger';
```

触发任务显示 `Running` 后，先写入原来的源表，再切换电压引用，并写入两条电流读数。

```sql
INSERT INTO volts VALUES (1767225701000, 220);
INSERT INTO amps VALUES (1767225702000, 2);
ALTER VTABLE meter ALTER COLUMN voltage SET replacement.value;
INSERT INTO amps VALUES (1767225721000, 3);
INSERT INTO replacement VALUES (1767225722000, 100);
INSERT INTO amps VALUES (1767225731000, 4);
SELECT CAST(ws AS BIGINT) AS start_ms, samples, power_avg
FROM rebound_power_out WHERE ws = 1767225720000;
```

第 121 秒的电流使用替代源表的电压。第 122 秒只有电压更新，计算查询会排除该行。第 131 秒的电流使窗口关闭。查询结果为 `1767225720000 | 1 | 300`。

## TIME_ALIGN 的初始化与重算

即使未启用 `FILL_HISTORY`，第一条触发行也可以使用更早的非 NULL 值。补读前值本身不产生窗口。启用历史计算时，起始时间限定可参与触发的首行，更早的读数仍可提供前值。流在扫描开始前查找最近的有效前值，然后随输入行更新前值，并在窗口之间沿用。前值和扫描范围内的数据都遵循普通流的读取规则。计算查询使用自己的快照。

`DELETE_RECALC`、`IGNORE_DISORDER`、`EXPIRED_TIME` 和窗口类型共同决定哪些变更可以触发重算。关闭删除重算时，普通删除保留未闭合窗口已消费的计数。变更符合重算条件时，一条读数可能影响后续多个心跳和窗口。重算可覆盖相同输出键的结果；旧窗口没有产生替代行时，已写入的行可能保留。

新发起的历史扫描或重算读取当时可见的源数据。源记录被覆盖、删除或过期后，重新扫描得到的前值可能变化。`DELETE_RECALC` 决定删除操作是否触发重算。

已受理的更正如果还要等后续输入才能关闭嵌套窗口，流会保存该分组的补算进度。重启后，后续输入仍能完成这次补算。重启前已因超期而忽略的更正仍然忽略。

当迟到的写入与尚未关闭的嵌套窗口已消费的输入重叠时，检查点可以保存该窗口的起点、行数和所属父窗口。只要来源绑定相同，即使源表中的值已被替换，窗口也能在重启后接着计算。旧版本写出的检查点只能恢复当时已保存的窗口信息。

改绑后新发起的计算使用新引用，已经开始的计算沿用原快照。恢复时从当前可见的历史重建前值，历史更正和数据过期都可能改变恢复后的第一个值。稀疏来源可能需要向前扫描较长时间；每个活动虚拟子表都需要为相应源列保存候选值。参与节点应使用支持对齐触发源的版本。

### 改绑和滚动升级前的检查

虚拟表改绑后，触发源的所有可见引用仍须指向本地数据，包括触发表达式未使用的列。滚动升级期间，对齐 `PERIOD` 触发器所用的读取节点须支持本地引用校验。将列改绑到更宽的来源时，相关读取节点也须支持新列宽。

创建对齐流前，请升级所有可能当选主节点的管理节点。部署前请升级所有参与读取的节点和可能运行触发器的节点，包括独立的触发节点。对于非 `PERIOD` 对齐流，还须升级部署、迁移或故障切换后可能运行顶层计算任务的所有节点。非 `PERIOD` 对齐流绑定来源时，要求读取节点支持在来源与虚拟表精度不同时保留 WAL 行的物理时间戳。旧节点会在部署时拒绝相应的对齐任务。

非 `PERIOD` 对齐流首次写入结果前，请升级每个结果分片中可能成为主副本的所有节点，包括独立结果库的分片。即使流已成功部署，旧主副本也会在写入时拒绝条件提交。升级后的主副本会先向触发器核实这批结果仍可写入，再将其送入写入队列。

[查看完整建流语法](../reference/create-stream.md)
