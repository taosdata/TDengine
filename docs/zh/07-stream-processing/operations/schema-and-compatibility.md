---
title: "库表变更与版本兼容"
sidebar_position: 5
toc_max_heading_level: 4
---

## 库表操作说明

修改库表前，先用 `SHOW CREATE STREAM` 核对触发表、计算查询读到的表和结果表。三者可以分属不同数据库。能执行一条变更语句，并不保证流还能按原定义读写。

| 操作 | 影响与处理 |
| --- | --- |
| 在触发超级表下新增子表并写入 | 新子表加入已有分组或产生新分组。对虚拟超级表，创建虚拟子表后向其引用的源表写入，在结果中核对新虚拟子表对应的分组 |
| 删除触发子表 | 默认保留结果。要重新计算受影响窗口或删除专属结果子表，分别查看 [DELETE_RECALC 和 DELETE_OUTPUT_TABLE](../processing/updates-deletes.md#delete-recalc)。不分组或共用结果表时不要启用 `DELETE_OUTPUT_TABLE`。`ROLLUP BY` 保留已创建的结果子表 |
| 删除流直接绑定的本地触发表 | 运行中的流确认原表已删除后进入 `Failed`。仅删除触发超级表下的子表，不会使绑定该超级表的流失败。直接绑定被删子表的流会失败。排查见[触发表已删除](../04-observability.md#触发表已删除) |
| 修改子表的标签值 | 不能修改作为触发分组键的标签。其他标签变更不会直接触发计算，见[更新阈值](#update-threshold) |
| 删除触发表或计算源表，或增加、删除、修改表列 | 流不会自动改写查询。所需的列缺失或类型不匹配时，读取可能失败。先检查正在使用的列和标签，变更后核对[任务状态](metrics.md) |
| 修改或删除结果表 | 结构不匹配时写入会报错。表不存在时可在后续写入时重建，已经删除的行不会因此恢复 |
| 拆分 vgroup | 触发表库、计算源库或存在虚拟表触发、计算时，拆分受到限制 |
| 删除数据库 | 如果另一个库中的流依赖目标库的触发表或计算源表，删除会被拒绝。其他库中的虚拟表流也可能使删除受限 |

`SPLIT VGROUP N FORCE` 和 `DROP DATABASE name FORCE` 可以强制执行相应操作。先确认所有相关流及虚拟表引用的源表，避免切断正在使用的数据源。

### 运行中更新计算阈值 {#update-threshold}

将告警上限放在标签 `hi` 中，在计算查询里比较 `vol > hi`，就能在流运行期间调整上限。

- `hi` 不能是 `PARTITION BY` 或 `ROLLUP BY` 的分组键，否则 `ALTER TABLE ... SET TAG` 会报错 `Col/Tag referenced by stream`。
- 改标签本身不触发计算。以后计算时读取新值，已写入结果表的记录保持原值。若需要按新上限修正旧结果，可对支持的流发起[手动重算](manual-recalculation.md)。
- 要明确区分修改前后的两批读数，应等第一批计算完成再改标签。修改标签前已写入但尚未计算的读数也可能用到新值。

阈值的存放方式有两种：

- **阈值是触发子表自己的标签**：直接修改该子表的标签值，例如 `ALTER TABLE d1 SET TAG hi = 100.0`。
- **阈值集中保存在配置表中**：虚拟表用 [标签引用](../../05-tdengine-sql/02-ddl/04-virtualtable.md#虚拟表引用能力)（tag-ref）指向配置表的标签，流以虚拟超级表为触发表。修改配置表的标签值后，流的下一次计算读取新值。阈值数值保存在配置表中，修改的不是流的分组列。

示例见 [用标签作为运行中可修改的阈值](#dynamic-threshold)。

## 用标签作为运行中可修改的阈值 {#dynamic-threshold}

同一设备两次测得 90，第一次上限为 80，应触发告警。第二次上限已经改为 100，应显示正常。本例需要单独的上限配置，因此使用 `src` 存设备读数，`cfg_d1` 的标签 `hi` 存上限，虚拟子表 `v1` 把读数和标签放在一起。

准备好可用的 snode 后，创建表和流。`COUNT_WINDOW(1)` 让每条读数触发一次。`WHERE ts = _twend` 只读本次触发对应的记录。同一批写入 90 和 70 时，若不限定时间而取 `LAST(vol)`，两次都可能取到 70，漏掉第一条告警。

```sql
CREATE DATABASE thresh_demo
  VGROUPS 1
  PRECISION 'ms';

USE thresh_demo;

CREATE STABLE src (
  ts  TIMESTAMP,
  vol DOUBLE
) TAGS (
  device VARCHAR(32)
);

CREATE TABLE d1
  USING src
  TAGS ('d1');

CREATE STABLE cfg (
  ts    TIMESTAMP,
  dummy INT
) TAGS (
  hi DOUBLE
);

CREATE TABLE cfg_d1
  USING cfg
  TAGS (80.0);

INSERT INTO cfg_d1
VALUES (NOW, 0);

CREATE STABLE vst (
  ts  TIMESTAMP,
  vol DOUBLE
) TAGS (
  device VARCHAR(32),
  hi     DOUBLE
)
  VIRTUAL 1;

CREATE VTABLE v1 (
  vol FROM d1.vol
)
  USING vst
  TAGS ('d1', cfg_d1.hi);

CREATE STREAM s_hi
  COUNT_WINDOW(1)
  FROM vst
  PARTITION BY tbname
  INTO thresh_alarm
AS SELECT ts, vol, hi, CASE WHEN vol > hi THEN 1 ELSE 0 END AS over_limit
     FROM %%tbname
     WHERE ts = _twend;
```

确认 `s_hi` 为 `Running` 后，再写入第一批读数。流按虚拟子表分组，`hi` 只在计算时使用。

```sql
SELECT stream_name, status FROM information_schema.ins_streams
WHERE db_name = 'thresh_demo' AND stream_name = 's_hi';
```

```sql
INSERT INTO d1 VALUES ('2026-01-01 00:00:00', 90) ('2026-01-01 00:00:01', 70);

SELECT ts, vol, hi, over_limit FROM thresh_alarm ORDER BY ts;
```

等查询返回两行，确认 `over_limit` 依次为 1、0，再把上限改为 100，写入第三条读数。

```sql
ALTER TABLE cfg_d1 SET TAG hi = 100.0;
INSERT INTO d1 VALUES ('2026-01-01 00:00:02', 90);
```

再次查询 `thresh_alarm`，计算完成后应看到三行。前两行保留了当时的上限。

| `ts` | `vol` | `hi` | `over_limit` |
| --- | --- | --- | --- |
| 2026-01-01 00:00:00.000 | 90 | 80 | 1 |
| 2026-01-01 00:00:01.000 | 70 | 80 | 0 |
| 2026-01-01 00:00:02.000 | 90 | 100 | 0 |

如果阈值直接作为触发子表的标签，例如在 `src` 上定义 `hi` 标签，流按 `tbname` 分组并以 `src` 为触发表，则用 `ALTER TABLE d1 SET TAG hi = 100.0` 修改即可，规则相同。若流写成 `PARTITION BY hi`，该修改会被拒绝。

## 兼容性说明

**以下清理步骤只适用于从旧流计算框架迁移。** TDengine 从 `v3.3.7.0` 起采用本章的流计算框架。从 `v3.3.6` 及更早版本升级时，旧流无法直接沿用。先保存流和 TSMA 的定义，备份需要保留的数据，并核对目标版本的升级说明。

1. 删除旧流。`DROP STREAM` 保留流已经写出的结果。
2. 删除旧 TSMA。删除 TSMA 会一并删除其结果超级表。
3. 在 snode 及其副本均在线时删除旧 snode。
4. 按旧配置核对并清理 snode 相关目录，包括 `dataDir` 下的 snode 目录（默认 `/var/lib/taos/snode`）和 `checkpointBackupDir` 指定的目录（默认 `/var/lib/taos/backup/checkpoint/`）。

未完成旧对象和目录的清理可能导致 `taosd` 无法启动。**流的结果表可保留**。升级后部署新的 snode，按新语法重建流。重用结果表前，核对表结构和主键，避免覆盖需要保留的历史结果。
