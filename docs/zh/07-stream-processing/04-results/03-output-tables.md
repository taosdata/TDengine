---
title: "结果表与输出子表"
toc_max_heading_level: 4
---

`INTO` 指定计算结果写到哪里。先看触发侧有没有分组，再确定如何查到一条结果。

| 触发侧 | `INTO` 指定的对象 | 结果写到哪里 |
| --- | --- | --- |
| 不分组 | 普通表 | 所有结果写入这张表 |
| `PARTITION BY` 或 `ROLLUP BY` | 超级表 | 默认每组一张子表 |
| 只发事件通知，或使用 `CALC_NOTIFY_ONLY` | 省略 `INTO` | 不写结果表 |

例如，按电表统计每分钟的平均电流时，两块电表可以各自在 10:00 写入一行。要把它们写入同一张子表，需要再用电表名区分这两行。

```text
[INTO [db_name.]table_name [NODELAY_CREATE_SUBTABLE]
  [OUTPUT_SUBTABLE(tbname_expr)]
  [(column_name1, column_name2 [COMPOSITE KEY][, ...])]
  [TAGS (tag_definition [, ...])]]

tag_definition:
  tag_name type_name AS expr
```

## 子表名、列名和标签 {#output-schema}

- `OUTPUT_SUBTABLE(tbname_expr)` 用字符串表达式给每组指定子表名。省略时系统为各组生成唯一名称。自定义名称超过表名长度上限会被截断，截断后不同组仍需有不同名称，除非确实要共用子表。
- 列名默认取计算查询的输出列名。也可以按查询列的顺序写出列名列表。第一列必须是时间戳。要保留同一张表中时间戳相同的多行结果，可在第二列后写 `COMPOSITE KEY`，确保两列组合唯一。参见 [多块电表共用一张结果子表](../05-performance.md#output-keys)。
- `TAGS` 指定子表的标签名、数据类型和值。标签属于整张子表。同一张子表内逐行变化的值要写入数据列。省略 `TAGS` 时，系统使用所有分组列作为标签，分组列不能重名。按 `tbname` 分组时，默认标签为 `tag_tbname VARCHAR(270)`。

只有分组流才能指定 `OUTPUT_SUBTABLE` 和 `TAGS`。两者都可引用分组值。使用 [ROLLUP BY](../01-sources/02-grouping.md) 时，默认标签值为当前节点完整路径。`%%1` 表示完整路径，`%%rollup_tag` 表示本级标签值，`_trollup_tbcount` 仅用于计算查询。

## 时间戳精度不同时如何写结果？ {#timestamp-precision}

计算查询的第一列是结果表的主时间戳。**第一列的类型必须是 `TIMESTAMP`，精度必须与输出库一致。** 自动建表和写入已有表都要满足这个条件。精度不匹配时建流失败。运行时若某行第一列为 `NULL`，该行会被丢弃。

例如，电表读数表 `meter_us.d1` 和所在库均使用微秒精度。要记录电压从高于 250 V 到恢复正常的起始时刻和采样条数，可以先用 [DESCRIBE CREATE STREAM](../07-reference/03-management-commands.md) 核对结果列。

```sql
USE meter_us;

DESCRIBE CREATE STREAM unit_test
  EVENT_WINDOW(START WITH voltage > 250 END WITH voltage <= 250)
  FROM d1 INTO meter_us.match_out
  AS SELECT _twstart AS ts, _twrownum AS n;
```

预览中 `ts` 的 `precision` 为 `6`。去掉 `DESCRIBE` 即可建流。如果把目标改成毫秒库中的 `meter_ms.match_out`，`_twstart` 仍是微秒精度，预览和建流都会报错。更换 `INTO` 目标不会自动转换时间。

**其他时间戳列按计算结果的整数值原样写入。** 例如，同一个时刻用微秒表示的数值是毫秒的 1000 倍。把微秒值按毫秒读出会得到错误的日期。要保存实际时刻，请在计算查询中选用与输出库精度相同的时间表达式。参见[从查询结果写入](../../05-tdengine-sql/03-data-write/01-insert.md#从查询结果写入)。

## 从报表找到对应的电表

[电机电流报表](../index.md) 按 `tbname` 分组。若沿用默认子表名和标签，可直接按 `tag_tbname` 查询源电表 `d1` 的最近 5 行报表。`tbname` 显示结果子表名，`tag_tbname` 保存源子表名。

```sql
SELECT tbname, tag_tbname, minute_start, avg_current
FROM motor_current_report WHERE tag_tbname = 'd1'
ORDER BY minute_start DESC LIMIT 5;
```

如果业务系统要求结果表名形如 `report_d1`，并使用 `meter_name` 识别设备，可以在建流时明确指定。

```sql
CREATE STREAM machine_current_1m INTERVAL(1m)
  FROM meters PARTITION BY tbname
  INTO machine_report OUTPUT_SUBTABLE(CONCAT('report_', %%tbname))
    TAGS (meter_name VARCHAR(270) AS %%tbname)
  AS SELECT _twstart AS minute_start, AVG(current) AS avg_current
     FROM %%tbname WHERE ts >= _twstart AND ts < _twend;
```

使用 [按电表和车间分组](../01-sources/02-grouping.md#meter-or-shop) 中的读数，查询结果如下。

| 源子表 | 结果子表 `tbname` | 标签 `meter_name` | `minute_start` | `avg_current` |
| --- | --- | --- | --- | --- |
| `d1` | `report_d1` | `d1` | 10:00:00 | 10 A |
| `d2` | `report_d2` | `d2` | 10:00:00 | 40 A |

显式指定 `TAGS` 后，查询条件改用 `WHERE meter_name = 'd1'`。两行的时间戳相同，但写入了不同子表。如果给所有分组指定同一个固定子表名，这两行就会使用相同的时间戳主键，无法同时保留。

多组共用子表时，即使用了复合主键，也不要启用 [DELETE_OUTPUT_TABLE](../03-processing/03-updates-deletes.md#delete-output-table)。删除源子表时会影响整张结果子表。

## 何时能看到结果表？ {#nodelay-create-subtable}

默认在建流时创建输出超级表，普通输出表和结果子表按需创建。如果报表系统要提前检查表结构，可在 `INTO` 的表名后加 `NODELAY_CREATE_SUBTABLE`。

- 不分组时，建流时就会创建普通输出表。
- 有分组时，建流后异步预建各组子表。`Running` 表示流已运行，不能据此判断所有子表都已建好。可用 `SELECT DISTINCT tbname FROM machine_report;` 检查已有子表。
- 虚拟表的空分组若需要真实触发值（如 `_twstart`）才能算出子表名或标签，需等到第一次带该值的计算。即使这次查询返回零行，也会创建对应的子表。

若虚拟分组缺少必要的分组值、预建期间停流后从已有进度恢复，或 `TIME_ALIGN` 因快照失效重新开始，部分子表可能跳过预建。后续计算用到时仍会按需创建。

## 补算成功，为何缺少最早几行？ {#expired-results}

源库保留一年的读数，报表库只保留 30 天。重算更早的数据时，即使原始读数都能查到，也要检查报表的主时间戳是否还在结果库的 `KEEP` 范围内。这个范围按接收写入时结果分片的实际配置确定。

假设某批结果到达时，结果库允许写入的最早时刻为 10:00:00。对于已完成绑定且满足下述条件的输出子表，处理方式如下。

| 同一批次的报表时间 | 写入结果 |
| --- | --- |
| 09:59、10:00、10:01 | 跳过 09:59，保留正好在下界上的 10:00 和稍后的 10:01 |
| 09:58、09:59 | 全部过期，本批提交可以成功但不写入任何行 |

这里的**绑定**指当前执行写入的任务已经确认了结果子表的身份、所属超级表和表结构。仅仅查到子表名还不能说明绑定已完成。使用 `NODELAY_CREATE_SUBTABLE` 预建并完成绑定后，第一批数据也可按此规则处理。服务端日志中的 `stream output expired rows` 记录了跳过和保留的行数、目标表 UID 和下界。

<details>
<summary>哪些写入可以跳过过期行？</summary>

相关节点要先统一升级。以下条件需同时成立。

- 结果分片只有一个副本，没有学习副本，也没有待处理的元数据事务。
- 流自动创建结果超级表，按行格式写入全部列，触发窗口、结果列和结果库的时间精度一致。
- 当前执行任务能够确认目标子表 UID、所属超级表和最新结构版本。

普通结果表、对已有表显式映射列、首次写入时自动建表、写入任务重启后首次绑定、条件准入写入和含接收时间隐藏列的表仍按原规则处理。过期行可能使整批写入失败。

</details>

跳过过期行只发生在写入阶段。[历史回填](../03-processing/04-history.md)、自动重算和手动重算仍扫描原有范围。表结构错误、行损坏、主键重复或时间戳超出上限仍可能导致写入失败。检查后时间继续推进、配置改变或并发修改表结构也可能让后续写入失败。

[查看完整建流语法](../07-reference/01-create-stream.md)
