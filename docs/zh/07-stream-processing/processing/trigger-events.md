---
title: "触发事件与时机"
sidebar_position: 1
toc_max_heading_level: 4
---

事件时间是电表读数的时间戳，处理时间是流任务观察到事件的系统时间。`INTERVAL` 使用前者划窗，`PERIOD` 和 `IDLE_TIMEOUT` 使用后者调度或判断空闲。

| 想解决的问题 | 查看选项 |
| --- | --- |
| 只要最后结果，还是开始时也要计算？ | [EVENT_TYPE](#event-type) |
| 窗口很久未关，能否先刷新报表？ | [MAX_DELAY](#max-delay) |
| 空窗口不需要结果 | [IGNORE_NODATA_TRIGGER](#ignore-nodata-trigger) |
| 设备停报时要提醒，恢复时再提醒一次 | [IDLE_TIMEOUT](#idle-timeout) |
| 按工厂所在地的时区和自然周结算 | [CONFIG](#config) |

## MAX_DELAY {#max-delay}

电压高于 250 V 时，如果仪表盘需要在电压恢复前就刷新，可以设置 `MAX_DELAY(5s)`。假设流刚处理了 10:00 采到的 253 V 读数，窗口已开启。随后即使没有新的采样，只要窗口仍开着，流也可以按处理时间约每 5 秒计算一次。恢复读数抵达时才按关窗条件结束窗口。如果只关心最终持续时长，沿用默认关窗触发即可。若开启了 `WATERMARK`，读数还在等待进入窗口判断的这段时间不计入这 5 秒。

![窗口开启后按处理时间等待 5 秒和 10 秒可产生中间结果，恢复采样关闭窗口。](../../assets/stream-max-delay.svg)

`MAX_DELAY(delay_time)` 只对有开关窗的触发生效。独立 `SLIDING` 和 `PERIOD` 会忽略它。字面量可用 `s`、`m`、`h`、`d`，最短为 3 秒。写 `MAX_DELAY(3s)`，不能写 `MAX_DELAY(3000a)`。

- 计时从窗口实际打开时开始。触发时刻可能有约 1 秒的误差。如果一次计算超过设定间隔，计算期间错过的触发不会逐次补发。
- 中间结果不代表窗口已满足最终要求。例如 `TRUE_FOR(1m)` 与 `MAX_DELAY(5s)` 同用，可能在满 1 分钟之前就产生中间结果，即使最终窗口因过短被过滤。
- 若每次都用同一个窗口起点写入同一张子表，同一主键的结果会更新。需要保留每次刷新记录时，先设计能区分各次输出的[结果表主键](../performance.md#output-keys)。

### 不同设备使用不同门限 {#tag-limits}

假设设备超级表另有 `refresh_gap` 标签，A 设备的值为 `'5s'`，B 设备为 `'30s'`。使用 `PARTITION BY tbname` 和 `STREAM_OPTIONS(MAX_DELAY(refresh_gap))`，就可以让两台设备按不同间隔刷新。

| 门限 | 标签值要求 |
| --- | --- |
| `MAX_DELAY` 或 `TRUE_FOR` 的时长 | 时长字符串，如 `'5s'`，或按数据库时间精度表示的整数。毫秒库中的 `5000` 表示 5 秒。 |
| `TRUE_FOR` 的 `COUNT` | 正整数，例如 `TRUE_FOR(COUNT min_samples)` 从 `min_samples` 标签读取所需条数。 |

事件窗口的 `START(...)`、`END(...)` 以及时长与条数的组合都可引用门限标签。状态窗口的 `START(...)` 和 `END(...)`、开始事件树叶子的局部门限及嵌套窗口不支持标签门限。

分组含 `tbname` 时，可省略分组列表中的门限标签，随后可以用 `SET TAG` 修改。分组不含 `tbname` 时，须显式列出所引用的标签。显式用作分组键的标签不能修改。门限标签为空或无效时，系统记录错误并按 0 处理，其他分组不受影响。

## EVENT_TYPE {#event-type}

窗口触发默认选择 `WINDOW_CLOSE`。多个事件用 `|` 分隔。独立 `SLIDING` 和 `PERIOD` 的常规触发点没有开、关窗之分。独立 `SLIDING` 仍可与 `IDLE_TIMEOUT` 配合检测分组空闲和恢复。

- `WINDOW_OPEN` 在窗口开始时触发。需要连续多条读数确认时，等确认后才触发。
- `WINDOW_CLOSE` 在窗口关闭时触发，此时可以取得窗口的最终行数和时长。
- `IDLE` 在某个分组连续一段时间没有新数据时触发一次。
- `RESUME` 在空闲分组重新收到数据时触发一次。

选择 `IDLE` 或 `RESUME` 时，都要用 `IDLE_TIMEOUT` 设置等待时间。

例如，`EVENT_TYPE(WINDOW_OPEN | WINDOW_CLOSE)` 让流在开窗、关窗时各计算一次。如果只需要开窗提醒、关窗计算，保留默认计算事件，在 `NOTIFY ... ON (WINDOW_OPEN | WINDOW_CLOSE)` 中订阅两个事件即可。见 [事件通知](../results/notifications.md)。

以 `INTERVAL(1m)` 为例，如果最后一条历史读数落在某一分钟的中间，即使配置了开窗计算和历史通知，也只执行开窗计算，不发送该窗口的历史开窗通知。参见[回填边界](history.md#history-boundary)。

## IGNORE_NODATA_TRIGGER {#ignore-nodata-trigger}

例如，用 `INTERVAL(1m)` 记录各电表的分钟用电指标。A 在 10:01 到 10:02 整分钟没有读数，下一条读数推进窗口后，`IGNORE_NODATA_TRIGGER` 会跳过 A 的这个空窗口。若监控需要发现 A 停报，应按设备使用下文的 `IDLE_TIMEOUT`。

默认不跳过无输入的触发。指定 `IGNORE_NODATA_TRIGGER` 后，`INTERVAL` 跳过没有输入的窗口，独立 `SLIDING` 和指定了触发表的 `PERIOD` 跳过两个触发点之间没有输入的那一次。省略触发表的 `PERIOD` 仍会按时执行。该选项判断的是触发输入。计算查询有输入但 `WHERE` 最终筛掉全部记录时，不能靠这个选项判断查询是否返回结果。

## IDLE_TIMEOUT {#idle-timeout}

例如，对 `meters` 按 `tbname` 分组，并指定 `IDLE_TIMEOUT(30s) | EVENT_TYPE(IDLE | RESUME)`。电表 A 停报 40 秒、B 持续上报，只有 A 产生一次 `IDLE`。A 在第 40 秒恢复上报时产生一次 `RESUME`。要同时接收正常关窗事件，须在 `EVENT_TYPE` 中再列出 `WINDOW_CLOSE`。

`IDLE_TIMEOUT(duration_time)` 按处理时间衡量该组连续多久没有收到新数据，使用单调时钟，不受系统时钟跳变影响。取值为 1 秒至 10 天，支持 `a`、`s`、`m`、`h`、`d`。订阅 `IDLE` 或 `RESUME` 时必须同时设置超时时长。超时只触发一次空闲事件，设备再次上报后才能开始下一段停报计时。

### 只在电表停报和恢复时通知

下面的流不保存结果，也不订阅分钟报表。`IDLE_TIMEOUT` 设置等待时长，`EVENT_TYPE` 选择要触发的空闲和恢复事件，`NOTIFY ... ON` 指定接收端订阅哪些事件。接收端运行在 `taosd` 所在主机。

```sql
CREATE STREAM meter_silence INTERVAL(1m)
  FROM meters PARTITION BY tbname
  STREAM_OPTIONS(IDLE_TIMEOUT(30s) | EVENT_TYPE(IDLE | RESUME))
  NOTIFY('ws://localhost:8080/notify') ON (IDLE | RESUME);
```

![电表 A 在第 0 秒后停报，约 30 秒后产生一次空闲事件，第 40 秒上报时恢复。电表 B 每 10 秒上报，始终没有空闲。](../../assets/stream-idle-groups.svg)

图中横轴是流收到读数后的实际经过时间。恢复时即使补传的是旧数据，也要区分采样时间和收到数据的时间。接收端可以用同一个 `triggerId` 把一段停报对应的 `IDLE` 和 `RESUME` 配成一对。

## CONFIG {#config}

例如，业务周从上海时间星期一开始时，使用下面的配置创建按自然周统计的流。以后值班人员即使从另一个时区连接，已创建的流仍按原来的周界统计。

流的时区和一周起始日只能写在 `STREAM_OPTIONS` 的 `CONFIG` 中。没有单独的流 `TIMEZONE` 子句，也不支持用 `ALTER STREAM` 修改。未写 `CONFIG` 时，系统仍会把创建时当前连接已经生效的时区和一周起始日写入流。更完整的规则、单位支持和升级说明见 [时区与自然时间单位](../../05-tdengine-sql/10-time/01-timezone.md#流式计算时间配置)。

```sql
STREAM_OPTIONS(CONFIG(timezone = 'Asia/Shanghai', firstDayOfWeek = 1))
```

- `timezone` 为字符串，格式与 `SET TIMEZONE` 相同；`firstDayOfWeek` 为 `0` 到 `6` 的整数（`0` 为周日，`1` 为周一）。
- 键名大小写不敏感，但只能写 `timezone` 和 `firstDayOfWeek`，不能写 `tz`、`first_day_of_week` 等别名。`CONFIG()` 不能为空。
- 可以写多个 `CONFIG`。同一键多次出现时，以最后一次为准；只写了其中一个键时，另一个取当前连接已经生效的值。
- 创建成功后，这两项写入流定义。`SHOW CREATE STREAM` 会看到补全后的一个完整 `CONFIG`。之后停止、启动、重启、导出再恢复都继续使用保存的值；修改当前连接或服务端时区不会改变已经创建的流。若要修改，需要删除后重新创建。

[查看完整建流语法](../reference/create-stream.md)
