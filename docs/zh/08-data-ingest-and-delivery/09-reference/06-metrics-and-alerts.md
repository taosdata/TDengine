---
slug: /data-ingest-and-delivery/reference/metrics-and-alerts/
title: "指标字典与告警建议"
description: "指标字典与告警建议"
sidebar_label: 指标告警
---

# 指标字典与告警建议 {#指标字典与告警建议}

指标按接入、交付、TMQ、导出和进程资源分组，列出含义、判读限制与告警建议，用于核对监控口径。名称存在不代表当前任务有样本，差值也不能当作精确积压或丢失量。

操作入口：监控集群的 taosExplorer“数据浏览器”或 taos CLI、Grafana 的 TDinsight for taosX、taosX `/metrics` 和 `/metrics/description`。

:::tip

先按 [日志与性能](../08-operations/03-logs-and-performance.md#查看向-taoskeeper-上报的指标) 找到实际监控集群、库名、实例和任务。下列名称用于查指标含义；不是每种任务都会产生全部字段，描述接口中存在某个名称，不能据此按零值计算。

:::

## 1. 选择对象和统计窗口 {#选择对象和统计窗口}

| 项目 | 规则 |
| --- | --- |
| 监控时间 | 监控库 `_ts` 为采样时间，不是源业务时间；先查样本是否持续更新 |
| 对象 | 核对 `taosx_id`、任务 ID 和对应的代理或连接器标签；不要汇总不相关实例 |
| 运行起点 | 用 `start_time` 区分同一任务的不同运行；节点切换后重新建立基线 |
| 本次计数 | 比较同一次运行的两个样本增量，再除以实际采样秒数计算速率 |
| 历史累计 | `total_` 常表示历史累计，但具体定义按任务类型；不是所有 `_total` 指标都跨进程持久保存 |
| 未上报 | 无表、无列、无样本和真实零值分别处理；先 `DESCRIBE` 再选列 |

SQL 查询、Grafana 筛选和无样本时的处理方法见 [日志与性能](../08-operations/03-logs-and-performance.md)。

需要从当前服务读取指标的中文解释时，见 [查询一项指标的中文解释](05-rest-api.md#查询一项指标的中文解释)。该接口返回描述，不是指标样本；中文未列出的名称还需核对英文字典与实际版本。

## 2. 接入任务常用指标 {#接入任务常用指标}

| 名称 | 单位及含义 | 运维用途与限制 |
| --- | --- | --- |
| `received_batches` | 本次运行收到的批次数 | 判断输入活动，不代表源业务行数 |
| `processed_batches` | 本次运行成功处理的批数 | 与输入、失败和目标一起看，差值不代表精确积压 |
| `parsed_rows` | 解析生成行数 | 拆分会使输入消息数与行数不同 |
| `filter_skipped_rows`、`unmatched_rows` | 过滤或未命中规则的行数 | 检查是否按规则跳过，不直接判为写失败 |
| `check_skipped_rows` | 合法性前置检查跳过行数 | 结合解析与时间、类型检查定位 |
| `rejected_rows` | 本次运行中由“解析错误”策略拒收的源行数，按原始源行去重 | 反映归档、丢弃或报错处理的拒收量；不等同于归档行数或数据丢失量 |
| `total_rejected_rows` | 任务累计拒收源行数 | 重置本次运行统计时保留累计值；不是当前采样窗口增量 |
| `failed_rows`、`failed_batches` | 本次运行失败行或批数 | 观察增量并取错误样本，不能假定全部已归档 |
| `archived_rows` | 本次运行归档行数 | 用于样本留存检查，不是恢复成功数 |
| `total_written_rows` | 累计成功写入行数，可能包含重复 | 不代表目标唯一行数；仍需查询目标 |
| `written_rows` | 对应任务本次运行的写入统计 | 含义按对应写入路径，不保证每种接入表都有此列 |
| `rows_per_second`、`total_rows_per_second` | 对应本次或累计平均行速率 | 平均值不是最近采样间隔瞬时速率 |
| `written_points`、`total_written_points` | 写入点数 | 受行数、列数和写入路径影响，不直接当作点位数量 |

## 3. 连接器和交付指标 {#连接器和交付指标}

| 名称 | 含义 | 检查方向 |
| --- | --- | --- |
| `kafka_consumed_messages` | 本次运行消费消息数 | 源端有消息而不增长时查主题、分区、组和位点 |
| `kafka_sent_messages`、`kafka_received_acks` | 发送到下游消息及收到的确认计数 | 确认与消息单位不同，不直接相减当丢失条数 |
| `kafka_ack_timeouts`、`kafka_downstream_send_failures` | 确认等待告警或下游发送失败计数 | 查目标错误、处理拥塞和对应日志，不先清位点 |
| `mqtt_fetched_messages`、`mqtt_unprocessed_messages` | 接收计数、当前队列消息量 | 结合 QoS、源端保留和目标处理判断 |
| `mqtt_discarded_messages` | 丢弃消息计数 | 查配置和日志，核对受影响窗口，不当作正常降压 |
| `csv_files_completed`、`csv_files_completed_rows` | 本次完成文件数和本轮处理行数 | 续读可能只含本轮剩余行，不能等同于目标唯一行数；逐文件状态和全部 CSV 专有计数见 [CSV 验收](../03-data-ingestion/07-files/01-csv.md#解读-csv-指标) |
| `csv_files_failed`、`csv_ack_timeouts` | 文件失败、等待超时计数 | 查格式、文件变化、容量和目标确认，结合对应文件路径排查 |
| `write_raw_fails` | TMQ 本次原始消息写入失败次数 | 先保留完整错误和源目标版本 |
| `persist_write_messages`、`persist_read_messages`、`persist_received_acks` | 持久化路径的写、读和确认计数 | 不保证同单位计数之差就是磁盘剩余量，仍需检查实际缓存与数据窗口 |

## 4. TMQ 任务统计 {#tmq-任务统计}

在 taosExplorer 的原任务行点击指标 **查看**，选择 **本次运行**。下表字段针对 TMQ 同步任务，不能与 Kafka 发布的同名或带前缀统计混算。入口、活动和源端位点查询见 [查看订阅进度](../04-migration-and-sync/02-tmq-sync.md#查看订阅进度)。

![TMQ 本次运行的消息 消费者 主题及运行时间示例](../../assets/tmq-08.webp)

图中是独立任务的历史样例，不是本页当前运行结果。先核对实际任务及起点，再按下表解释；具体任务未产生的字段不补成零。

| 字段 | 含义与判读 |
| --- | --- |
| `start_time` | 本次运行起点，重启后重新建立统计基线；不是源业务记录的最早时刻。 |
| `execute_time` | 本次运行时长；原始统计使用毫秒，界面可能格式化展示，计算速率前核对实际单位。 |
| `topics` | 任务订阅的主题数量；不是源数据库数或目标表数。 |
| `consumers` | 任务建立的 TMQ 消费者数量；不代表源端全部消费组、活跃业务连接或全部分区都已分配。 |
| `messages` | 本次运行收到的 TMQ 消息计数；一条消息可以包含多行数据或元数据，不代表目标唯一行数。 |
| `messages_of_meta` | 元数据相关处理计数；不能据此推算新建表数量或结构完整性。 |
| `messages_of_data` | 数据相关处理计数；不同处理路径的统计时点不同，不能当作写入成功确认。 |

:::note

带数据和元数据的消息可能涉及两类处理，部分原始消息转发路径也与解析路径的分类计数不同。因此不要求两个分类数之和始终等于 `messages`，更不能以差值计算丢失量。先对比同一运行窗口，再结合位点、错误和目标查询判断。

:::

## 5. Parquet 导出指标 {#parquet-导出指标}

服务任务配置为向 taosKeeper 上报后，在实际监控集群的 taosExplorer“数据浏览器”或 taos CLI 中先执行下列检查。本例监控库为 `log`，按部署替换；如果表不存在，先确认该类任务是否运行过，并检查上报链路和采样时机，不要创建同名空表来补齐查询：

```sql
SHOW log.STABLES;
DESCRIBE log.taosx_dataout_parquet;
SELECT DISTINCT taosx_id, task_id FROM log.taosx_dataout_parquet;
```

确认实际列名和标签后，再查询目标任务。下面 `'123'` 是任务 ID 示例，`'taosx-host:6050'` 是实例标识示例，都要替换为上一步的实际值；时间范围应覆盖该次导出：

```sql
SELECT _ts, taosx_id, task_id, start_time,
       parquet_output_rows, parquet_current_file_size_bytes,
       parquet_output_bytes, parquet_elapsed_ms,
       parquet_write_elapsed_ms, parquet_close_elapsed_ms,
       parquet_failed_batches
FROM log.taosx_dataout_parquet
WHERE task_id = '123' AND taosx_id = 'taosx-host:6050'
  AND _ts > NOW - 15m
ORDER BY _ts DESC LIMIT 20;
```

不同运行以 `start_time` 区分，不要把不同行相加成当前文件大小。本表用实例和任务来标识对象，不要假定其他监控表中的子任务标签也存在于本表。`/metrics` 的即时查看入口和无样本处理见 [日志与性能](../08-operations/03-logs-and-performance.md)，独立运行的 `taosx run` 的退出码和文件内容仍要在实际执行主机上检查，不要假定已注册为服务监控任务。

| 名称 | 单位与实际含义 | 判读限制 |
| --- | --- | --- |
| `parquet_output_rows`、`parquet_output_batches`、`parquet_output_blocks` | 本次已处理行、批和源结果块计数 | 成功进入写入流程不代表文件已关闭、已生成最终文件；不按源表总行数估算完成百分比。 |
| `parquet_last_batch_rows` | 最近一次成功处理批次的行数 | 不是剩余行数，也不是整个任务行数。 |
| `parquet_current_file_size_bytes` | 最近一次记录的当前文件字节数，完成时更新为最终大小 | 可能受缓冲和采样影响暂不增长；不代表待处理内存字节数。 |
| `parquet_output_bytes` | 成功关闭并将结果就位时记录的本轮最终字节数 | 运行中为零不代表没有处理数据；与当前临时文件大小区分。 |
| `parquet_elapsed_ms` | 本次指标窗口内截至更新时的经过毫秒数 | 不是各阶段耗时之和，也不是剩余时间预估；没有更新时不能当作实时计时器。 |
| `parquet_write_elapsed_ms` | 最近一次成功批次写入的经过毫秒数，包含该次写入前的资源等待 | 不是累计写入耗时，也不是源查询耗时；限速时先核对预算再判断磁盘。 |
| `parquet_close_elapsed_ms` | 成功关闭写入文件的毫秒数 | 完成阶段才更新；不能用运行中的零值推断关闭很快。 |
| `parquet_failed_batches` | 批次写入失败计数 | 连接、查询、取结果、关闭或最终文件就位失败不一定增加该计数；零值不能证明本轮成功。 |
| `total_parquet_output_rows`、`total_parquet_output_batches`、`total_parquet_output_blocks`、`total_parquet_output_bytes`、`total_parquet_failed_batches` | 对应项目的累计计数 | 重新运行后从头生成文件仍可能增加累计量；不能代替本轮文件的行数或完整性。 |

没有单独的 `parquet_query_elapsed_ms` 指标，不要用总耗时减“最近一次写入耗时”计算源查询耗时。查询启动、首个结果、写入、关闭和完成的阶段判断见 [Parquet 导出](../05-publishing-and-export/03-parquet-export.md#查看导出进度和耗时)；阶段日志和文件内容共同用于验收。

## 6. 进程和资源控制指标 {#进程和资源控制指标}

进程数据通常查 `taosx_sys`，代理、连接器和资源控制分别查对应监控表；具体字段以实际 `DESCRIBE` 为准。

| 名称 | 单位及用途 |
| --- | --- |
| `process_cpu_percent`、`process_memory_percent` | 对应进程百分比；不能与不同 CPU 口径的 `ps`、`top` 数值直接比较 |
| `resource_rss_bytes` | 主进程和纳入预算的连接器子进程 RSS 字节统计，用于软预算判断 |
| `resource_cpu_percent` | 按全部 CPU 总能力统计的预算观察值 |
| `resource_brake_paused` | 资源暂停状态量，0 或 1；应结合其他资源指标判读 |
| `resource_brake_total` | 资源暂停事件计数 |
| `resource_brake_max_pause_total`、`resource_cpu_brake_max_pause_total` | 达到最长暂停边界后恢复的事件计数，持续增长时查预算与工作集 |
| `resource_egress_bytes_total` | 纳入资源写出控制的累计字节 |
| `resource_bucket_wait_ms_total` | 写出预算等待的累计毫秒，不是一次请求时延 |

这些资源指标不能直接视为集群合计，Agent 也不提供同一套 `resource_*` 导出。资源启用、软预算和最大暂停边界见 [调优与资源控制](../08-operations/05-tuning-and-resources.md)。

## 7. 告警建议 {#告警建议}

下表是监控系统配置建议，不是 taosX 已内置的固定告警规则。阈值和持续时间要根据采样间隔、正常负载、源保留期和业务时效确认。

| 信号 | 触发条件设计 | 收到后第一步 |
| --- | --- | --- |
| 应运行但无新样本 | 超过约定多个上报周期，且对象不在计划停机中 | 查对象是否运行、上报链路和监控库；不能把无样本补零 |
| 失败持续增加 | 同运行窗口失败增量持续非零，结合业务容忍度 | 取首次完整错误和归档样本 |
| 端到端延迟增加 | 已知源记录至目标可查的时间超出业务要求 | 查源输入、处理失败、目标负载和主动限速 |
| 剩余恢复窗口不足 | 源端积压将接近保留边界，或备份点过旧 | 优先保障可回读范围，安排容量与处置负责人 |
| 资源长时间暂停 | 暂停状态持续或最长暂停事件增加 | 查配置是否低于正常工作集，不能凭 CPU 数值直接扩并发 |
| 磁盘或证书风险 | 按保留增长速度和证书有效期预留处置时间 | 按目录用途处置，不要删除待发缓存或备份链 |

每条告警附实例、任务、时间范围、相关查询、日志入口和负责人。恢复条件也要定义，例如错误停止增长且缺口补齐，不能只因一个采样周期回到零就自动关闭数据完整性问题。
