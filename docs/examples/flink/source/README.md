# TDengine Flink Source、CDC 与 Sink 示例

本目录是官网 Flink 页面代码片段的完整工程。保留 `Main.java` 中的 include 标记，避免页面片段与可编译源码分离维护。

## 构建

需要 Maven 3.9 和 JDK 11。POM 固定连接器 `2.1.4`，其传递依赖为 Flink `1.20.0` 和 TDengine JDBC `3.7.3`。其他 Flink/JDK 组合须按对应兼容性要求单独验证。POM 为本地演示提供 SLF4J Simple 日志后端；部署到已有日志配置的 Flink 集群时使用集群日志方案，避免重复绑定。连接器日志可能包含连接参数，应受控保存并在共享前脱敏。

在本目录执行：

```bash
mvn package -DskipTests
```

构建只验证示例能否编译、打包，不需要连接数据库。运行后仍须按下文核对字段顺序、时间窗口、空值、UTF-8 标签和实际行数。

## 准备隔离数据

`Main.java` 中的 `localhost:6041`、默认账户与密码仅供隔离练习。运行前替换为获授权的地址与身份，生产环境不使用默认账户。需要自定义库名或主题时，统一修改文件中的 `power`、`power_sink` 和 `topic_meters`，以及关联 JDBC URL、SQL 和消费组，不能只改初始化语句。

确认两个库和主题均未被使用。显式运行一次初始化：

```bash
mvn exec:java -Dexec.args=prepare
```

初始化创建两个库、源超级表及两张设备子表、主题和目标超级表，写入 18 行历史样例。它不删除既有对象；遇到同名库会失败。初始化中途失败仍可能留下已经创建的对象，应先检查，不反复重跑，也不直接删除名称相同的既有业务对象。

`prepare` 与读取命令分开执行，后续运行不会自动清空源库或目标库。样例时间为 `2024-12-19`，示例中的显式时区配置（包括初始化连接和时间分片）统一使用 IANA 时区名 `Asia/Shanghai`；WebSocket JDBC 不接受 `UTC-8` 这种偏移量写法。修改时区时同步调整所有连接、写入值和分片边界，数据库保留期须覆盖该时间。

## 选择一个示例

```bash
mvn exec:java -Dexec.args=source
```

| 参数 | 功能与验收 |
| --- | --- |
| `source` | 有界查询并打印 RowData，核对 18 行及字段值。 |
| `source-batch` | 批量有界查询，打印批次内全部记录；不能把批次数当作行数。 |
| `source-custom` | 同一查询通过 `ResultSourceDeserialization` 返回 `ResultBean`。 |
| `cdc`、`cdc-batch`、`cdc-custom` | 订阅主题，分别消费单行、批量及自定义对象；示例约 45 秒后请求取消，短时运行不保证读完积压。 |
| `source-sink` | 将有界查询写入 `power_sink.sink_meters`，另在目标查询逐值验收。 |
| `cdc-sink` | 将主题记录写入目标超级表，示例约 45 秒后取消。 |
| `table` | 使用 Table SQL 将有界查询写入目标超级表。 |
| `table-cdc` | 使用 Table SQL 订阅并写入目标，约 45 秒后取消。 |

CDC 示例使用固定消费组。组已存在时 `earliest` 不会覆盖已保存的消费位置；重复练习应使用专用新组，或按已批准的位点管理方案操作。示例中的自动提交和短时取消仅用于演示，不作为生产端到端一致性保证。

自定义类型配套文件为 `ResultBean.java`、`ResultSourceDeserialization.java` 和 `ResultDeserializer.java`，均须参与编译及打包。七列顺序统一为 `ts, current, voltage, phase, location, groupid, tbname`。批量 RowData 使用接口读取，不强制转换成特定实现类。连接器 `2.1.4` 的 RowData 反序列化按精度参数 `5` 写入时间字段，示例用 `getTimestamp(0, 5)` 读取相同二进制布局；不能将此参数随意改为 `0`，也不能把它当成目标数据库精度设置。

目标查询示例（在 taos CLI 界面执行）：

```sql
SELECT COUNT(*) FROM power.meters;
SELECT COUNT(*) FROM power_sink.sink_meters;
SELECT ts, current, voltage, phase, location, groupid, tbname
FROM power_sink.sink_meters ORDER BY ts, tbname;
```

只读 Source 不会写目标库。CDC 运行时长、既有消费位点、写入错误及同主键覆盖都会影响目标行数；逐对象核对实际结果，不以作业启动或退出成功代替数据验收。
