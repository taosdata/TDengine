---
title: MQTT
sidebar_label: MQTT
---

本节讲述如何通过 taosExplorer 界面创建数据写入任务，从 MQTT 将数据接入当前 TDengine 集群。

## 功能概述

MQTT 表示 Message Queuing Telemetry Transport（消息队列遥测传输）。它是一种轻量级的消息协议，易于实现和使用。

TDengine 可以通过 MQTT 连接器从外部 MQTT Broker 订阅数据并将其写入 TDengine，以实现实时数据流入库。订阅主题的 QoS 可为 0、1、2（由 Broker 侧能力决定）。这与 [MQTT 订阅](../../06-data-subscription/03-mqtt.md)（客户端连接 TDengine Bnode）不是同一功能，后者仅支持 QoS 0/1。

## 创建任务

### 新增数据源

在数据写入页面中，点击 **+新增数据源** 按钮，进入新增数据源页面。

![mqtt-01.webp](../../assets/mqtt-01.webp)

### 配置基本信息

在 **名称** 中输入任务名称，如：“test_mqtt”；

在 **类型** 下拉列表中选择 **MQTT**。

**代理** 是非必填项，如有需要，可以在下拉框中选择指定的代理，也可以先点击右侧的 **+创建新的代理** 按钮。代理与 taosX 之间的网络要求（端口放通与检查方法）见 [数据接入前置条件](./00-prerequisites.md)。

在 **目标数据库** 下拉列表中选择一个目标数据库，也可以先点击右侧的 **+创建数据库** 按钮

![mqtt-02.webp](../../assets/mqtt-02.webp)

### 配置 Broker 地址

在 **MQTT 地址** 中填写 MQTT 代理的地址，例如：`192.168.1.42`

在 **MQTT 端口** 中填写 MQTT 代理的端口，例如：`1883`

![mqtt-03.webp](../../assets/mqtt-03.webp)

### 连接配置

在 **MQTT 协议** 下拉列表中选择 MQTT 协议版本。有两个选项：`3.1.1`、`5.0`，默认值为 `3.1.1`。不支持 MQTT 3.1（legacy，MQIsdp）。

在 **Client ID** 中填写客户端标识，填写后会生成带有 `taosx` 前缀的客户端 id（例如，如果填写的标识为 `foo`，则生成的客户端 id 为 `taosxfoo`）。如果打开末尾处的开关，则会把当前任务的任务 id 拼接到 `taosx` 之后，输入的标识之前（生成的客户端 id 形如 `taosx100foo`）。连接到同一个 MQTT 地址的所有客户端 id 必须保证唯一。

在 **Keep Alive** 中输入保持活动间隔，该值定义了客户端和代理之间用于检测连接是否活动的时间间隔。如果代理在此间隔内未收到来自客户端的任何消息，则会关闭连接。

在 **Clean Session** 中，选择是否清除会话。默认值为 true。

当 **MQTT 协议** 选择 5.0 后，可以填写 **连接用户属性** 来指定连接时的用户自定义属性。

![mqtt-04.webp](../../assets/mqtt-04.webp)

### 认证配置

在 **用户** 中填写 MQTT 代理的用户名。

在 **密码** 中填写 MQTT 代理的密码。

在 **TLS 校验** 中选择 TLS 证书的校验方式

1. 不开启：表示不进行 TLS 证书认证。在连接 MQTT 时，会先进行 TCP 连接，如果连接失败，会进行无证书认证模式的 TLS 连接。

2. 单向认证：开启 TLS 连接，并验证服务端证书，此时需要上传 CA 证书。

3. 双向认证：开启 TLS 连接，并与服务端进行双向认证，此时需要上传 CA 证书，客户端证书以及客户端密钥。

![mqtt-05.webp](../../assets/mqtt-05.webp)

### 配置采集信息

在 **采集配置** 区域填写采集任务相关的配置参数。

当 **MQTT 协议** 选择 5.0 时，可以填写 **订阅用户属性** 来指定订阅时的用户自定义属性。当使用 TSDB Bnode 作为 MQTT broker 时，可以指定 **订阅初始位置**。

MQTT 5.0 发布消息可以通过唯一的 `Timestamp` 用户属性提供采集时间，属性名区分大小写。taosX 按 `yyyy-MM-dd HH:mm:ss:SSS` 格式（东八区）解析该值，例如 `2026-10-20 13:46:30:103`，并将解析后的时间作为源数据的 `ts` 字段。当表映射使用该字段作为主时间列时，该时间会写入 TDengine。缺少该属性、属性值非法或超出纳秒时间戳范围、存在多个 `Timestamp` 属性时，使用消息接收时间。其他用户属性会被忽略，MQTT 3.1.1 继续使用消息接收时间。

在 **订阅主题及 QoS 配置** 中填写要消费的 Topic 名称和 QoS。使用如下格式设置： `{topic_name}::{qos}`（如：`my_topic::0`）。MQTT 协议 5.0 支持共享订阅，可以通过多个客户端订阅同一个 Topic 实现负载均衡，使用如下格式： `$share/{group_name}/{topic_name}::{qos}`，其中，`$share` 是固定前缀，表示启用共享订阅，`group_name` 是分组名称，类似 kafka 的消费者组。

在 **主题解析** 中填写 MQTT 主题解析规则，格式与 MQTT Topic 相同，将 MQTT Topic 各层级内容解析为对应变量名，`_` 表示解析时忽略当前层级。例如：MQTT Topic `a/+/c` 对应解析规则如果设置为 `v1/v2/_`，代表将第一层级的 `a` 赋值给变量 `v1`，第二层级的值（这里通配符 `+` 代表任意值）复制给变量 `v2`，第三层级的值 `c` 忽略，不会赋值给任何变量。在下方的 `payload 解析` 中，Topic 解析得到的变量同样可以参与各种转换和计算。

在 **数据压缩** 中，配置消息体压缩算法，taosX 在接收到消息后，使用对应的压缩算法对消息体进行解压缩获取原始数据。可选项 none(不压缩), gzip, snappy, lz4 和 zstd，默认为 none。

在 **字符编码** 中，配置消息体编码格式，taosX 在接收到消息后，使用对应的编码格式对消息体进行解码获取原始数据。可选项 UTF_8, GBK, GB18030, BIG5，默认为 UTF_8

点击 **检查连通性** 按钮，检查数据源是否可用。

![mqtt-collect.webp](../../assets/mqtt-06.webp)

### 配置 MQTT Payload 解析

在 **MQTT Payload 解析** 区域填写 Payload 解析相关的配置参数。

taosX 可以使用 JSON 提取器解析数据，并允许用户在数据库中指定数据模型，包括，指定表名称和超级表名，设置普通列和标签列等。

#### 解析

有三种获取示例数据的方法：

点击 **从服务器检索** 按钮，从 MQTT 获取示例数据。

点击 **文件上传** 按钮，上传 CSV 文件，获取示例数据。

在 **消息体** 中填写 MQTT 消息体中的示例数据。

JSON 数据支持 JSONObject 或者 JSONArray，使用 JSON 解析器可以解析以下数据：

``` json
{"id": 1, "message": "hello-word"}
{"id": 2, "message": "hello-word"}
```

或者

``` json
[{"id": 1, "message": "hello-word"},{"id": 2, "message": "hello-word"}]
```

解析结果如下所示：

![mqtt-06.webp](../../assets/mqtt-07.webp)

点击 **放大镜图标**  可查看预览解析结果。

![mqtt-07.webp](../../assets/mqtt-08.webp)

解析全部字段并配置 `depth` 时，JSON 解析器会按指定深度递归展开嵌套对象，并使用下划线连接字段名。例如，`depth` 设置为 `10` 时，以下数据可以解析为 1 行，并生成值为 `42` 的 `payload_device_sensor_value` 字段：

```json
{"payload":{"device":{"sensor":{"value":42}}}}
```

对象中的数组会作为该字段的值保留，不会继续展开数组内的对象。例如：

```json
{"payload":{"device":{"id":7},"items":[{"reading":{"value":42}}]}}
```

以上数据可以解析为 1 行，生成值为 `7` 的 `payload_device_id` 字段；`payload_items` 字段的值为 `[{"reading":{"value":42}}]`，不会生成 `payload_items_reading_value` 字段。

JSONArray 的非空元素必须是 JSONObject，`null` 元素会被跳过。例如，以下数据可以解析为 2 行，`payload_device_id` 字段的值分别为 `7` 和 `8`：

```json
[{"payload":{"device":{"id":7}}},null,{"payload":{"device":{"id":8}}}]
```

JSONArray 中混入标量时无法解析。例如，以下数据会返回 `UnsupportedJsonValue(5)` 错误：

```json
[{"id":1},5]
```

#### 字段拆分

在 **从列中提取或拆分** 中填写从消息体中提取或拆分的字段，例如：将 message 字段拆分成 `message_0` 和 `message_1` 这 2 个字段，选择 split 提取器，separator 填写 -, number 填写 2。

![mqtt-08.webp](../../assets/mqtt-09.webp)

点击 **删除**，可以删除当前提取规则。

点击 **新增**，可以添加更多提取规则。

点击 **放大镜图标** 可查看预览提取/拆分结果。

![mqtt-09.webp](../../assets/mqtt-10.webp)

#### 数据过滤

在 **过滤** 中，填写过滤条件，例如：填写`id != 1`，则只有 id 不为 1 的数据才会被写入 TDengine。

![mqtt-10.webp](../../assets/mqtt-11.webp)

点击 **删除**，可以删除当前过滤规则。

点击 **放大镜图标** 可查看预览过滤结果。

![mqtt-11.webp](../../assets/mqtt-12.webp)

#### 表映射

在 **目标超级表** 的下拉列表中选择一个目标超级表，也可以先点击右侧的 **创建超级表** 按钮创建新的超级表。

当超级表需要根据消息动态生成时，可以选择 **创建模板**。其中，超级表名称、列名、列类型等均可以使用模板变量。接收到数据后，程序会计算模板变量并生成对应的超级表模板；当数据库中超级表不存在时，默认使用此模板创建超级表，也可以在异常处理策略中选择其他处理方式。对于已创建的超级表，如果缺少通过模板变量计算得到的列，也会自动创建对应列。

![mqtt-17.webp](../../assets/mqtt-13.webp)

在 **映射** 中，填写目标超级表中的子表名称，例如：`t_{id}`。根据需求填写映射规则，其中 mapping 支持设置缺省值。

![mqtt-12.webp](../../assets/mqtt-14.webp)

点击 **预览**，可以查看映射的结果。

![mqtt-13.webp](../../assets/mqtt-15.webp)

如果超级表列为模板变量，在子表映射时会进行 pivot 操作，其中模板变量的值展开为列名，列的值为对应的映射列

例如：

![mqtt-18.webp](../../assets/mqtt-16.webp)

预览结果为：

![mqtt-19.webp](../../assets/mqtt-17.webp)

### 高级选项

import AdvancedOptionsMqtt from './resources/_02-advanced-options-mqtt.mdx'

<AdvancedOptionsMqtt />

![mqtt-14](../../assets/mqtt-18.webp)

### 异常处理策略

import ExceptionHandling from './resources/_03-exception-handling-strategy.mdx'

<ExceptionHandling />

### 创建完成

点击 **提交** 按钮，完成创建 MQTT 到 TDengine 的数据同步任务，回到 **数据源列表** 页面可查看任务执行情况。
