---
title: 修改密码的影响与操作
sidebar_label: 修改密码的影响与操作
description: 修改数据库用户密码后需要同步更新的组件、任务与外部系统，以及 XNode 凭证的更新方法
---

修改数据库用户密码（`ALTER USER ... PASS`）后，服务端会在心跳中检测并断开使用**旧密码**建立的连接，后续请求返回认证失败（`0x80000357`）；执行改密的连接本身和 **token 连接**不受影响。

除当前连接外，以下组件、任务和外部系统通常仍保存旧密码，需要手动同步。不处理时，监控、数据同步或外部集成会中断，且部分场景不会主动报错。

## 影响范围

| 位置 | 改密后的现象 | 处理方式 |
|------|--------------|----------|
| Explorer 及其他客户端会话 | 使用旧密码的会话被断开，查询返回认证失败 | 重新登录；其他客户端更新密码后重连 |
| taosKeeper | 无法写入监控数据，`log.*` 表停止更新，Explorer 监控页所有组件显示离线/无数据 | 更新 `taoskeeper.toml [tdengine]` 的账号密码并重启 |
| XNode（`xnoded` 守护进程） | 使用旧凭证连接 `taosd` 失败，`SHOW XNODES` 显示 offline，相关任务无法运行 | 使用 `ALTER XNODE SET` 更新守护进程凭证 |
| 已创建的 XNode 任务 | 数据接入/输出、备份/恢复、双活复制等任务的连接串中保存了旧密码，任务失败 | 重新登录后打开任务重新保存，或重建任务 |
| 外部系统 | Grafana/TDinsight、Telegraf、应用、连接器、BI 工具、脚本等无法连接 | 更新各自的连接串/密钥配置 |
| token | 不受改密影响 | 如需轮换/吊销，使用令牌管理命令 |

> taosKeeper 默认使用 `root` / `taosdata`。修改 `root` 密码时最容易被遗漏。

## 操作步骤

### 1. 重新登录相关客户端

- 在 Explorer 中使用新密码重新登录。修改密码前建立的会话会被服务端断开，浏览器中保存的旧凭证也会失效。
- 其他使用该账号的应用/脚本，更新密码后重新建立连接。
- 旧密码连接会返回认证失败（`0x80000357`），这是预期行为。

### 2. 更新 taosKeeper

编辑 taosKeeper 配置文件（默认 `/etc/taos/taoskeeper.toml`）：

```toml
[tdengine]
host = "127.0.0.1"
port = 6041
username = "root"
password = "<新密码>"
```

然后重启 taosKeeper 服务（例如 `systemctl restart taoskeeper`，容器部署请重启对应容器）。如果使用命令行参数启动，请同步更新 `--tdengine.username` / `--tdengine.password`。

企业版的审计功能也使用 `[tdengine]` 中的这组凭证，无需单独配置。

### 3. 更新 XNode 凭证

XNode 的凭证是**集群级**的，由 `xnoded` 守护进程用于连接 `taosd`，不是每个 XNode 节点一份。修改数据库密码后，使用以下命令更新：

```sql
-- 用户名 / 密码方式（将 <user> 和 <新密码> 替换为实际值）
ALTER XNODE SET USER <user> PASS '<新密码>';

-- 或 Token 方式
ALTER XNODE SET TOKEN '<token>';
```

注意事项：

- `ALTER XNODE SET` 会更新守护进程凭证并重启 `xnoded`，短暂中断 XNode 任务，请勿高频执行。
- `CREATE XNODE` 中的 `USER ... PASS ...` 或 `TOKEN ...` 仅在集群**首次创建** XNode、尚无凭证时生效。
- 已有凭证时，使用**新的 URL** 且传入**相同**凭证时，`CREATE XNODE` 可通过凭证一致性校验；同一 URL 仍会返回节点已存在错误。传入**不同**凭证会返回错误 `0x8000802C`，且不会创建节点。
- `DROP XNODE` 只删除节点登记，**不会删除**凭证记录；删除后重建也不会更新凭证。修改凭证必须使用 `ALTER XNODE SET`。

### 4. 更新已创建的 XNode 任务

数据接入/输出、备份/恢复、双活复制等任务在创建时会把连接串（含账号密码）保存到任务定义中。改密后：

1. 使用新密码重新登录 Explorer；
2. 打开对应任务，重新保存连接信息（界面会使用当前登录凭证重建连接串）；
3. 或删除后重新创建任务。

仅重新登录不会自动更新已保存的任务连接串，请逐个检查仍在运行的任务。

### 5. 更新外部系统

以下系统/工具如果使用该账号连接 TDengine，需要同步更新密码或连接串：

- Grafana / TDinsight 的 TDengine 数据源；
- Telegraf 等采集器的输出配置；
- 应用、JDBC/ODBC 等连接器、BI 工具、定时脚本（`taosdump`、`taosBenchmark` 等）。

## 验证

- Explorer 监控页重新出现各组件数据，taosKeeper 正常写入。
- `SHOW XNODES` 中相关节点恢复为 `online`。
- 数据接入/输出、备份/恢复、双活复制任务恢复运行。
- 外部系统连接测试通过。

## 相关文档

- [用户管理](./01-user.md)
- [XNode 节点管理](../08-cluster-management/02-xnode.md)
- [taosKeeper](../../12-operations-and-tooling/03-components/05-taoskeeper.md)
- [常见问题 · 修改 root 密码后认证失败](../../16-faq/01-faq.md)
- [错误码](../../10-developer-guide/09-error-codes.md)
