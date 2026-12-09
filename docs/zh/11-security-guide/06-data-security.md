---
sidebar_label: 静态数据保护
title: 静态数据保护
description: 透明数据加密（TDE）、密钥管理与安全删除（SECURE_DELETE）
toc_max_heading_level: 4
---
本节说明企业版 **静态数据保护**：透明数据加密（TDE）与安全删除（`SECURE_DELETE`）。二者互补——TDE 降低磁盘/文件被直接解读的风险；安全删除侧重删除后对残留数据块的物理覆写。文档不声称特定外部法规或认证符合性结论。

## 版本与能力演进

| 版本         | 能力                                                  |
| ---------- | --------------------------------------------------- |
| `v3.3.0.0` | 企业版首次提供库级数据加密（`ENCRYPT_ALGORITHM`）与相关集群密钥机制         |
| `v3.3.7.0` | 用户密码落盘可额外加密（与数据密钥相关，见下文）                            |
| `v3.4.0.0` | 分级密钥 + `taosk` 全量透明加密（配置 / 元数据 / 时序数据）；加密算法扩展与自定义算法 |
| `v3.4.1.0` | `SECURE_DELETE` 与全局参数 `secureEraseMode`             |
| `v3.4.2.0` | `encryptScope` 增加 `query_spill`（查询落盘临时文件加密）         |

建议使用最新企业版。数据库 DDL 中的 `ENCRYPT_ALGORITHM`、`IS_AUDIT`、`SECURE_DELETE`、`SECURITY_LEVEL` 等选项，语法入口见 [数据库](../05-tdengine-sql/02-ddl/01-database.md)。其中 `SECURITY_LEVEL`（MAC）详见 [权限管理](../05-tdengine-sql/07-user-and-privilege/02-grant.md#强制访问控制mac)；`IS_AUDIT` 约束见 [审计与合规](./07-audit-and-compliance.md)。IP 访问控制见 [用户管理 · IP 白名单与黑名单](../05-tdengine-sql/07-user-and-privilege/01-user.md#ip-白名单与黑名单)，不在本节展开。

:::note
**v3.3 与 v3.4+ 的关系**：`v3.3` 以库级 `ENCRYPT_ALGORITHM`（如 `'sm4'`）及集群侧加密密钥为主；`v3.4.0.0` 起推荐以 `taosk` 生成分级密钥，再用 `ENCRYPT_ALGORITHM 'SM4-CBC'` / `'AES-128-CBC'` 等算法 ID 建加密库。下文以 **v3.4+ / `taosk`** 为主路径；升级与兼容见 [版本兼容性](#version-compatibility)。
:::

## 0. 快速指南

本节面向 `v3.4+` 的首次加密部署，按“准备密码、生成密钥、备份、分发、创建加密数据库、验证”的顺序操作。开始之前，请先了解下面的基本概念和风险；已在运行的集群启用加密时，还需要分发密钥。

### 0.1. 基本概念

| 名称     | 说明                                                                                                              |
| ------ | --------------------------------------------------------------------------------------------------------------- |
| 密钥     | 保护配置、元数据和数据文件的密钥。`SVR_KEY`、`DB_KEY`、`CFG_KEY`、`META_KEY`、`DATA_KEY` 的作用见 [1.2 密钥层级](#key-hierarchy)。            |
| 密码     | `taosk` 参数中填写的密钥值，例如 `SVR_KEY` 密码、`DATA_KEY` 密码；不要与数据库用户的登录密码混淆。                                                |
| 密钥文件   | 保存密钥的本地文件，包括 `master.bin` 和 `derived.bin`。不要修改、删除；恢复密钥时，按 [1.6 密钥备份与恢复](#backup-and-restore-keys) 操作，不要直接覆盖原文件。 |
| 密钥备份文件 | `taosk --backup` 生成的 `master.bin.backup.{timestamp}`，不绑定机器码，用于迁机、硬件变更后的恢复和其他节点的密钥恢复。                            |
| 机器码    | 与服务器硬件关联的机器标识，用于保护 `master.bin` 中的密钥。                                                                           |

加密数据库需要生成 `DATA_KEY`；为降低运维复杂度，如非必要，不要启用配置文件和元数据加密。

### 0.2. 操作前必须确认的风险

- **加密不可撤销**：启用 TSDB 数据加密后，无法撤销加密，也无法绕过加密读取数据。密码或密钥文件丢失、密钥文件损坏、机器码变化都可能导致数据无法访问。
- **密钥文件与机器码绑定**：服务器升配、维修或更换硬件后，机器码可能变化，导致原密钥文件 `master.bin` 和 `derived.bin` 失效，`taosd` 将无法启动。硬件变更前必须先执行备份操作，并妥善保存密钥备份文件，变更后再恢复，详见 [3.1 机器码变更](#machine-code-change)。

- **启用加密后用户认证依赖密钥文件**：`DATA_KEY` 参与用户口令的二次加密。密钥失效，在加密期间创建或修改过密码的用户可能无法登录，报错为 `Authentication failure`，详见 [1.16 密钥文件与登录认证](#key-files-and-login-auth)。

### 0.3. 生成密钥

1. 生成密钥前，停止 `taosd`。
2. 准备符合密码安全策略的密码，并为每个参数分别记录。下面的示例分别设置 `SVR_KEY`、`DB_KEY` 和 `DATA_KEY` 密码；不要将示例密码直接用于生产环境。
3. 在 `firstEp` 节点执行以下命令。参数说明和更多示例见 [1.4 生成密钥](#generate-keys)。

```shell
taosk -c /etc/taos \
  --encrypt-server td_TaosData2026# \
  --encrypt-database td_TaosData2026# \
  --encrypt-data td_TaosData2026#
```

建议人工指定密码，不要使用系统随机生成的密码。若省略参数后的密码，系统会随机生成，必须记录。

配置文件和元数据加密只能使用系统生成的 `CFG_KEY`、`META_KEY`，必须保存包含这两个密钥的 `derived.bin` 备份。

命令执行后，密钥文件位于：

- `{dataDir}/dnode/config/master.bin`：包含 `SVR_KEY` 和 `DB_KEY`，绑定机器码。
- `{dataDir}/dnode/config/derived.bin`：包含 `CFG_KEY`、`META_KEY` 和 `DATA_KEY`，不绑定机器码。

### 0.4. 备份密钥

生成密钥后立即备份，不要等创建加密数据库后再补做。至少保存以下内容，并将备份保存在至少两处不同的物理介质上：

1. `master.bin` 和 `derived.bin` 密钥文件。
2. 生成密钥时的密码（初始化完成后仅输出一次）。
3. 未绑定机器码的密钥备份文件。执行以下命令生成，`--svr-key` 后填写 `SVR_KEY` 密码：

```shell
taosk -c /etc/taos --backup --svr-key td_TaosData2026#
# 生成于 {dataDir}/dnode/config/master.bin.backup.{timestamp}
```

密钥备份文件的用途和恢复方法见 [1.6 密钥备份与恢复](#backup-and-restore-keys)。

### 0.5. 按部署方式启动集群

**单节点集群**：完成备份后即可启动 `taosd`，然后继续创建加密数据库。

**新建的多节点集群**：只需在 `firstEp` 节点生成密钥。后续节点加入集群时，会通过集群内部同步机制自动获取密钥，无需在每个节点重复生成。注意：该“自动获取”仅对本地没有密钥的新节点成立；若其他节点此前已各自执行过 `taosk`，启动同步会用 `firstEp` 节点的密钥强制覆盖它们，原密钥只保留在 `master.bin.bak.<时间戳>` 中，详见 [1.17 集群密钥启动同步](#key-sync-at-startup)。

**已在运行的多节点集群**：其他节点不会自动获取密钥，需要手动分发。保持各节点 `taosd` 停止，按以下步骤操作：

1. 将 [0.4 备份密钥](#04-备份密钥) 生成的密钥备份文件复制到其他节点，在各节点执行以下命令恢复 `master.bin`，使其绑定当前节点的机器码。`--machine-code` 后填写该备份文件的实际路径，`--svr-key` 后填写 `SVR_KEY` 密码：

```shell
taosk -c /etc/taos \
  --restore \
  --machine-code /file_path/master.bin.backup.{timestamp} \
  --svr-key td_TaosData2026#
```

2. 将 `firstEp` 节点的 `derived.bin` 复制到其他节点的 `{dataDir}/dnode/config/derived.bin`。该文件不绑定机器码，可以直接复制。
3. 确认各节点密钥一致后，依次启动各节点的 `taosd`。

集群密钥分发的详细说明见 [1.7 密钥分发](#key-distribution)。

### 0.6. 创建加密数据库

启动 `taosd` 后，使用 `ENCRYPT_ALGORITHM` 指定加密算法并创建加密数据库，例如 `SM4-CBC` 或 `AES-128-CBC`：

```sql
CREATE DATABASE secure_db ENCRYPT_ALGORITHM 'SM4-CBC';
```

创建后不可修改加密算法，详见 [1.14 创建加密数据库](#create-encrypted-database)。审计库在 `v3.4.0.0` 起要求 `ENCRYPT_ALGORITHM` 不得为 `none`，详见 [审计与合规 · 创建审计库](./07-audit-and-compliance.md)。

### 0.7. 验证加密状态

执行以下查询，确认加密范围和数据库的加密算法符合预期：

```sql
SELECT * FROM information_schema.ins_encrypt_status;
SELECT name, `encrypt_algorithm` FROM information_schema.ins_databases;
```

查询说明和结果示例见 [1.5 查看加密状态](#view-encryption-status)。

### 0.8. 硬件升级与机器码变更

服务器升配、维修或更换硬件后，机器码可能变化。

此时不要重新生成密钥，也不要删除原密钥文件。

使用升级前生成的密钥备份文件恢复 `master.bin`，使其重新绑定当前机器码；`derived.bin` 不绑定机器码，无需恢复或重新生成。

1. **升级前备份**：在机器码发生变化前（建议在首次部署成功后即实施）执行以下命令。`--svr-key` 后填写 `SVR_KEY` 密码。将生成的密钥备份文件、`derived.bin` 和 `SVR_KEY` 密码保存到至少两处不同的物理介质上。

```shell
taosk -c /etc/taos --backup --svr-key td_TaosData2026#
# 生成于 {dataDir}/dnode/config/master.bin.backup.{timestamp}
```

2. **停止数据库**：使用现有运维方式停止 `taosd`，再实施硬件升级。不要直接启动使用新机器码的节点。

```shell
stop-all.sh
```

3. **升级后恢复**：硬件升级完成后，在机器码已变化的节点执行以下命令。`--machine-code` 后填写升级前生成的密钥备份文件的实际路径，`--svr-key` 后填写 `SVR_KEY` 密码。确认原 `{dataDir}/dnode/config/derived.bin` 仍在且未被修改。

```shell
taosk -c /etc/taos \
  --restore \
  --machine-code /file_path/master.bin.backup.{timestamp} \
  --svr-key td_TaosData2026#
```

4. **启动并验证**：启动 `taosd`，确认服务正常后，再检查加密状态。多节点集群中，只升级了部分节点时，在机器码发生变化的节点分别恢复 `master.bin`，各节点继续使用相同的 `derived.bin`；不要把一个节点的 `master.bin` 直接复制到其他节点。

```shell
start-all.sh -S
```

```sql
SELECT * FROM information_schema.ins_encrypt_status;
```

如果升级前没有生成密钥备份文件，或备份文件和 `SVR_KEY` 密码不可用，可能无法恢复加密数据。不要在此时重新生成密钥或删除加密数据库，先按备份恢复流程排查。完整操作见 [3.1 机器码变更](#machine-code-change)。

## 1. 存储安全（TDE）

### 1.1 存储安全概述 {#storage-security-overview}

TDengine 支持透明数据加密（Transparent Data Encryption，TDE）：对静态数据文件加密，降低攻击者绕过数据库、直接从文件系统读取敏感信息的风险。应用程序对加密无感知，无需修改业务代码。内置支持国密 SM4、AES 等对称算法（CBC 模式）。

数据库可选的对称算法包括 `SM4-CBC`、`AES-128-CBC` 和对称类型的自定义算法，全部内置算法及其用途见 [加密算法管理](#encrypt-algorithm-management)。

审计库在 `v3.4.0.0` 起要求 `ENCRYPT_ALGORITHM` 不得为 `none`，详见 [审计与合规 · 创建审计库](./07-audit-and-compliance.md)。

密钥管理采用 **机器码绑定**：密钥经机器码保护后保存在本地，而非第三方 KMS。数据文件拷贝到其他机器后，机器码变化导致无法解出密钥，也就无法解读文件。加密范围覆盖预写日志、元数据与时序数据文件；加密后压缩率不变，写入与查询性能通常仅有轻微下降。

:::note
存储安全依赖机器码。某些虚拟化 / 容器环境可能无法提供机器码，或机器码会发生变化，部署前必须提前确认。
:::

### 1.2 密钥层级 {#key-hierarchy}

| 密钥                   | 作用                     | 可否更新    |
| -------------------- | ---------------------- | ------- |
| `SVR_KEY`（服务端主密钥）    | 加密数据库主密钥与系统级信息，并绑定机器硬件 | 可更新     |
| `DB_KEY`（数据库主密钥）     | 加密各类派生密钥               | 可更新     |
| `CFG_KEY`（配置加密密钥）    | 加密配置类文件                | 生成后不可更改 |
| `META_KEY`（元数据加密密钥）  | 加密元数据文件                | 生成后不可更改 |
| `DATA_KEY`（时序数据加密密钥） | 加密时序数据文件及相关日志          | 生成后不可更改 |

五个密钥分两组，按 **加密存储链** 组织，分别落在两个文件中：

- `master.bin`：`SVR_KEY` 用机器码加密（绑定机器码），`DB_KEY` 用 `SVR_KEY` 加密；
- `derived.bin`：`CFG_KEY` / `META_KEY` / `DATA_KEY` 三个工作密钥均用 `DB_KEY` 加密，不绑定机器码。

加密存储关系为 `机器码 → SVR_KEY → DB_KEY →（CFG_KEY / META_KEY / DATA_KEY）`。

:::note
这里的箭头表示 **加密存储链**，不是生成来源。

- `CFG_KEY` / `META_KEY` 仅当传 `--encrypt-config` / `--encrypt-metadata` 时随机生成，均不可由任何 key 重建，丢失后只能靠备份或复制 `derived.bin`。
- `DATA_KEY` 未指定时随机生成、不可重建；仅当当初通过 `taosk --encrypt-data` 显式指定创建时，才可用相同 key 重建。
- `master.bin` 绑定机器码、需经 `taosk --backup` / `--restore` 恢复。
- `derived.bin` 不绑定机器码、可直接复制分发。

:::

### 1.3 密钥失效影响矩阵 {#key-loss-impact-matrix}

密钥失效场景：使用新密码重新生成密钥、密钥文件遗失、密钥文件损坏或被篡改。

:::note
启用加密后，`taosd` 会在 `{dataDir}/dnode/config` 目录下维护指纹文件 `key_verify.dat`。该文件记录各密钥分别对一段内部固定明文的加密结果，用于每次启动时校验当前密钥是否与初始化时一致，不一致则启动失败。文件不含密钥本身，不存在时会在启动校验通过后自动重建。
:::

| 密钥失效 ↓ \ 对象 → | taosd 进程启动 | 配置文件（*.json） | SDB 元数据（sdb.data） | Mnode WAL | 时序数据（TSDB/WAL/BSE） | 用户密码认证 |
|:---:|:---:|:---:|:---:|:---:|:---:|:---:|
| **SVR_KEY** | ✗ 启动失败 | ✗ | ✗ | ✗ | ✗ | ✗ |
| **DB_KEY** | ✗ 启动失败 | ✗ | ✗ | ✗ | ✗ | ✗ |
| **CFG_KEY** | ⚠️ 条件性 | **✗** | ✓ | ✓ | ✓ | ✓ |
| **META_KEY** | ⚠️ 条件性 | ✓ | **✗** | **✗** | ✓ | ✓ |
| **DATA_KEY** | ⚠️ 条件性 | ✓ | ✓ | ✓ | **✗** | **✗** |
| **全部丢失** | ✗ 启动失败 | ✗ | ✗ | ✗ | ✗ | ✗ |

> ✗=无法解密/不可用；✓=不受影响；⚠️=**能否启动取决于相关对象是否曾被加密**（见下）。

**taosd 启动影响详解（⚠️ 行）**

| 密钥失效 | 启动结果 | 卡死/受限阶段 |
|---------|---------|--------------|
| **SVR_KEY / DB_KEY / 全部** | ❌ **必定启动失败** | master/derived 解不开 → 无任何 work key → 读已加密配置失败，**启动早期即退出** |
| **CFG_KEY** | ⚠️ 取决于配置是否已加密 | 已加密 → 读 dnode.json 等失败，**启动早期退出**；未加密，不影响配置文件读取 |
| **META_KEY** | ⚠️ 过程能起但 mnode 起不来 | CFG 正常则进程可拉起；但 mnode 读取 sdb.data 时失败 → **SDB 加载失败**，无法进入正常工作态 |
| **DATA_KEY** | ⚠️ 可启动但功能受限 | 配置/SDB 正常 → 进程可起；但存在加密库时 vnode 加载失败，且用户密码认证失败 |
| **全部丢失** | ❌ 必定启动失败 | 等同 SVR_KEY 行，启动早期即失败 |

### 1.4 生成密钥 {#generate-keys}

使用企业版 `taosk` 工具生成密钥：

```shell
taosk -c /etc/taos \
  --set-cfg-algorithm sm4 \
  --set-meta-algorithm sm4 \
  --encrypt-server [SVR_KEY] \
  --encrypt-database [DB_KEY] \
  --encrypt-config \
  --encrypt-metadata \
  --encrypt-data [DATA_KEY]
```

主要参数：

| 参数                     | 说明                                            |
| ---------------------- | --------------------------------------------- |
| `-c`                   | 配置文件目录，默认 `/etc/taos`                         |
| `-d`                   | 数据目录（`dataDir`）；若 `-c` 对应配置已含正确 `dataDir` 可省略 |
| `--set-cfg-algorithm`  | 配置文件加密算法：`sm4`、`aes`，默认 `sm4`                 |
| `--set-meta-algorithm` | 元数据加密算法：`sm4`、`aes`，默认 `sm4`                  |
| `--encrypt-server`     | 启用服务端主密钥；可指定密码，省略则自动生成。**密码必须记录保存**           |
| `--encrypt-database`   | 启用数据库主密钥；可指定密码，省略则自动生成。**密码必须记录保存**           |
| `--encrypt-config`     | 启用配置文件加密，自动生成密码。                              |
| `--encrypt-metadata`   | 启用元数据加密，自动生成密码。                               |
| `--encrypt-data`       | 启用数据文件加密；可指定密码，省略则自动生成。**密码必须记录保存**           |

示例：

```shell
# 生成全部密钥（默认 SM4）
taosk -c /etc/taos \
  --encrypt-server  \
  --encrypt-database  \
  --encrypt-config \
  --encrypt-metadata \
  --encrypt-data 

# 指定密钥并混用算法
taosk -c /etc/taos \
  --set-cfg-algorithm aes \
  --set-meta-algorithm sm4 \
  --encrypt-server td_TaosData2026#1 \
  --encrypt-database td_TaosData2026#2 \
  --encrypt-config \
  --encrypt-metadata \
  --encrypt-data td_TaosData2026#3
```

密钥文件位置：

- `{dataDir}/dnode/config/master.bin`：`SVR_KEY`、`DB_KEY`
- `{dataDir}/dnode/config/derived.bin`：`CFG_KEY`、`META_KEY`、`DATA_KEY`

### 1.5 查看加密状态 {#view-encryption-status}

```sql
SHOW ENCRYPT_STATUS;
-- 等价
SELECT * FROM information_schema.ins_encrypt_status;
```

示例输出：

```text
         encrypt_scope          |           algorithm            |       status       |
=======================================================================================
 config                         | AES-128-CBC                    | enabled            |
 metadata                       | AES-128-CBC                    | enabled            |
 data                           | SM4-CBC:SM4                    | enabled            |
```

| 字段              | 说明                                |
| --------------- | --------------------------------- |
| `encrypt_scope` | 范围：`config` / `metadata` / `data` |
| `algorithm`     | 所用算法                              |
| `status`        | `enabled` 或 `disabled`            |

系统表字段说明见 [INS_ENCRYPT_STATUS](../05-tdengine-sql/09-system-info/01-meta.md#ins_encrypt_status)；另有历史密钥状态查询 [SHOW ENCRYPTIONS](../05-tdengine-sql/09-system-info/03-show.md#show-encryptions)。

### 1.6 密钥备份与恢复 {#backup-and-restore-keys}

备份生成 **不绑定机器码** 的便携副本，便于迁机或机器码变更；恢复时再绑定当前机器码。

```shell
# 备份（须提供正确 SVR_KEY 校验）
taosk -c /etc/taos --backup --svr-key SVR_KEY
# 生成于 {dataDir}/dnode/config/master.bin.backup.{timestamp}

# 恢复（须提供正确 SVR_KEY 校验）
taosk -c /etc/taos \
  --restore \
  --machine-code /path/to/backup_file \
  --svr-key SVR_KEY
```

备份文件不绑定机器码，拿到备份文件和 `SVR_KEY` 即可恢复密钥。

### 1.7 密钥分发 {#key-distribution}

加密密钥在单机与集群场景下的管理方式不同，单节点集群在完成密钥初始化后，即可启动集群。但多节点集群需要进行密钥分发，保证各节点密钥的一致性。多节点集群分 **新建集群** 与 **已运行集群** 两种场景。

1. 新建集群
新建集群只需在 `firstEp` 节点执行 `taosk` 生成密钥，后续节点加入集群时会通过集群内部同步机制自动获取密钥，无需在每个节点重复执行。
2. 已运行集群
在已运行集群上启用加密，需要先在 `firstEp` 节点生成密钥，其他节点不会自动获取密钥，需手动分发：

- `master.bin`（`SVR_KEY` / `DB_KEY`）绑定机器码，不能直接复制，必须通过 `taosk --backup` + `taosk --restore` 在其他节点绑定其机器码后恢复，详见 [1.16 密钥文件与登录认证](#key-files-and-login-auth) 和 [1.6 密钥备份与恢复](#backup-and-restore-keys)。
- `derived.bin`（`CFG_KEY` / `META_KEY` / `DATA_KEY`）不绑定机器码，集群内各节点内容一致，可直接 `scp` 复制。

> 启用加密时应关闭各节点 `taosd`；
>
> 多节点集群环境下所有 dnode 必须使用一致的密钥，否则节点可能因校验失败而无法正常加入或启动。

### 1.8 更新密钥 {#update-keys}

仅 `SVR_KEY`、`DB_KEY` 可更新；`CFG_KEY` / `META_KEY` / `DATA_KEY` 生成后不可更改。

**离线更新（`taosk`）**：

```shell
systemctl stop taosd
taosk -c /etc/taos --update-svrkey new_svr_key --update-dbkey new_db_key
systemctl start taosd
```

**在线更新（SQL，需管理员权限）**：

```sql
ALTER SYSTEM SET SVR_KEY 'new_svr_key';
ALTER SYSTEM SET DB_KEY 'new_db_key';
```

:::note
`v3.4.1.17` 之前的版本使用在线方式（`ALTER SYSTEM SET`）修改 `SVR_KEY` / `DB_KEY` 仅影响 mnode leader，不会自动同步到其他节点；升级到更新版本后会自动同步。离线方式存在依赖机器码校验的失败风险，生产变更前务必先完成 [1.6 密钥备份与恢复](#backup-and-restore-keys)。
:::

### 1.9 密钥到期策略

```sql
ALTER SYSTEM SET KEY_EXPIRATION 90 DAYS STRATEGY 'ALARM';
```

当前策略选项：`ALARM`——到期时在日志中输出告警。

### 1.10 配置文件行为变更 {#config-file-behavior-changes}

启用配置加密（`CFG_KEY`）后：

1. **配置文件** `taos.cfg` **只在首次启动生效**：启动后修改 `taos.cfg` 不再生效。
2. **运行期修改需通过 SQL**：例如 `ALTER DNODE 1 'debugFlag' '143';`（需相应权限）。

可用 `taosk --view-config` / `--edit-file` 查看或修改已加密参数文件。

### 1.11 透明加密范围

| 范围   | 所需密钥       | 典型对象                                                                                  |
| ---- | ---------- | ------------------------------------------------------------------------------------- |
| 配置文件 | `CFG_KEY`  | `dnode.info` / `dnode.json`、`mnode.json`、`raft_*.json`、`vnodes.json` / `vnode.json` 等 |
| 元数据  | `META_KEY` | mnode SDB、snode checkpoint 等                                                          |
| 数据文件 | `DATA_KEY` | TSDB、WAL、STT、TDB / BSE 等索引文件                                                          |

已加密文件开头可含明文标识头 `tdEncrypt`，用于识别并避免重复加密。

#### 1.11.1 与 `encryptAlgorithm` / `encryptScope` 的关系

`taos.cfg` 中仍保留企业版参数 [encryptAlgorithm](../12-operations-and-tooling/03-components/01-taosd.md#encryptalgorithm)、[encryptScope](../12-operations-and-tooling/03-components/01-taosd.md#encryptscope)（`v3.3.0.0` 引入），用于声明算法与加密范围组合（如 `tsdb`、`vnode_wal`、`sdb`、`mnode_wal`、`all`）。`v3.4.2.0` 起 `encryptScope` 增加 `query_spill`，用于查询因内存不足而落盘的临时文件加密。

**v3.4+ 推荐以 `taosk` 分级密钥 + 库级 `ENCRYPT_ALGORITHM` 为主路径**；`encryptAlgorithm` / `encryptScope` 为兼容与范围声明参数，二者勿混为两套互不等价的“主流程”。自定义算法 so 路径见 [encryptExtDir](../12-operations-and-tooling/03-components/01-taosd.md#encryptextdir)。

### 1.12 版本兼容性 {#version-compatibility}

- 从不支持存储安全的版本（`v3.3` 之前版本）升级到支持版本，可正常运行。
- `v3.3` 版本如使用加密，升级到 `v3.4`，需要在启动前将 `DATA_KEY` 密码设置与之前密码相同。
- 历史版本加密数据库可通过指定 `DATA_KEY` 等方式兼容迁入（以实际升级说明为准）。
- 启用存储安全后，**不能回退**到不支持存储安全的历史版本。
- `v3.3` 时代的 `CREATE ENCRYPT_KEY` / `taosd -y` 等单密钥流程仅作兼容理解；新部署请使用 `taosk`。
- `v3.5.0.0` 起，节点每次启动都会与 dnode 1 同步密钥（见 [集群密钥启动同步](#key-sync-at-startup)）。滚动升级请先升级并重启 dnode 1；旧版本节点不认识新的同步消息，不会因此无法启动。

### 1.13 加密算法管理 {#encrypt-algorithm-management}

TDengine 企业版内置国密算法和国际标准算法，覆盖对称加密、摘要和非对称加密三类，并支持按需接入自定义算法。算法可以通过 taosExplorer 的可视化界面管理，也可以通过 SQL 管理。

#### 1.13.1 内置算法

| `id` | `algorithm_id` | 类型    | 遵循标准              | 密钥或摘要长度   | 主要用途                            |
| ---- | -------------- | ----- | ----------------- | --------- | ------------------------------- |
| 1    | `SM4-CBC`      | 对称加密  | GB/T 32907-2016   | 128 位密钥   | 数据库、配置文件、元数据和用户口令加密             |
| 2    | `AES-128-CBC`  | 对称加密  | FIPS 197          | 128 位密钥   | 数据库、配置文件和元数据加密                  |
| 7    | `AES-256-CBC`  | 对称加密  | FIPS 197          | 256 位密钥   | 数据库、配置文件和元数据加密                  |
| 3    | `SM3`          | 摘要    | GB/T 32905-2016   | 256 位摘要   | 加密文件完整性校验、国密 TLS                 |
| 4    | `SHA-256`      | 摘要    | FIPS 180-4        | 256 位摘要   | 加密文件完整性校验、TLS、SQL 函数 `SHA2()`   |
| 5    | `SM2`          | 非对称加密 | GB/T 32918-2016   | 256 位密钥   | 国密 TLS 证书、密钥备份文件加密              |
| 6    | `RSA`          | 非对称加密 | RFC 8017（PKCS #1） | 2048 位及以上 | TLS 证书、密钥备份文件加密                 |

说明：

- RSA 密钥长度小于 2048 位时拒绝使用。
- 内置算法由系统维护，不能修改或删除。

#### 1.13.2 算法用途与配置

| 用途           | 可选算法                                                  | 配置方式                                                                                                                              |
| ------------ | ----------------------------------------------------- | --------------------------------------------------------------------------------------------------------------------------------- |
| 时序数据加密       | `SM4-CBC`、`AES-128-CBC`，或对称类型的自定义算法                   | 建库时指定 `ENCRYPT_ALGORITHM`，见下文 [1.14 创建加密数据库](#create-encrypted-database)                                                          |
| 配置文件、元数据加密   | `sm4`、`aes`                                           | `taosk --set-cfg-algorithm`、`--set-meta-algorithm`，见 [1.4 生成密钥](#generate-keys)                                                   |
| 用户口令加密存储     | `SM4`                                                 | 生成 `DATA_KEY` 后自动启用，见下文 [1.15 加密用户密码](#encrypt-user-passwords)                                                                    |
| 传输加密         | SM2 证书配合 SM4 / SM3 套件；RSA / ECC 证书配合 AES / SHA-256 套件 | `taos.cfg` 中的 TLS 参数，见 [全链路传输安全 · 国密 TLS](./02-full-trace-transport.md#gm-tls)                                                    |
| SQL 中的加解密与摘要 | SM4、AES、SM3、SHA-2                                     | `SM4_ENCRYPT`、`SM4_DECRYPT`、`AES_ENCRYPT`、`AES_DECRYPT`、`SM3`、`SHA2` 函数，见 [内置函数](../05-tdengine-sql/04-data-query/03-function.md) |

#### 1.13.3 通过 taosExplorer 管理加密算法 {#encrypt-algorithm-explorer}

taosExplorer 提供 **加密算法** 管理页面，可在浏览器中查看全部算法，添加和删除自定义算法，无需编写 SQL。

**权限要求**

- 查看算法列表：`SYSINFO` 属性为 `1` 的用户。
- 添加、删除自定义算法：拥有 `SYSSEC` 角色的用户；未启用三权分立时为 `root`。

**查看算法**

1. 登录 taosExplorer，在左侧菜单中选择 **系统管理** &gt; **安全** &gt; **加密算法**。
2. 页面以列表展示全部算法，列包括 **ID**、**算法标识**、**名称**、**类型**、**来源**、**OpenSSL 名称**、**描述** 和 **引用数**。**引用数** 表示当前使用该算法的数据库数量。
3. 可以按 **类型**（对称加密、摘要、非对称加密）和 **来源**（内置、自定义）筛选，也可以在搜索框中按算法标识或名称搜索。
4. 点击算法所在行，右侧显示算法详情，包括引用该算法的数据库列表。

**添加自定义算法**

1. 先将实现自定义算法的 OpenSSL provider 动态库放到 [`encryptExtDir`](../12-operations-and-tooling/03-components/01-taosd.md#encryptextdir) 指定的路径，并在所有 dnode 上重启 `taosd` 使其加载，详见下文 [1.13.5 接入自定义算法](#integrating-custom-algorithms)。
2. 在 **加密算法** 页面点击 **+ 添加算法**，按以下字段填写表单。

| 表单项        | 是否必填 | 说明                                | 对应 SQL 子句                  |
| ---------- | ---- | --------------------------------- | -------------------------- |
| 算法标识       | 是    | 全局唯一，建库时在 `ENCRYPT_ALGORITHM` 中使用 | `CREATE ENCRYPT_ALGR 'id'` |
| 名称         | 是    | 算法名称                              | `ALGR_NAME`                |
| 类型         | 是    | 对称加密（CBC 模式）、摘要或非对称加密             | `ALGR_TYPE`                |
| OpenSSL 名称 | 是    | provider 中注册的算法名                  | `OSSL_ALGR_NAME`           |
| 描述         | 否    | 便于识别的说明                           | `DESC`                     |

3. 点击 **检测**，taosExplorer 在各 dnode 上检查 provider 是否已加载、能否按 **OpenSSL 名称** 找到该算法，并对类型为对称加密的算法做一次加解密自检。全部 dnode 检测通过后，**提交** 按钮才可用。
4. 点击 **提交**，算法出现在列表中，**来源** 为 **自定义**，即可在建库时使用。

**删除自定义算法**

在列表中找到该算法，点击 **删除** 并确认。**引用数** 大于 0 时不能删除，页面会列出引用该算法的数据库，需先删除这些数据库。内置算法不显示 **删除** 按钮。

添加和删除操作会写入审计日志，操作名分别为 `createEncryptAlgr` 和 `dropEncryptAlgr`，见 [审计与合规](./07-audit-and-compliance.md)。

#### 1.13.4 通过 SQL 管理加密算法

查看内置与自定义算法：

```sql
SHOW ENCRYPT_ALGORITHMS;
-- 更完整字段见 information_schema.ins_encrypt_algorithms
```

示例输出：

```text
id | algorithm_id | name    | desc                     | type                        | source   | ossl_algr_name |
===================================================================================================================
1  | SM4-CBC      | SM4     | SM4 symmetric encryption | Symmetric Ciphers CBC mode  | build-in | SM4-CBC:SM4    |
2  | AES-128-CBC  | AES     | AES symmetric encryption | Symmetric Ciphers CBC mode  | build-in | AES-128-CBC    |
3  | SM3          | SM3     | SM3 digests              | Digests                     | build-in | SM3            |
4  | SHA-256      | SHA-256 | SHA2 digests             | Digests                     | build-in | SHA-256        |
5  | SM2          | SM2     | SM2 Asymmetric Cipher    | Asymmetric Ciphers          | build-in | SM2            |
6  | RSA          | RSA     | RSA Asymmetric Cipher    | Asymmetric Ciphers          | build-in | RSA            |
```

| 字段               | 说明                                                      |
| ---------------- | ------------------------------------------------------- |
| `id`             | 数字标识；内置从 1 起，自定义从 101 起                                 |
| `algorithm_id`   | 全局唯一标识（建库时使用）                                           |
| `name` / `desc`  | 名称与描述                                                   |
| `type`           | 如 Symmetric Ciphers CBC mode、Asymmetric Ciphers、Digests |
| `source`         | `built-in` / `customized`（界面也可能显示 `build-in`，以查询结果为准）   |
| `ossl_algr_name` | OpenSSL / 自定义 provider 中的名称                             |

只查看某一类算法：

```sql
SELECT algorithm_id, name, `desc` FROM information_schema.ins_encrypt_algorithms
WHERE type = 'Digests';
```

添加自定义算法：

```sql
CREATE ENCRYPT_ALGR 'vigenere' ALGR_NAME 'vigenere' DESC 'my custom algr'
  ALGR_TYPE 'Symmetric_Ciphers_CBC_mode' OSSL_ALGR_NAME 'vigenere';
```

`ALGR_TYPE` 的取值为 `Symmetric_Ciphers_CBC_mode`、`Digests` 或 `Asymmetric_Ciphers`。目前只有对称类型的自定义算法可以用于 `ENCRYPT_ALGORITHM` 建库。

删除自定义算法（须先无引用，例如已 `DROP` 使用该算法的数据库）：

```sql
DROP ENCRYPT_ALGR 'vigenere';
```

内置算法不允许删除。

#### 1.13.5 接入自定义算法 {#integrating-custom-algorithms}

自定义算法需按 OpenSSL provider 接口实现动态库（Linux 上为 `.so`，Windows 上为 `.dll`），由 `taosd` 启动时加载。完整流程如下：

1. 按 OpenSSL provider 接口实现算法，参考 [OpenSSL provider](https://docs.openssl.org/master/man7/provider/)、[OSSL_PROVIDER-default](https://docs.openssl.org/master/man7/OSSL_PROVIDER-default/)。同一个动态库可以包含多个算法，各算法通过 `OSSL_ALGR_NAME` 区分。
2. 将动态库复制到集群中所有 dnode 的同一路径下，并在每个 dnode 的 `taos.cfg` 中用 [`encryptExtDir`](../12-operations-and-tooling/03-components/01-taosd.md#encryptextdir) 指定该路径（当前仅支持加载单个文件）。
3. 逐个重启 `taosd`，使其加载动态库。
4. 通过 taosExplorer 或 `CREATE ENCRYPT_ALGR` 登记算法。
5. 用该算法建库，写入并查询少量数据，确认加解密正常。

:::warning
使用自定义算法加密的数据库，在所有 dnode 上都依赖该动态库。删除、替换动态库或修改 `encryptExtDir` 前，须先确认没有数据库引用该算法，否则 `taosd` 无法读取这些数据库的数据。
:::

### 1.14 创建加密数据库 {#create-encrypted-database}

```sql
CREATE DATABASE [IF NOT EXISTS] db_name [database_options]

database_option: {
  ENCRYPT_ALGORITHM {'none' | 'SM4-CBC' | 'AES-128-CBC' | ...}
}
```

- `ENCRYPT_ALGORITHM`：默认 `none`。加密时须使用 `SHOW ENCRYPT_ALGORITHMS` 中类型为 Symmetric Ciphers CBC mode 的 `algorithm_id`。完整 DDL 见 [数据库](../05-tdengine-sql/02-ddl/01-database.md)。
- **创建后不可修改** 加密算法。
- 创建加密库前须已通过 `taosk --encrypt-data` 生成 `DATA_KEY`。

```sql
CREATE DATABASE db1 ENCRYPT_ALGORITHM 'SM4-CBC';
CREATE DATABASE db2 ENCRYPT_ALGORITHM 'AES-128-CBC';
CREATE DATABASE db3;   -- 不加密
```

查看库级配置：

```sql
SELECT name, `encrypt_algorithm` FROM information_schema.ins_databases;
```

展示值可能因版本显示为 `SM4-CBC`、`sm4` 等形式，以实际查询为准。

### 1.15 加密用户密码 {#encrypt-user-passwords}

用户口令默认先经摘要（如 MD5 / 与 SCRAM 相关的哈希流程）写入元数据。当集群已加载 **`DATA_KEY`**（`taosk --encrypt-data`，或兼容路径下等价的数据加密密钥）时，服务端在落盘前会对口令摘要再做 **SM4** 保护，并写入盐值；校验登录时在 `DATA_KEY` 可用且该用户口令已标记为加密存储的前提下再解密比对。这样可降低元数据文件泄露时直接还原口令材料的风险。

启用要点：

1. 先按上文完成密钥生成，确保 `DATA_KEY` 已存在并可被 `taosd` 加载（可用 `SHOW ENCRYPT_STATUS` / `ins_encrypt_status` 确认 `data` 范围为 `enabled`）。
2. 之后新建用户或修改密码时，新口令会按加密存储路径落盘；已存在、未加密存储的旧用户口令不会自动回填，需改密或重建用户后才会带上落盘加密。
3. `encryptPassAlgorithm`：`taos.cfg` / [taosd](../12-operations-and-tooling/03-components/01-taosd.md#encryptpassalgorithm) 仍可能列出该参数（`v3.3.7.0` 引入，取值如 `sm4`），属早期“口令落盘加密开关 + 单密钥”文档口径。`v3.4+` 新部署以是否已生成并加载 `DATA_KEY` 为准；勿再把它与 `taosk` 分级密钥理解成两套互不等价、必须同时配置的主流程。升级环境若仍依赖旧参数与 `CREATE ENCRYPT_KEY`，以实际与发行说明为准。

### 1.16 密钥文件与登录认证 {#key-files-and-login-auth}

`DATA_KEY` 不仅用于数据文件加密，还 **直接参与用户口令的二次加密**。taosd 启动时从 `derived.bin` 加载 `DATA_KEY`；mnode 创建或修改用户密码时，若 `DATA_KEY` 非空，会对密码摘要再做 SM4 保护后落盘。因此：

- 加密期间创建或修改过密码的用户，其口令以“经 `DATA_KEY` 二次加密”的形态存储。
- 若删除 / 丢失 `master.bin` + `derived.bin`，重启后 `DATA_KEY` 为空，登录比对时不再对输入做二次加密，与存储的加密口令不匹配，导致 **Authentication failure**。
- **影响范围**：加密配置之前创建且从未修改过密码的用户不受影响；其余用户在恢复密钥前均无法登录。即便集群中没有任何加密数据库，此问题依然存在。

**恢复方法**：从备份恢复密钥文件；`derived.bin` 不绑定机器码，可直接从集群其他节点复制（覆盖 `CFG_KEY` / `META_KEY` / `DATA_KEY` 全部工作密钥）；若当初 `DATA_KEY` 等均通过 `taosk` 显式指定且未启用 config/metadata 加密，才可用相同 key 重新生成。DBA 与运维人员务必在启用加密后立即备份密钥。

### 1.17 集群密钥启动同步 {#key-sync-at-startup}

`v3.5.0.0` 起，企业版 `taosk` 节点每次启动都会在打开 mnode、vnode 等模块之前，与集群同步一次密钥。此前只比较 `keyVersion`，各节点分别执行 `taosk` 生成密钥时版本号可能相同而密钥内容不同，集群会长期处于密钥不一致状态。

- **权威源固定为 dnode 1**（`firstEp` 所在节点），不随 mnode leader 变化。
- **按指纹判断一致**：对 `SVR_KEY`、`DB_KEY`、`CFG_KEY`、`META_KEY`、`DATA_KEY`、算法类型和 `keyVersion` 计算 SHA-256 摘要，启动时比较摘要而不是版本号。日志中只打印指纹前 8 位十六进制，不输出密钥内容。
- **confirmed 标记**：同步成功（或本节点就是权威源）后，在本节点写入 `<dataDir>/dnode/config/keysync.confirmed`，记录已确认的指纹。只有持有该标记、且标记指纹与当前密钥一致的节点，才能作为其他节点的密钥来源。

启动时的行为：

| 本地情况 | 行为 |
| --- | --- |
| 没有加载到密钥 | 跳过启动同步，仍由后台线程从集群获取密钥 |
| 本节点是权威源（dnode 1） | 写入 confirmed 标记，继续启动 |
| 与权威源的指纹一致 | 写入 confirmed 标记，继续启动 |
| 与权威源的指纹不一致 | 备份本地密钥文件后，用权威源的密钥覆盖，写入标记，继续启动（已有 `key_verify.dat` 的节点见下方说明） |
| 权威源不可达，有标记且与本地指纹一致 | 用本地密钥继续启动，输出 WARN |
| 权威源不可达，没有标记 | 按 `keySyncStartupTimeout` 重试（默认 120 秒），超时后以 `TSDB_CODE_DNODE_KEY_SYNC_TIMEOUT` 退出 |
| 权威源不可达，有标记但与本地指纹不一致 | 视为密钥文件被替换，以 `TSDB_CODE_DNODE_KEY_FILE_TAMPERED` 退出 |

运行期间每 30 秒比对一次指纹。发现不一致时只输出告警（`local encryption keys differ from the cluster keys`），不会在线替换正在使用的密钥；此时需要重启该节点才会重新执行启动同步。

:::warning
当前版本覆盖密钥时不会同步更新 `key_verify.dat`。如果该节点此前启动过（`key_verify.dat` 已存在），覆盖后的启动校验会用新密钥去校验旧密钥生成的指纹，以 `TSDB_CODE_DNODE_INVALID_ENCRYPTKEY` 退出，节点无法继续启动。此时请确认已接受覆盖带来的数据风险（见下文），删除 `<dataDir>/dnode/config/key_verify.dat` 后重启，`taosd` 会按新密钥重建该文件。
:::

#### 覆盖后的数据风险与恢复

如果本节点已经用旧密钥写入过加密数据（`sdb.data`、WAL、时序数据文件、配置文件），密钥被覆盖后这些文件无法用新密钥解密，原有数据不可读。因此覆盖前会先把密钥文件备份为：

```text
<dataDir>/dnode/config/master.bin.bak.<yyyyMMddHHmmss>
<dataDir>/dnode/config/derived.bin.bak.<yyyyMMddHHmmss>
```

备份保留 `keySyncBackupKeep` 份（默认 5），超出后删除最早的一份。备份文件的权限会被设置为 `0600`。

需要回到覆盖前的密钥状态时：

1. 停止 `taosd`。
2. 把对应时间戳的 `master.bin.bak.*`、`derived.bin.bak.*` 复制回 `master.bin`、`derived.bin`。
3. 删除 `<dataDir>/dnode/config/keysync.confirmed`，否则启动时会因本地指纹与标记不一致而拒绝启动。
4. 启动 `taosd`。注意：如果权威源仍持有覆盖后的新密钥，本节点下次启动会被再次覆盖。要让整个集群回到旧密钥，需要在所有节点上同时还原备份，或把 `firstEp` 指向持有该密钥的节点。

:::note
从备份恢复旧密钥后，如果启动时密钥校验失败（如返回 `TSDB_CODE_DNODE_INVALID_ENCRYPTKEY`，或 `key_verify.dat` 仍由覆盖前的旧密钥加密），请一并删除 `<dataDir>/dnode/config/key_verify.dat` 再重启，让 `taosd` 在启动校验通过后按当前密钥重建该文件。`key_verify.dat` 不含密钥本身，删除不会导致密钥丢失。
:::

#### 运维建议

- **新建集群**：只在 dnode 1 执行 `taosk` 生成密钥，其他节点启动时自动从权威源获取，无需单独生成。
- **滚动升级**：先升级并重启 dnode 1，再升级其他节点。旧版本节点不认识新的启动同步消息，未确认的节点会保留本地密钥继续启动并输出 WARN。
- **行为变化**：此前允许各节点分别执行 `taosk` 生成密钥，现在启动时会统一为权威源的密钥，旧密钥保留在备份文件中。这也是修复密钥不一致问题的必要行为。
- **排查**：查看启动日志中的指纹前缀即可判断节点之间密钥是否一致，不需要导出密钥。日志关键字：`key sync`、`fingerprint`、`confirmed`。

## 2. 安全删除 {#安全删除}

数据库选项 `SECURE_DELETE`（取值 `0` / `1`，默认 `0`）控制删除路径是否在写入删除标记之外，对落盘数据块做物理覆写。DDL 语法见 [数据库 · SECURE_DELETE](../05-tdengine-sql/02-ddl/01-database.md#secure_delete)；单次删除也可在语句末尾加 `SECURE_DELETE` 关键字，见 [数据删除](../05-tdengine-sql/03-data-write/02-delete.md)。表 / 超级表也可设置同名选项（与库级、语句级按位或合并生效）。

- **关闭（`0`）**：仅写入删除标记；查询不再返回已删数据，但对应文件块在后续压缩/回收前仍可能残留在磁盘上。
- **开启（`1`）**：在删除标记之外，对 `DATA` / `STT` 等落盘文件中命中 `(表, 时间区间)` 的数据块执行文件级覆写（secure erase），降低通过文件系统直接读取已删内容的风险。

行为要点：

- 生效条件为库级 `SECURE_DELETE=1`、表/超级表元数据中的安全删除标志，或语句级 `DELETE ... SECURE_DELETE` 三者之一（实现上按位或合并）。
- 物理覆写在删除标记写入之后执行；覆写失败会记服务端日志，查询语义仍以删除标记为准（已删数据不会因覆写失败而重新可见）。
- 当前实现面向新版 TSDB 文件格式；旧格式文件会跳过文件级覆写，依赖后续压缩等路径回收。
- 多副本场景下，文件级覆写在 Raft Leader 上执行；Follower 通过 WAL 重放逻辑删除，不会自动复现同一套物理覆写操作。
- WAL 中仍可能保留删除前的原始写入记录，直至检查点后的 WAL 裁剪；OS 页缓存、SSD 磨损均衡等也可能使物理介质上短期仍可见旧内容。本能力不是硬件级 Secure Erase / Sanitize，也不等同于“静态加密 + 销毁密钥”。
- 开启后删除路径 I/O 与耗时会增加，请按业务对残留数据清除的要求与性能开销权衡。
- 与 TDE 互补：TDE 降低静态文件被直接解读的风险；安全删除侧重删除后对残留块的覆写。
- 全局参数 `secureEraseMode`（默认 `0`）控制整块可直接覆写时的填充方式：`0` 为零填充，`1` 为随机字节；部分重叠块为保证就地写回始终零填充。详见 [taosd · secureEraseMode](../12-operations-and-tooling/03-components/01-taosd.md#secureerasemode)。

示例：

```sql
-- 库级
CREATE DATABASE db SECURE_DELETE 1;
ALTER DATABASE db SECURE_DELETE 1;

-- 超级表 / 表级（与库级、语句级按位或）
CREATE STABLE meters (
  ts TIMESTAMP, current FLOAT, voltage INT
) TAGS (location VARCHAR(64)) SECURE_DELETE 1;
ALTER STABLE meters SECURE_DELETE 1;

-- 语句级
DELETE FROM meters WHERE ts < '2021-10-01 10:40:00.100' SECURE_DELETE;
```

## 3. 运维操作与常见问题

### 3.1 机器码变更 {#machine-code-change}

机器码与硬件强绑定，是数据库加密的 **核心约束**。当服务器配置变更或维修导致硬件变化时，机器码随之变化，密钥立即失效。

因此硬件变更前需先备份密钥（与机器码解绑），完成变更后再恢复密钥，流程如下。

:::warning
**强烈建议生成密钥后立即备份。**
:::

```shell
# 1. 备份密钥（与机器码解绑）
# 备份（须提供正确 SVR_KEY 密码进行校验）
taosk -c /etc/taos --backup --svr-key SVR_KEY
# 生成于 {dataDir}/dnode/config/master.bin.backup.{timestamp}

# 2. 关闭数据库
stop-all.sh

# 3. 服务器硬件变更

# 4. 恢复密钥
# 恢复（须提供正确 SVR_KEY 密码进行校验）
taosk -c /etc/taos \
  --restore \
  --machine-code /path/to/backup_file \
  --svr-key SVR_KEY

# 5. 启动数据库
start-all.sh -S
```

### 3.2 密码遗失后重置密钥 {#reset-keys}

如果密钥的密码遗失（仅 `SVR_KEY` 和 `DB_KEY` 可以后期修改，其他三个 KEY 均无法修改，详见 [1.8 更新密钥](#update-keys)），数据库将运行在高风险下：

1. 如启用了配置文件加密或元数据加密，且对应的密钥 `CFG_KEY`、`META_KEY` 失效（存于 `derived.bin` 文件），则 `taosd` 无法启动、文件无法访问、无法恢复。
2. 如仅启用了数据文件加密，且对应的密钥 `DATA_KEY` 失效（存于 `derived.bin` 文件），则 `taosd` 可以启动、已加密库无法访问、用户无法登录。

此时应对数据库紧急重置密钥。仅在数据库可正常访问时，方可执行以下重置流程。

#### 3.2.1 仅启用数据文件加密

以下操作适用于仅启用数据文件加密，且数据库可正常访问场景。

```shell
# 0. 备份加密数据库
使用 taosdump 或 taosx 备份加密数据库

# 1. 删除加密数据库
taos> drop database DBNAME;

# 2. 关闭数据库
systemctl stop taosd

# 3. 在 /etc/taos/taos.cfg 中临时加入免密登录配置（在步骤 6 启动前生效）
#    在 taos.cfg 末尾追加一行：skipGrant 1
#    ⚠️ 风险提示：skipGrant 开启期间，任何人可凭任意用户名免密连接，
#    务必仅在隔离的维护窗口内使用，重置完密码后立即关闭（见步骤 8）。

# 4. 删除旧密钥文件和指纹
rm ${dataDir}/dnode/config/*.bin
rm ${dataDir}/dnode/config/key_verify.dat

# 5. 重置 / 重新生成密钥
taosk -c /etc/taos \
  --encrypt-server td_TaosData2026# \
  --encrypt-database td_TaosData2026# \
  --encrypt-data td_TaosData2026#

# 6. 启动数据库（此时 skipGrant 生效）
systemctl start taosd

# 7. 重置所有用户密码
alter user USERNAME pass 'New_Password';

# 8. 关闭免密登录：删除 taos.cfg 中的 skipGrant 1 行

# 9. 重启数据库
systemctl stop taosd
systemctl start taosd

# 10. 导入之前备份的数据库
```

#### 3.2.2 启用配置文件加密或元数据加密

以下操作适用于启用配置文件加密或元数据加密，且数据库可正常访问场景。

```shell
# 0. 备份数据库
使用 taosdump 或 taosx 备份数据库

# 1. 关闭数据库
systemctl stop taosd

# 2. 重建集群

# 3. 重置 / 重新生成密钥
taosk -c /etc/taos \
  --encrypt-server td_TaosData2026# \
  --encrypt-database td_TaosData2026# \
  --encrypt-data td_TaosData2026#

# 4. 启动数据库
systemctl start taosd

# 5. 导入之前备份的数据库
```

### 3.3 常见运维问题 FAQ

- **加密数据库能否降级为非加密？** 不支持。一旦启用加密无法后期变更。如需取消加密，需创建新集群迁移数据。
- **集群环境密钥不一致怎么办？** 所有 dnode 必须使用相同的密钥文件。从正确节点复制 `derived.bin`（不绑定机器码），`master.bin` 通过 `taosk --backup` / `--restore` 绑定各节点机器码后分发，并重启 `taosd`。
- **`master.bin` 和 `derived.bin` 有什么区别？** `master.bin`（`SVR_KEY`、`DB_KEY`）绑定机器码，可通过 SQL / `taosk` 更新，经 backup/restore 恢复；`derived.bin`（`CFG_KEY`、`META_KEY`、`DATA_KEY`）不绑定机器码，生成后不可更改。`CFG_KEY` / `META_KEY` / `DATA_KEY` 均为随机生成，**不可派生重建**，丢失只能靠备份或复制 `derived.bin`；`DATA_KEY` 若当初通过 `taosk --encrypt-data` 显式指定，才可用相同 key 重新生成。
- **修改 `SVR_KEY` / `DB_KEY` 后派生密钥会丢失吗？** 不会。系统会先解密再以新密钥重新加密，三个派生密钥的明文值保持不变；`derived.bin` 与 `DB_KEY` 不绑定机器码，内容随 `DB_KEY` 变更重写（密文随 `DB_KEY` 更新）。修改 `SVR_KEY` 时 `DB_KEY` 不变，`derived.bin` 仅重写、密文内容不变。
- **删除密钥文件后为何全部用户无法登录？** 因 `DATA_KEY` 参与用户口令二次加密，详见 [1.16 密钥文件与登录认证](#key-files-and-login-auth)，从备份恢复密钥文件，或直接复制其他节点的 `derived.bin`（不绑定机器码）即可。
- **加密影响性能吗？** 对称加密（如 SM4）会引入少量 CPU 开销（约 5%–15%），对 I/O 密集型场景影响较小；建议在测试环境验证后上线。

### 3.4 运维检查清单

| 项目   | 建议                                                                      |
| ---- | ----------------------------------------------------------------------- |
| 密钥备份 | 每次变更（升配 / 扩容 / 升级 / 更换硬件）前必须备份，备份存储到异地 / 安全存储                           |
| 密钥保管 | 密钥与数据分开存储，禁止将密钥文件提交到版本库                                                 |
| 定期轮换 | 根据安全策略定期更换密钥（`ALTER SYSTEM SET SVR_KEY` / `DB_KEY`）                     |
| 加密状态 | 定期用 `SHOW ENCRYPT_STATUS` 与 `ins_databases.encrypt_algorithm` 核对加密范围与算法 |
| 密钥文件 | 检查 `{dataDir}/dnode/config/*.bin` 及 `master.bin.backup.*` 是否存在、权限正确     |
| 传输加密 | 生产环境启用 TLS（见 [全链路传输安全](./02-full-trace-transport.md)）                   |
| 访问控制 | 配合 RBAC 权限管理，限制加密库访问权限                                                  |
| 审计日志 | 启用审计功能，保留期按合规要求（见 [审计与合规](./07-audit-and-compliance.md)）                |
| 进程权限 | `taosd` 进程使用非 root 用户运行（见 [安全加固建议](./08-security-hardening.md)）         |

## 4. 相关查阅

| 主题           | 文档                                                                                                                                                            |
| ------------ | ------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| IP 白名单 / 黑名单 | [用户管理 · IP 白名单与黑名单](../05-tdengine-sql/07-user-and-privilege/01-user.md#ip-白名单与黑名单)；全链路说明见 [全链路认证 · IP 访问控制](./01-full-trace-auth.md#ip-访问控制)                 |
| 库 / 表 DDL    | [数据库](../05-tdengine-sql/02-ddl/01-database.md)、[数据删除](../05-tdengine-sql/03-data-write/02-delete.md)                                                         |
| SHOW / 系统表   | [SHOW](../05-tdengine-sql/09-system-info/03-show.md)、[元数据表](../05-tdengine-sql/09-system-info/01-meta.md)                                                     |
| taosd 加密相关参数 | [taosd](../12-operations-and-tooling/03-components/01-taosd.md)（`encryptAlgorithm`、`encryptScope`、`encryptExtDir`、`encryptPassAlgorithm`、`secureEraseMode` 等） |
| 国密 TLS 传输    | [全链路传输安全 · 国密 TLS](./02-full-trace-transport.md#gm-tls)                                                                                                       |
| 全链路中的落盘可靠    | [全链路高可靠 · TDE](./03-full-trace-reliability.md)                                                                                                                |
| 加固清单         | [安全加固建议](./08-security-hardening.md)                                                                                                                          |
