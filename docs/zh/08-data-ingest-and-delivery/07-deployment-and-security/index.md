---
slug: /data-ingest-and-delivery/deployment-and-security/
title: "部署与安全"
description: "部署与安全"
sidebar_label: 部署安全
---

# 部署与安全 {#部署与安全}

:::info

本章介绍在目标主机上手动安装、配置和验收 taosX 的流程，不是通过 Apex 安装工具完成的自动安装流程。内容按部署顺序组织：安装检查、节点注册、代理部署、多节点接管，再到身份、TLS 和许可，最后通过安全加固清单复查。部署阶段阅读前四页；账户、TLS 和许可问题查看中间三页；维护与升级另见运维章节。

:::

操作入口：部署主机的服务及配置管理；taosExplorer 的任务管理和“数据浏览器”；需要命令行时使用连接管理集群的 taos CLI。

- [安装与部署前检查](01-preflight-and-installation.md)
- [Xnode 注册与维护](02-xnode-registration.md)
- [Agent 部署与维护](03-agent-deployment.md)
- [多节点接管与维护](04-multi-node-maintenance.md)
- [身份、权限与最小权限](05-identity-and-privileges.md)
- [TLS、DSN 与敏感文件](06-tls-and-secrets.md)
- [许可与版本](07-license-and-version.md)
- [安全加固清单](08-hardening-checklist.md)

关系图和直连、代理、CLI 的区别见 [架构与运行位置](../01-overview/02-architecture.md)。维护已有任务时，操作步骤和验收要求见 [日常操作](../08-operations/01-daily-operations.md) 与 [升级、回退与验收](../08-operations/08-upgrade-and-rollback.md)。
