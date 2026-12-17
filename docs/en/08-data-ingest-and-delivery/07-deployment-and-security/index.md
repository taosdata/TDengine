---
slug: /data-ingest-and-delivery/deployment-and-security/
title: "Deployment and security"
description: "Deployment and security"
sidebar_label: Deployment and security
---

# Deployment and security {#deployment-and-security}

:::info

This chapter describes manually installing, configuring, and verifying taosX on target hosts, not automatic installation through the Apex installer. It follows deployment order: installation checks, node registration, agent deployment, multi-node takeover, then identities, TLS, and licensing, followed by a security hardening checklist. Read the first four pages during deployment, and the next three for account, TLS, and license issues. Maintenance and upgrades are covered in the operations chapter.

:::

Where to operate: service and configuration management on deployment hosts; task management and the Data Browser in taosExplorer; for command-line access, use the taos CLI connected to the management cluster.

- [Installation and pre-deployment checks](01-preflight-and-installation.md)
- [Xnode registration and maintenance](02-xnode-registration.md)
- [Agent deployment and maintenance](03-agent-deployment.md)
- [Multi-node takeover and maintenance](04-multi-node-maintenance.md)
- [Identities, permissions, and least privilege](05-identity-and-privileges.md)
- [TLS, DSNs, and sensitive files](06-tls-and-secrets.md)
- [Licensing and versions](07-license-and-version.md)
- [Security hardening checklist](08-hardening-checklist.md)

See [Architecture and execution locations](../01-overview/02-architecture.md) for the relationship diagram and the differences between direct, agent, and CLI operation. For procedures and verification requirements when maintaining existing tasks, see [Daily operations](../08-operations/01-daily-operations.md) and [Upgrade, rollback, and verification](../08-operations/08-upgrade-and-rollback.md).
