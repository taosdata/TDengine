---
slug: /data-ingest-and-delivery/deployment-and-security/hardening-checklist/
title: "Security hardening checklist"
description: "Security hardening checklist"
sidebar_label: Security hardening
---

# Security hardening checklist {#security-hardening-checklist}

:::info

After deployment or changes to networks, certificates, accounts, or versions, use this checklist to review access scope, authorization, sensitive files, and recovery readiness. Verify every item in practice. When a risk is found, establish a rollback path before remediation in an approved window.

:::

Where to operate: deployment inventories, network policies, service configuration, file permissions, and task verification records.

The operations owner must check each item below and retain the checked object, actual values, verification results, and responsible person.

| Scope | Check | Pass condition and failure handling |
| --- | --- | --- |
| Network exposure | Compare with the [Port matrix](01-preflight-and-installation.md#check-ports-by-connection-direction) and test from both allowed and disallowed sources | Open only required directions; do not expose agent source ports and loopback IPC as public listeners; assess the impact before narrowing excessive exposure |
| HTTP and gRPC | Check listening addresses, TLS, caller names, and certificate chains | Management and data connections are encrypted and trusted as required by deployment; disabling certificate validation does not pass |
| Identity authorization | Check management, source, target, agent, and service accounts against [Identities, permissions, and least privilege](05-identity-and-privileges.md) | Required operations are allowed and unauthorized operations rejected; do not use administrator accounts for everything |
| Configuration and secrets | Check ACLs for TOML, task exports, Tokens, keytabs, private keys, and identity migration files | Only required services and authorized personnel can read them; secrets are not in public scripts, tickets, or ordinary shared drives |
| Data files | Check retention and cleanup responsibilities for caches, archives, raw-data retention, backups, and copies | No pending data or backup chain has been deleted accidentally; copying and storage of sensitive data meet requirements |
| Keys and versions | When Xnode DSN protection is enabled, check platform, shared keys, every instance's version, and restart results | Verify Linux and Windows Enterprise under a unified plan; do not enable in Windows Community; output redaction does not replace encryption at rest |
| Monitoring and logs | Query recent samples using [Logs and performance](../08-operations/03-logs-and-performance.md), and check disks, log levels, and expiration alerts | New samples from the correct instance are queryable; interfaces and monitoring databases are not open to unrelated sources |
| Multiple nodes | Check consistency of candidate nodes, agent endpoints, files, and certificates | Do not infer that state has been copied from automatic scheduling; the post-takeover data window can be verified |
| Recovery readiness | Review backup points, complete chains, target permissions, and the latest drill results | Business data can be restored and checked, rather than merely having a healthy backup task |
| Diagnostic delivery | Check diagnostic package contents, redaction, and transfer channels | Necessary evidence is complete and contains no passwords, Tokens, private keys, or unrelated raw business data |

Authorized accounts can use `stat` and `namei -l` on Linux to check files and parent directory permissions, or `Get-Acl -LiteralPath '<actual file path>'` on Windows to check ACLs. Read-only checks do not require permission changes. If a discrepancy is found, check the service identity and dependencies before following the change procedure. Do not recursively change the entire installation directory directly.

:::tip

When a risk is found, record affected objects, proposed changes, the rollback path, and verification samples, then remediate in an approved window. Afterward, check connections, authorization, task data, and the interruption window together. Do not create undocumented data gaps to satisfy the security checklist. See [Secure deployment and hardening](../../11-security-guide/08-security-hardening.md) for complete product security guidance.

:::
