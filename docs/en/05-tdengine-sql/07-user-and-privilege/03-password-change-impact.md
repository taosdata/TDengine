---
title: Password Change Impact and Remediation
sidebar_label: Password Change Impact and Remediation
description: Components, tasks, and external systems that keep using the old password after a database user password change, and how to update the XNode credential
---

After a database user password is changed (`ALTER USER ... PASS`), the server detects and closes connections
created with the **old password** on heartbeat; subsequent requests fail with an authentication error
(`0x80000357`). The connection performing the change and **token connections** are not affected.

Other components, tasks, and external systems usually still keep the old password and must be updated
manually. If they are not updated, monitoring, data synchronization, or external integrations stop working,
sometimes without a visible error.

## Impact

| Location | Symptom after the password change | Action |
|----------|-----------------------------------|--------|
| Explorer and other client sessions | Sessions using the old password are closed; queries fail with authentication errors | Sign in again; update other clients and reconnect |
| taosKeeper | In password mode, `log.*` tables stop updating and the Explorer monitoring page shows components as offline or without data. A valid token continues to work | In password mode, update the password taosKeeper uses and restart the service |
| XNode (`xnoded` daemon) | Fails to connect to `taosd` with the old credential; `SHOW XNODES` shows offline and tasks cannot run | Update the daemon credential with `ALTER XNODE SET` |
| Existing XNode tasks | Data in/out, backup/restore, and active-active replication tasks keep the old password in their DSNs and fail | Check and explicitly update saved source and target credentials; preserve active-active tasks and synchronization parameters |
| External systems | Grafana/TDinsight, Telegraf, applications, connectors, BI tools, and scripts cannot connect | Update their connection strings or secrets |
| Tokens | Not affected by a password change | Rotate or revoke them separately if needed |

> taosKeeper uses `root` / `taosdata` by default. Changing the `root` password is the easiest case to miss.

## Steps

### 1. Sign in again

- Sign in to Explorer with the new password. Sessions created before the change are closed by the server,
  and the old credential cached in the browser becomes invalid.
- Update the password in other applications and scripts, then reconnect.
- Requests over old-password connections fail with `0x80000357`; this is expected.

### 2. Update taosKeeper

taosKeeper can continue reading and writing after a password change when its token is valid and the token owner remains enabled and has the required privileges. To rotate a token, configure the new token, restart taosKeeper, and verify that monitoring data continues to arrive before revoking the old token.

In password mode, update the password that taosKeeper uses. The default configuration file is `/etc/taos/taoskeeper.toml`.

```toml
[tdengine]
host = "127.0.0.1"
port = 6041
username = "root"
password = "<new_password>"
```

If the password comes from `TAOS_KEEPER_TDENGINE_PASSWORD` or `--tdengine.password`, update that setting. Then restart taosKeeper with `systemctl restart taoskeeper` or restart the corresponding container.

When no request token is supplied, audit reports sent through taosKeeper use the same global credential. A request token can be supplied for the audit target database.

### 3. Update the XNode credential

The XNode credential is **cluster-wide**. It is used by the `xnoded` daemon to connect to `taosd`, and it is
not stored per XNode endpoint. After changing the database password, run:

```sql
-- User/password mode (replace <user> and <new_password>)
ALTER XNODE SET USER <user> PASS '<new_password>';

-- Or token mode
ALTER XNODE SET TOKEN '<token>';
```

Notes:

- `ALTER XNODE SET` updates the daemon credential and restarts `xnoded`, briefly interrupting XNode tasks.
  Do not run it repeatedly in a short period.
- `USER ... PASS ...` or `TOKEN ...` in `CREATE XNODE` only take effect when the cluster has no XNode
  credential yet (first creation).
- When a credential already exists, `CREATE XNODE` with a **new URL** and the **same** credential passes
  the credential consistency check; the same URL still returns an already-exists error. A **different**
  credential returns `0x8000802C` and no node is created.
- `DROP XNODE` removes only the node registration; it does **not** delete the credential record. Recreating a
  node does not update the credential. Use `ALTER XNODE SET` to change it.

### 4. Update existing XNode tasks

Data in/out, backup/restore, and active-active replication tasks store connection strings (including
credentials) when they are created. After the password change:

1. Sign in to Explorer with the new password, check the actual source and target credentials saved in each task,
   and explicitly update connection strings that still use the old password.
2. The active-active editor loads and submits saved `FROM` and `TO` values unchanged; it does not replace passwords
   using the current login credential. Stop the original task within a maintenance window and replace the real credentials
   in affected DSNs. Preserve the protocol, addresses, ports, databases, and both the values and presence or absence of
   synchronization parameters. Do not add or remove immutable settings such as subscription starting points during a
   password change. Encode reserved password characters according to DSN rules; do not enter `******` as a new password.
3. Save and start the original task, then verify its status, subscription progress, and target data. For SQL updates,
   follow the `ALTER XNODE TASK` rules in [Modify Task](../08-cluster-management/02-xnode.md#modify-task).

Signing in again or updating the `xnoded` credential does not automatically update saved task connection strings.
Do not delete and recreate active-active tasks to change passwords: deletion removes dedicated topics, consumer groups,
and offsets, and recreation does not inherit the old progress.

### 5. Update external systems

Update the password or connection string for any system that uses this account to connect to TDengine:

- Grafana / TDinsight TDengine data sources;
- Telegraf and other collectors;
- Applications, JDBC/ODBC connectors, BI tools, and scheduled scripts (`taosdump`, `taosBenchmark`, etc.).

## Verification

- The Explorer monitoring page shows component data again and taosKeeper writes normally.
- `SHOW XNODES` shows the affected nodes back in `online` state.
- Data in/out, backup/restore, and active-active replication tasks run normally.
- External system connection tests pass.

## Related documentation

- [User Management](./01-user.md)
- [XNode Node Management](../08-cluster-management/02-xnode.md)
- [taosKeeper](../../12-operations-and-tooling/03-components/05-taoskeeper.md)
- [FAQ · Authentication failure after changing the root password](../../16-faq/01-faq.md)
- [Error Codes](../../10-developer-guide/09-error-codes.md)
