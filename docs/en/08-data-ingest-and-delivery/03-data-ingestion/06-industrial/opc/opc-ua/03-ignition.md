---
slug: /data-ingest-and-delivery/data-ingestion/industrial/opc-ua/ignition/
title: "Connect to Ignition OPC UA Server"
description: "Connect to Ignition OPC UA Server"
sidebar_label: Ignition
---

# Connect to Ignition OPC UA Server {#connect-to-ignition-opc-ua-server}

:::info

For Ignition OPC UA Server ingestion, focus on the Gateway: the listening address must be accessible from the collection host, and security policies, user source, and Tag Provider permissions must match taosX. A client certificate is quarantined on first submission. An administrator must review it and select Trust before reading a test Point and verifying ingestion.

:::

Entry point: the Ignition Gateway administration interface; taosExplorer → Data Ingestion → OPC UA.

First confirm Ignition endpoint publication, certificate trust, and source authorization. Then follow [OPC UA](index.md) to prepare the target database, configure the Point model, and verify ingestion. For certificate preparation, see [OPC UA client certificates](01-certificates.md).

## 1. Source preparation {#source-preparation}

Have the Ignition administrator check the following settings under **Config → Connections → OPC → OPC UA Server Settings** in the Gateway. Before changing listeners, policies, or permissions, confirm the impact and maintenance window. Do not directly change production configuration for an ingestion test.

| Item | Value to confirm | How to assess it |
| --- | --- | --- |
| Bind Port | Actual site port; a common example is `62541` | It must match the endpoint supplied to the collection host. Do not substitute the Gateway HTTP administration port. |
| Bind Addresses | Network interfaces accessible to the collection host | Remote connections cannot reach a listener bound only to `localhost`. Prefer the required interfaces; opening `0.0.0.0` everywhere is not required. |
| Endpoint Addresses | Addresses resolvable and accessible from the collection host | Do not publish `localhost` to remote clients when only the Server itself can access it. |
| Security Policies / Security Mode | A combination supported by both sides and permitted by security policy | For example, if the site enables `Basic256Sha256` and `SignAndEncrypt`, choose the same combination in taosExplorer. |
| User Source | The user source containing the actual ingestion user | `default` and `opcua-module` are different user sources. A matching username alone does not establish a valid account. |
| Permissions / Tag Provider permissions | Browse, read, and subscribe permissions for the actual user or role | Do not request Write or Call permissions for ordinary collection merely because an old example selected all permissions. |

Ask the administrator to provide an approved readable test Point with its type, value, and time. Restrict firewall access to the required collection hosts. After TCP connectivity is established, complete the certificate and user authorization checks below.

### 1.1 Locate source settings {#locate-source-settings}

The following Ignition v8.3.4 interface example shows listener, published address, and security policy locations under **General Settings**. Hostnames, addresses, and the user source shown are examples; do not copy them directly to the site. For other Ignition versions, follow their administration menus.

![Ignition listening interface and endpoint publication address locations](../../../../assets/opcua-ignition-01.webp)

A listener bound only to `localhost` cannot accept collection connections from another host. Ask the administrator to configure approved interfaces under **Bind Addresses**, add an address accessible from the actual collection host under **Endpoint Addresses**, and save through the site's change process. To confirm listening state, have the source administrator run the following read-only command in PowerShell on the Ignition Windows host, replacing the port with the actual value:

```powershell
Get-NetTCPConnection -LocalPort 62541 -State Listen | Select-Object LocalAddress,LocalPort,OwningProcess
```

A `LocalAddress` of `127.0.0.1` or `::1` permits access only from that host. Binding to an actual network adapter address accepts connections only on that interface. `0.0.0.0` or `::` means listening on all corresponding IP interfaces; firewalls and authorization must still restrict access. If there is no output, check the service and port. A listener result does not prove that remote firewall access is allowed.

![Ignition security policy, security mode, and user source configuration locations](../../../../assets/opcua-ignition-05.webp)

The image selects `Basic256Sha256`, `SignAndEncrypt`, and the `default` user source only to show where this combination is configured. If the actual account belongs to another configured user source, use that source. Under **Permissions** and **Default Tag Provider Permissions**, separately review permissions needed for browsing, reading, and subscribing. Do not unconditionally grant Write, Call, or permissions to all roles based on old examples.

## 2. Secure connection and trust {#secure-connection-and-trust}

1. Prepare a client certificate with the correct application URI and its private key. Enter Ignition's `host:port/path` in taosExplorer, match the source mode and policy, and upload the secure channel certificate and private key.
2. Under **Authentication**, separately select a method allowed by the source. Username/password credentials must come from the selected User Source. A certificate user identity also requires the corresponding source mapping; a channel certificate does not automatically grant user authorization.
3. After the first connection check, have the administrator open **Config → Connections → OPC → Security → Server** and find the submitted certificate under **Quarantined Certificates**.
4. After reviewing its fingerprint, subject, SAN, and validity period, the administrator selects **Trust** and confirms that it moves to **Trusted Certificates**. Do not trust every quarantined certificate in bulk.
5. Check the connection again, browse and select only one test Point, then start and compare the target Point value and source time. If the certificate is trusted but the user cannot read Points, continue checking the user source and Tag Provider permissions.

:::warning

If the site has approved an isolated anonymous test, use an anonymous identity allowed by that endpoint. An anonymous identity can still use an encrypted channel. Do not equate Anonymous with No encryption, or disable production endpoint security settings for troubleshooting.

:::

## 3. Check by symptom {#check-by-symptom}

| Symptom | Next step |
| --- | --- |
| Timeout across hosts | Check the listening interface, published address, DNS, and firewall direction, then the actual collection host, not the browser host. |
| `StatusBadIdentityTokenInvalid` | Check the endpoint's allowed user token types and selected authentication method; do not blindly switch to anonymous. |
| `StatusBadUserAccessDenied` | Check that the user exists in the selected user source, then check roles and Point read permissions. Do not change User Source unconditionally. |
| `StatusBadCertificateUriInvalid` | Return to the certificate page and check the SAN URI. After reissuing, review trust again. |
| `StatusBadSecurityChecksFailed` | Compare policy, mode, trust, certificate validity, and system clocks. |

For verification, retain the actual endpoint, security combination, authorized identity, matched Point count, and new target records together. Do not retain only a successful connectivity-check screenshot. The Ignition administrator rolls back server changes using the original configuration. After the taosX task recovers, check the Point list and new values again.
