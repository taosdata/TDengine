---
slug: /data-ingest-and-delivery/data-ingestion/industrial/opc-ua/ge-server/
title: "Connect to GE CSS OPC UA Server"
description: "Connect to GE CSS OPC UA Server"
sidebar_label: GE Server
---

# Connect to GE CSS OPC UA Server {#connect-to-ge-css-opc-ua-server}

GE CSS OPC UA Server ingestion requires source-side preparation: the administrator supplies the endpoint, enabled mode and policy, read-only account, and test Point, then approves the client certificate and associates a user with read permissions. After the channel is established, user authentication and value reads still need separate verification. Algorithms from old examples are not a site security baseline.

Entry point: configuration tools on the GE OPC UA Server host; taosExplorer → Data Ingestion → OPC UA.

:::note

When configuring GE ingestion, check the secure channel certificate, the source user associated with the certificate, and the OPC UA user authentication method separately. A signed and encrypted channel does not mean user read access has been granted. The authentication page is not a place to upload the secure channel certificate again.

:::

## 1. Prepare materials {#prepare-materials}

Ask the GE administrator for the endpoint path, such as `source_host:port/GeCssOpcUaServer`, allowed security mode and policy, user authentication method, read-only account, and one test Point. Generate a PEM certificate and private key using [OPC UA client certificates](01-certificates.md). Record the SHA1 fingerprint as the certificate identifier for the vendor configuration.

:::warning

An old deployment example uses `SignAndEncrypt + Basic128Rsa15`, but this is not the default or recommended security baseline for every GE version. Confirm with the administrator which algorithms are enabled at the site and approved by security policy. Do not enable a weaker policy on a production endpoint just to match an example.

:::

## 2. Configure and approve the certificate {#configure-and-approve-the-certificate}

1. Create an OPC UA task in taosExplorer. Enter the actual `host:port/path`, and select the mode and policy actually enabled at the source.
2. Upload the client PEM certificate and its matching private key to the security certificate and private key fields in **Connection Configuration**, respectively. Do not substitute a downloaded Server certificate.
3. Under **Authentication**, select Anonymous, Username, or Certificates as allowed by the endpoint. Select Anonymous only if explicitly allowed by the source. Certificates requires a separately enabled source user-certificate identity and allowlist; do not select it by default merely because the channel is encrypted.
4. Check the connection. If the certificate is not trusted, ask the administrator to add or select this client certificate under **Security Certificate / User Association** in the GE Server configuration.
5. Set **Certificate Identifier** to the actual certificate SHA1 fingerprint, removing colons as required by the interface. Associate **Privileges User Name** with a GE user having the necessary read permissions. Do not copy an administrator account directly.
6. After review and saving, check the connection again and browse an authorized Point. Complete modeling, startup, and new-value verification using [OPC UA](index.md).

## 3. Troubleshooting {#troubleshooting}

| Symptom | Check |
| --- | --- |
| `read header failed: EOF` | This only means the connection closed. Use Server logs to check certificate trust, user association, policy, and network; not every EOF is a certificate problem. |
| `StatusBadSecurityChecksFailed` | Check matching mode, policy, certificate, and private key, and certificate approval. Do not directly switch to an algorithm from an old example. |
| `StatusBadCertificateUriInvalid` | Check that the application URI in SAN is `urn:taosx-opc:client`. |
| Channel succeeds but user authentication fails | Check that the user authentication page matches source-allowed methods and that the channel certificate was not mistaken for a user identity. |
| Browsing succeeds but value reads fail | Check read permissions of the certificate-associated and actual authenticated users, plus test Point state and quality. |

After certificate replacement, recheck the fingerprint and user association. Replacing files in taosExplorer alone is insufficient. After maintenance, verify source values, source times, and new target records. Retain controlled copies of the current certificate and original association configuration. Do not attach private keys to support tickets.

For other task, write, and runtime problems, see [Troubleshooting by symptom](../../../../08-operations/06-troubleshooting.md).
