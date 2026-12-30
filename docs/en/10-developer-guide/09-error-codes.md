---
toc_max_heading_level: 4
sidebar_label: Error Codes
title: TDengine Error Codes
description: A comprehensive list of error codes from TDengine TSDB clients and the server, along with detailed explanations

---

This document provides a detailed list of error codes from both clients and the server that may be encountered when using TDengine TSDB, as well as the corresponding actions to take.

## TSDB

TSDB error codes include those from the taosc client and the server. Connectors for all programming languages may return these error codes to the caller, regardless of whether they use native connections or WebSocket connections. **When WebSocket connections return error codes, only the last four digits are retained**.

### Error Code Structure

Error codes are represented as 8-digit hexadecimal numbers starting with 0x, following this format:

Error Code = Category Prefix (first 4 digits) + Specific Error Code (last 4 digits)

#### Prefix Categories

| Error Type                    | Prefix  | Description                                                                 |
| ----------------------------- | ------- | ----------------------------------------------------------------------------- |
| TDengine TSDB Business Error  | 0x8000  | Custom business logic error codes defined by the TDengine TSDB engine; see the error code descriptions for each module below for details. |
| Linux System Call Error       | 0x80FF  | The last 4 digits correspond to the `errno` returned by Linux system APIs; refer to [Linux Error Codes](https://www.chromium.org/chromium-os/developer-library/reference/linux-constants/errnos/). |
| Windows API System Error      | 0x81FF  | The last 4 digits correspond to error codes returned by Windows APIs; refer to [Windows Error Codes](https://learn.microsoft.com/en-us/windows/win32/debug/system-error-codes#system-error-codes). |
| Windows Socket System Error   | 0x82FF  | The last 4 digits correspond to error codes returned by Windows Socket APIs; refer to [Windows Sockets Error Codes](https://learn.microsoft.com/en-us/windows/win32/winsock/windows-sockets-error-codes-2). |

#### Example Explanation

Take the error code `0x80000216` as an example:

- **Prefix**: `0x8000` → TDengine business error.
- **Specific Error Code**: `0x0216` → Corresponds to the TSC module's "Syntax error in SQL".

Take the error code `0x80FF0002` as an example:

- **Prefix**: `0x80FF` → Linux system error.
- **Specific Error Code**: `0x0002` → Corresponds to Linux `errno` 2, which means "No such file or directory".

### Business Error

Below are the business error codes for each module.  

#### rpc

| Error Code | Error Description                            | Possible Error Scenarios or Reasons                          | Recommended User Actions                                     |
| ---------- | -------------------------------------------- | ------------------------------------------------------------ | ------------------------------------------------------------ |
| 0x8000000B | Unable to establish connection               | 1. Network is unreachable 2. Multiple retries, still unable to perform request | 1. Check network 2. Analyze logs, specific reasons are more complex |
| 0x80000013 | Client and server's time is not synchronized | 1. Client and server are not in the same time zone 2. Client and server are in the same time zone, but their times are not synchronized, differing by more than 900 seconds | 1. Adjust to the same time zone 2. Calibrate client and server time |
| 0x80000015 | Unable to resolve FQDN                       | Invalid fqdn set                                             | Check fqdn settings                                          |
| 0x80000017 | Port already in use                          | The port is already occupied by some service, and the newly started service still tries to bind to that port | 1. Change the server port of the new service 2. Kill the service that previously occupied the port |
| 0x80000018 | Conn is broken                              | Due to network jitter or request time being too long (over 900 seconds), the system actively disconnects | 1. Set the system's maximum timeout duration 2. Check request duration |
| 0x80000019 | Conn read timeout                           | 1. The request processing time is too long 2. The server is overwhelmed 3. The server is deadlocked | 1. Explicitly configure the readTimeout parameter 2. Analyze the stack on taos |
| 0x80000020 | Some vnode/qnode/mnode(s) are out of service     | After multiple retries, still unable to connect to the cluster, possibly all nodes have crashed, or the surviving nodes are not Leader nodes | 1. Check the status of taosd, analyze the reasons for taosd crash 2. Analyze why the surviving taosd cannot elect a Leader |
| 0x80000021 | Connection to some vnode/qnode/mnode(s) is broken     | After multiple retries, still unable to connect to the cluster, possibly due to network issues, request time too long, server deadlock, etc. | 1. Check network 2. Request execution time                   |
| 0x80000022 | rpc open too many session                    | 1. High concurrency causing the number of occupied connections to reach the limit 2. Server BUG, causing connections not to be released | 1. Adjust configuration parameter numOfRpcSessions 2. Adjust configuration parameter timeToGetAvailableConn 3. Analyze reasons for server not releasing connections |
| 0x80000023  | RPC network error                           | 1. Network issues, possibly intermittent 2. Server crash     | 1. Check the network 2. Check if the server has restarted                 |
| 0x80000024  | RPC network bus                             | 1. When pulling data between clusters, no available connections are obtained, or the number of connections has reached the limit | 1. Check if the concurrency is too high 2. Check if there are any anomalies in the cluster nodes, such as deadlocks |
| 0x80000025  | HTTP-report already quit                    | 1. Issues with HTTP reporting                                | Internal issue, can be ignored                                            |
| 0x80000026  | RPC module already quit                     | 1. The client instance has already exited, but still uses the instance for queries | Check the business code to see if there is a mistake in usage             |
| 0x80000027  | RPC async module already quit               | 1. Engine error, can be ignored, this error code will not be returned to the user side | If returned to the user side, the engine side needs to investigate the issue |
| 0x80000028  | RPC async in process                        | 1. Engine error, can be ignored, this error code will not be returned to the user side | If returned to the user side, the engine side needs to investigate the issue |
| 0x80000029  | RPC no state                                | 1. Engine error, can be ignored, this error code will not be returned to the user side | If returned to the user side, the engine side needs to investigate the issue |
| 0x8000002A  | RPC state already dropped                   | 1. Engine error, can be ignored, this error code will not be returned to the user side | If returned to the user side, the engine side needs to investigate the issue |
| 0x8000002B  | RPC msg exceed limit                        | 1. Single RPC message exceeds the limit, this error code will not be returned to the user side | If returned to the user side, the engine side needs to investigate the issue |

#### common  

| Error Code | Error Description                 | Possible Error Scenarios or Reasons                          | Recommended User Actions                                     |
| ---------- | --------------------------------- | ------------------------------------------------------------ | ------------------------------------------------------------ |
| 0x80000100 | Operation not supported           | Operation not supported, disallowed scenarios                | Check if the operation is incorrect, confirm if the feature is supported |
| 0x80000102 | Out of Memory                     | Client or server memory allocation failure scenarios         | Check if client, server memory is sufficient                 |
| 0x80000104 | Data file corrupted               | 1. Storage data file damaged 2. udf file cannot be created   | 1. Contact Taos customer support 2. Confirm server has read/write/create file permissions for the temporary directory |
| 0x80000106 | Too many reference objects                 | No available ref resources                                   | Preserve the scene and logs, report issue on github          |
| 0x80000107 | Ref ID is removed                 | The referenced ref resource has been released                | Preserve the scene and logs, report issue on github          |
| 0x80000108 | Invalid Ref ID                    | Invalid ref ID                                               | Preserve the scene and logs, report issue on github          |
| 0x8000010A | Ref is not there                  | ref information does not exist                               | Preserve the scene and logs, report issue on github          |
| 0x8000010B | Driver was not loaded                   | libtaosnative.so or libtaosws.so was not found in the system path                           | Reinstall the client driver |
| 0x8000010C | Function was not loaded from the driver | some function defined in libtaos.so are not implemented in libtaosnative.so or libtaosws.so | Reinstall the client driver |
| 0x80000110 | Unexpected generic error          | System internal error                                        | Preserve the scene and logs, report issue on github          |
| 0x80000111 | Action in progress                | Operation in progress                                        | 1. Wait for the operation to complete 2. Cancel the operation if necessary 3. If it exceeds a reasonable time and still not completed, preserve the scene and logs, or contact customer support |
| 0x80000112 | Out of range                      | Configuration parameter exceeds allowed value range          | Change the parameter                                         |
| 0x80000115 | Invalid message                   | Incorrect message                                            | 1. Check for version inconsistency between nodes 2. Preserve the scene and logs, report issue on github |
| 0x80000116 | Invalid message length               | Incorrect message length                                     | 1. Check for version inconsistency between nodes 2. Preserve the scene and logs, report issue on github |
| 0x80000117 | Invalid pointer                   | Invalid pointer                                              | Preserve the scene and logs, report issue on github          |
| 0x80000118 | Invalid parameters                | Invalid parameters                                           | Preserve the scene and logs, report issue on github          |
| 0x80000119 | Invalid config option             | Invalid configuration                                        | Preserve the scene and logs, report issue on github          |
| 0x8000011A | Invalid option                    | Invalid option                                               | Preserve the scene and logs, report issue on github          |
| 0x8000011B | Invalid json format               | JSON format error                                            | Preserve the scene and logs, report issue on github          |
| 0x8000011C | Invalid version number            | Invalid version format                                       | Preserve the scene and logs, report issue on github          |
| 0x8000011D | Invalid version string            | Invalid version format                                       | Preserve the scene and logs, report issue on github          |
| 0x8000011E | Version not compatible            | Version incompatibility between nodes                        | Check versions of all nodes (including server and client), ensure node versions are consistent or compatible |
| 0x8000011F | Checksum error                    | File checksum verification failed                            | Preserve the scene and logs, report issue on github          |
| 0x80000120 | Failed to compress message            | Compression failed                                           | Preserve the scene and logs, report issue on github          |
| 0x80000121 | Message not processed             | Message not correctly processed                              | Preserve the scene and logs, report issue on github          |
| 0x80000122 | Config not found                  | Configuration item not found                                 | Preserve the scene and logs, report issue on github          |
| 0x80000123 | Repeat initialization             | Repeated initialization                                      | Preserve the scene and logs, report issue on github          |
| 0x80000124 | Cannot add duplicate keys to hash | Adding duplicate key data to hash table                      | Preserve the scene and logs, report issue on github          |
| 0x80000125 | Retry needed                      | Application needs to retry                                   | Application should retry according to API usage specifications |
| 0x80000126 | Out of memory in rpc queue        | rpc message queue memory usage reached limit                 | 1. Check and confirm if system load is too high 2. (If necessary) Increase rpc message queue memory limit through configuration rpcQueueMemoryAllowed 3. If the problem persists, preserve the scene and logs, report issue on github |
| 0x80000127 | Invalid timestamp format          | Incorrect timestamp format                                   | Check and confirm the input timestamp format is correct      |
| 0x80000128 | Message decode error                  | Message decode error                                         | Preserve the scene and logs, report issue on github          |
| 0x8000012A | Not found                         | Internal cache information not found                         | Preserve the scene and logs, report issue on github          |
| 0x8000012B | Out of disk space                 | Insufficient disk space                                      | 1. Check and ensure data directory, temporary file folder directory have sufficient disk space 2. Regularly check and maintain the above directories to ensure enough space |
| 0x80000130 | Database is starting up           | Database is starting up, unable to provide service           | Check database status, wait for the system to finish starting up or retry |
| 0x80000131 | Database is closing down          | Database is closing down or has closed, unable to provide service | Check database status, ensure the system is working in normal state |
| 0x80000132 | Invalid data format               | Incorrect data format                                        | 1. Preserve the scene and logs, report issue on github 2. Contact Taos customer support |
| 0x80000133 | Invalid operation                 | Invalid or unsupported operation                             | 1. Modify to confirm the current operation is legal and supported, check parameter validity 2. If the problem persists, preserve the scene and logs, report issue on github |
| 0x80000134 | Invalid value                     | Invalid value                                                | Preserve the scene and logs, report issue on github          |
| 0x80000135 | Invalid fqdn                      | Invalid FQDN                                                 | Check if the configured or input FQDN value is correct       |
| 0x8000013C | Invalid disk id                   | Invalid disk id                                              | Check users whether the mounted disk is invalid or use the parameter diskIDCheckEnabled to skip the disk check. |
| 0x8000013D | Decimal value overflow            | Decimal value overflow                                       | Check query expression and decimal values |
| 0x8000013E | Division by zero error            | Division by zero                                             | Check division expression |
| 0x8000013F | Decimal value parse error         | Decimal value parse error                                    | Preserve the scene and logs, report issue on github |
| 0x80000140 | Edition not compatible            | Edition incompatibility between nodes                        | Check editions(enterprise or community) of all nodes (including server and client), ensure node editions are consistent or compatible |
| 0x80000141 | Invalid signature                 | Message signature is invalid or mismatch                     | Check if client and server are using the same signature algorithm |
| 0x80000142 | External window subquery must return time-ordered rows | The EXTERNAL WINDOW subquery result is not sorted by time | Ensure the EXTERNAL WINDOW subquery returns time-ordered rows, add ORDER BY ts to the subquery if necessary |
| 0x80000143 | Insufficient user security level for the operation | User's max security level is lower than the object's security level (NRU violation) | Use a user account with a higher security level, or lower the object's security level |
| 0x80000144 | Object level below database security level | A sub-object's security level is lower than the database's security level | Raise the sub-object's level to at least the database level before upgrading the database |
| 0x80000145 | Object level below user's minimum write level | The target object's security level is below the user's minimum allowed write level | Adjust the user's security_level range or the object's security level |
| 0x80000146 | Object level above user's maximum read level | The target object's security level is above the user's maximum allowed read level | Adjust the user's security_level range or the object's security level |
| 0x80000147 | Security level out of valid range [0-4] | The specified security level is not within the allowed range | Use a security level between 0 and 4 |
| 0x80000148 | User security level is too high to write (No-Write-Down) | User's minimum security level is higher than the object's level (NWD violation) | Use a user account with a lower minimum security level, or raise the object's security level |
| 0x80000149 | Security level conflicts with user's role constraints | The specified security level range does not meet the minimum floor required by the user's assigned roles | Adjust the security level to satisfy role constraints (e.g., SYSSEC requires min >= 4) |
| 0x8000014A | Cannot enable MAC: preflight check failed | A user with a security policy role has an insufficient security level for MAC activation | Upgrade the user's security_level before enabling MAC |
| 0x8000014B | Charset conversion failed | Input cannot be converted between the source and target character sets | Check that the charset settings match the input encoding |
| 0x8000014C | Charset conversion cache is full | Older versions return this error when a process uses an eleventh distinct character set | To use more than 10 character sets per process, upgrade to a version that supports `charsetCacheSize` |

#### tsc

| Error Code | Error Description                 | Possible Error Scenarios or Reasons             | Recommended Actions for Users                                                     |
| ---------- | --------------------------------- | ----------------------------------------------- | --------------------------------------------------------------------------------- |
| 0x80000207 | Invalid user name                 | Invalid database username                       | Check if the database username is correct                                         |
| 0x80000208 | Invalid password                  | Invalid database password                       | Check if the database password is correct                                         |
| 0x80000209 | Database name too long            | Invalid database name                           | Check if the database name is correct                                             |
| 0x8000020A | Table name too long               | Invalid table name                              | Check if the table name is correct                                                |
| 0x8000020F | Query terminated                  | Query was terminated                            | Check if the query was terminated by a user                                       |
| 0x80000213 | Disconnected from server          | Connection was interrupted                      | Check if the connection was interrupted by someone or if the client is exiting    |
| 0x80000216 | Syntax error in SQL               | SQL syntax error                                | Check and correct the SQL statement                                               |
| 0x80000219 | SQL statement too long            | SQL length exceeds limit                        | Check and correct the SQL statement                                               |
| 0x8000021A | File is empty                     | File content is empty                           | Check the content of the input file                                               |
| 0x8000021F | Invalid column length             | Incorrect column length                         | Preserve the scene and logs, report issue on GitHub                               |
| 0x80000222 | Invalid JSON data type            | Incorrect JSON data type                        | Check the JSON content input                                                      |
| 0x80000224 | Value out of range                | Data size exceeds type range                    | Check the data value input                                                        |
| 0x80000229 | Invalid tsc input                 | API input error                                 | Check the parameters passed when calling the API from the application             |
| 0x8000022A | Stmt API usage error              | Incorrect usage of STMT/STMT2 API               | Check the order of STMT/STMT2 API calls, applicable scenarios, and error handling |
| 0x8000022B | Stmt table name not set correctly | STMT/STMT2 table name not set correctly         | Check if the STMT/STMT2 tbname bind is legal                                      |
| 0x8000022D | Query killed                      | Query was terminated                            | Check if the query was terminated by a user                                       |
| 0x8000022E | No available execution node       | No available query execution node               | Check the current query policy configuration, ensure available Qnode if needed    |
| 0x8000022F | Table is not a supertable         | Table name in the statement is not a supertable | Check if the table name used in the statement is a supertable                     |
| 0x80000230 | Stmt cache error                  | STMT/STMT2 internal cache error                 | Preserve the scene and logs, report issue on GitHub                               |
| 0x80000237 | Operation not supported on Windows | The operation is not supported on Windows       | Run the operation on a supported operating system or avoid this operation on Windows |
| 0x80000238 | Invalid TOTP code                 | Invalid TOTP code                               | Check and enter the correct TOTP code                                             |
| 0x80000239 |  reached the maximum sessions per user limit |   reached the maximum sessions per user limit      | Check user parameter |
| 0x8000023A |  reached the maximum connection timeout limit|    reached the maximum connection timeout limit    | Check user parameter |
| 0x8000023B |   reached the maximum connection idle timeout limit| reached the maximum connection idle timeout limit |  Check user parameter |
| 0x8000023C |   reached the maximum concurrency limit        |  reached the maximum concurrency limit           |  Check user parameter |
| 0x8000023D | reached the maximum call vnode limit           | reached the maximum call vnode limit    | Check user parameter |
| 0x8000023E | Invalid token                     | Invalid token format                            | Check and enter the correct token                                                 |
| 0x8000023F | Instance register/list API rate limit exceeded | Too many taos_register_instance or taos_list_instances calls in the rate-limit window | Reduce call frequency and retry later; register and list share the same limit |
| 0x800002FF | Tsc internal error                | TSC internal error                              | Preserve the scene and logs, report issue on GitHub                               |

#### mnode

| Error Code | Description                                                  | Possible Error Scenarios or Reasons                          | Suggested Actions for Users                                  |
| ---------- | ------------------------------------------------------------ | ------------------------------------------------------------ | ------------------------------------------------------------ |
| 0x80000303 | Insufficient privilege for operation                         | No permission                                                | Grant permissions                                            |
| 0x80000309 | User has too many connections                                | User has created too many connections                        | Increase limitation                                          |
| 0x8000030B | Data expired                                                 | Internal error                                               | Report issue                                                 |
| 0x8000030C | Invalid query id                                             | Internal error                                               | Report issue                                                 |
| 0x8000030E | Invalid connection id                                        | Internal error                                               | Report issue                                                 |
| 0x80000315 | User is disabled                                             | User is unavailable                                          | Grant permissions                                            |
| 0x80000318 | Mnode internal error                                         | Internal error                                               | Report issue                                                 |
| 0x80000319 | User password expired                                        | User password expired                                        | Change password                                              |
| 0x80000320 | Object already there                                         | Internal error                                               | Report issue                                                 |
| 0x80000322 | Invalid table type                                           | Internal error                                               | Report issue                                                 |
| 0x80000323 | Object not there                                             | Internal error                                               | Report issue                                                 |
| 0x80000326 | Invalid action type                                          | Internal error                                               | Report issue                                                 |
| 0x80000328 | Invalid raw data version                                     | Internal error                                               | Report issue                                                 |
| 0x80000329 | Invalid raw data length                                         | Internal error                                               | Report issue                                                 |
| 0x8000032A | Invalid raw data content                                     | Internal error                                               | Report issue                                                 |
| 0x8000032C | Object is creating                                           | Internal error                                               | Report issue                                                 |
| 0x8000032D | Object is dropping                                           | Internal error                                               | Report issue                                                 |
| 0x80000330 | Dnode already exists                                         | Internal error                                               | Report issue                                                 |
| 0x80000331 | Dnode does not exist                                         | Internal error                                               | Report issue                                                 |
| 0x80000332 | Vgroup does not exist                                        | Internal error                                               | Report issue                                                 |
| 0x80000333 | Cannot drop mnode which is leader                            | Operating node is leader                                     | Confirm if the operation is correct                          |
| 0x80000334 | Out of dnodes                                                | Insufficient dnode nodes                                     | Increase dnode nodes                                         |
| 0x80000335 | Cluster cfg inconsistent                                     | Configuration inconsistency                                  | Check if the configuration of dnode and mnode nodes is consistent. Check method: 1. Output in logs when nodes start 2. Use show variables |
| 0x8000033B | Cluster id does not match                                         | Node configuration data inconsistency                        | Check the clusterid in each node's data/dnode/dnodes.json file |
| 0x80000340 | Account already exists                                       | (Enterprise only) Internal error                             | Report issue                                                 |
| 0x80000342 | Invalid account options                                      | (Enterprise only) Operation not supported                    | Confirm if the operation is correct                          |
| 0x80000344 | Invalid account                                              | Account does not exist                                       | Confirm if the account is correct                            |
| 0x80000348 | Token not available                                          | Internal error                                               | Report issue                                                 |
| 0x80000349 | Token does not exist                                          | Token does not exist                                          | Confirm if the token name is correct                         |
| 0x8000034A | Token already exists                                          | Token already exists                                          | Use a new token name                                        |
| 0x8000034B | Too many tokens                                              | User has created too many tokens                             | Increase limitation or remove unused tokens                  |
| 0x8000034C | Invalid token name                                           | Token name is invalid                                        | Use a correct token name                                     |
| 0x8000034D | Token expired                                                | Token is expired                                             | Set a new expire time                                        |
| 0x8000034E | Token disabled                                               | Token is disabled                                            | Enable the token                                             |
| 0x80000350 | User already exists                                          | Create user, duplicate creation                              | Confirm if the operation is correct                          |
| 0x80000351 | Invalid user                                                 | User does not exist                                          | Confirm if the operation is correct                          |
| 0x80000352 | Invalid user format                                          | Incorrect format                                             | Confirm if the operation is correct                          |
| 0x80000353 | Invalid password format                                      | The password must be between 8 and 16 characters long and include at least three types of characters from the following: uppercase letters, lowercase letters, numbers, and special characters.  | Confirm the format of the password string |
| 0x80000354 | Cannot get user from connection                                   | Internal error                                               | Report issue                                                 |
| 0x80000355 | Too many users                                               | (Enterprise only) Exceeding user limit                       | Adjust configuration                                         |
| 0x80000357 | Authentication failure                                       | Incorrect password                                           | Confirm if the operation is correct                          |
| 0x80000358 | User not available                                           | User does not exist                                          | Confirm if the operation is correct                          |
| 0x8000035B | Wrong TOTP code                                              | TOTP code not provided or wrong TOTP code                    | Check and enter the correct TOTP code                        |
| 0x8000035E | TOTP secret does not exist                                   | TOTP secret does not exist for the user                      | Confirm if the operation is correct                          |
| 0x80000360 | STable already exists                                        | Internal error                                               | Report issue                                                 |
| 0x80000361 | STable does not exist                                             | Internal error                                               | Report issue                                                 |
| 0x80000364 | Too many tags                                                | Too many tags                                                | Cannot be modified, code-level restriction                   |
| 0x80000365 | Too many columns                                             | Too many columns                                             | Cannot be modified, code-level restriction                   |
| 0x80000369 | Tag already exists                                           | Tag already exists                                           | Confirm if the operation is correct                          |
| 0x8000036A | Tag does not exist                                           | Tag does not exist                                           | Confirm if the operation is correct                          |
| 0x8000036B | Column already exists                                        | Column already exists                                        | Confirm if the operation is correct                          |
| 0x8000036C | Column does not exist                                        | Column does not exist                                        | Confirm if the operation is correct                          |
| 0x8000036E | Invalid stable options                                       | Internal error                                               | Report issue                                                 |
| 0x8000036F | Invalid row bytes                                            | Internal error                                               | Report issue                                                 |
| 0x80000370 | Invalid func name                                            | Incorrect name length                                        | Confirm if the operation is correct                          |
| 0x80000372 | Invalid func code                                            | Incorrect code length                                        | Confirm if the operation is correct                          |
| 0x80000373 | Func already exists                                          | Func already exists                                          | Confirm if the operation is correct                          |
| 0x80000374 | Func does not exist                                              | Func does not exist                                          | Confirm if the operation is correct                          |
| 0x80000375 | Invalid func bufSize                                         | Incorrect bufSize length, or exceeds limit                   | Confirm if the operation is correct                          |
| 0x80000378 | Invalid func comment                                         | Incorrect length, or exceeds limit                           | Confirm if the operation is correct                          |
| 0x80000379 | Invalid func retrieve message                                    | Incorrect length, or exceeds limit                           | Confirm if the operation is correct                          |
| 0x80000380 | Database not specified or available                          | Database not specified                                       | Use `use database;`                                          |
| 0x80000381 | Database already exists                                      | Database already exists                                      | Confirm if the operation is correct                          |
| 0x80000382 | Invalid database options                                     | Internal error                                               | Report issue                                                 |
| 0x80000383 | Invalid database name                                        | Incorrect length                                             | Confirm if the operation is correct                          |
| 0x80000385 | Too many databases for account                               | Exceeding limit                                              | Adjust configuration                                         |
| 0x80000386 | Database in dropping status                                  | Database is being deleted                                    | Retry, if it remains in this state for a long time, report issue |
| 0x80000388 | Database does not exist                                           | Does not exist                                               | Confirm if the operation is correct                          |
| 0x80000389 | Invalid database account                                     | Internal error                                               | Report issue                                                 |
| 0x8000038A | Database options not changed                                 | No change in operation                                       | Confirm if the operation is correct                          |
| 0x8000038B | Index does not exist                                              | Does not exist                                               | Confirm if the operation is correct                          |
| 0x80000396 | Database in creating status                                  | Database is being created                                    | Retry                                                        |
| 0x8000039A | Invalid system table name                                    | Internal error                                               | Report issue                                                 |
| 0x8000039F | No VGroup leader needs to be balanced                        | Perform balance leader operation on VGroup                   | There is no VGroup's leader needs to be balanced             |
| 0x800003A0 | Mnode already exists                                         | Already exists                                               | Confirm if the operation is correct                          |
| 0x800003A1 | Mnode not there                                              | Already exists                                               | Confirm if the operation is correct                          |
| 0x800003A2 | Qnode already exists                                         | Already exists                                               | Confirm if the operation is correct                          |
| 0x800003A3 | Qnode not there                                              | Does not exist                                               | Confirm if the operation is correct                          |
| 0x800003A4 | Snode already exists                                         | Already exists                                               | Confirm if the operation is correct                          |
| 0x800003A5 | Snode not there                                              | Does not exist                                               | Confirm if the operation is correct                          |
| 0x800003A8 | The replica of mnode cannot less than 1                      | Less than 1 mnode                                            | Operation not allowed                                        |
| 0x800003A9 | The replica of mnode cannot exceed 3                         | More than 1 mnode                                            | Operation not allowed                                        |
| 0x800003AE | VGroup is offline                      | VGroup is offline                                       | check if dnode is offline                                       |
| 0x800003B1 | No enough memory in dnode                                   | Insufficient memory                                          | Adjust configuration                                         |
| 0x800003B3 | Invalid dnode end point                                      | Incorrect ep configuration                                   | Confirm if the operation is correct                          |
| 0x800003B6 | Offline dnode exists                                         | Dnode offline                                                | Check node status                                            |
| 0x800003B7 | Invalid vgroup replica                                       | Internal error                                               | Report issue                                                 |
| 0x800003B8 | Dnode in creating status                                     | Being created                                                | Retry                                                        |
| 0x800003B9 | Dnode in dropping status                                     | Being deleted                                                | Retry                                                        |
| 0x800003C2 | Invalid stable alter options                                 | Internal error                                               | Report issue                                                 |
| 0x800003C3 | STable option unchanged                                      | No change in operation                                       | Confirm if the operation is correct                          |
| 0x800003C4 | Field used by topic                                          | Being used                                                   | Confirm if the operation is correct                          |
| 0x800003C5 | Database is single stable mode                               | Internal error                                               | Report issue                                                 |
| 0x800003C6 | Invalid schema version while alter stb                       | Internal error                                               | Report issue                                                 |
| 0x800003C7 | Invalid stable uid while alter stb                           | Internal error                                               | Report issue                                                 |
| 0x800003C8 | Field used by tsma                                           | Being used                                                   | Confirm if the operation is correct                          |
| 0x800003C9 | Exceed max column id                                         | ColumnId exceed max num of int16_t                                                                                                                                                              | Check and correct the SQL statement                                                                                                                                  |
| 0x800003CA | Column referenced by user privilege                          | The column/tag is referenced by a user's column-level or tag-level privilege                                                                                                                     | Locate the user in the message, REVOKE that privilege and retry                                                                                                       |
| 0x800003CB | Column referenced by role privilege                          | The column/tag is referenced by a role's column-level or tag-level privilege                                                                                                                     | Locate the role in the message, REVOKE that privilege and retry                                                                                                       |
| 0x800003D1 | Transaction does not exist                                   | Does not exist                                               | Confirm if the operation is correct                          |
| 0x800003D2 | Invalid stage to kill                                        | Transaction is at a stage that cannot be killed (e.g., during commit) | Wait for the transaction to end, if it does not end for a long time, report issue |
| 0x800003D3 | Conflict transaction not completed                           | Transaction conflict, cannot perform this operation          | Use the show transactions command to view the conflicting transaction, wait for the conflicting transaction to end, if it does not end for a long time, report issue |
| 0x800003D4 | Transaction commitlog is null                                | Internal error                                               | Report issue                                                 |
| 0x800003D5 | Unable to establish connection While execute transaction and will continue in the background | Network error                                                | Check if the network is normal                               |
| 0x800003D6 | Last Transaction not finished                                | Internal error                                               | Report issue                                                 |
| 0x800003D7 | Sync timeout While execute transaction and will continue in the background | Internal error                                               | Report issue                                                 |
| 0x800003DA | The transaction is not able to be killed                                   | Internal error                                               | Report issue                                                 |
| 0x800003DF | Unknown transaction error                                    | Internal error                                               | Report issue                                                 |
| 0x800003E0 | Topic already exists                                         | Already exists                                               | Confirm if the operation is correct                          |
| 0x800003E1 | Topic does not exist                                              | Does not exist                                               | Confirm if the operation is correct                          |
| 0x800003E3 | Invalid topic                                                | Internal error                                               | Report issue                                                 |
| 0x800003E4 | Topic with invalid query                                     | Internal error                                               | Report issue                                                 |
| 0x800003E5 | Topic with invalid option                                    | Internal error                                               | Report issue                                                 |
| 0x800003E6 | Consumer does not exist                                       | Does not exist                                               | Confirm if the operation is correct                          |
| 0x800003E7 | Topic unchanged                                              | No change                                                    | Confirm if the operation is correct                          |
| 0x800003E8 | Subscribe does not exist                                      | Does not exist                                               | Confirm if the operation is correct                          |
| 0x800003E9 | Offset does not exist                                             | Does not exist                                               | Confirm if the operation is correct                          |
| 0x800003EA | Consumer not ready                                           | Internal error                                               | Report issue                                                 |
| 0x800003EB | Topic subscribed cannot be dropped                           | Being used                                                   | Confirm if the operation is correct                          |
| 0x800003EC | Consumer group being used by some consumer                   | Being used                                                   | Confirm if the operation is correct                          |
| 0x800003ED | Topic must be dropped first                                  | Being used                                                   | Confirm if the operation is correct                          |
| 0x800003EE | Invalid subscribe option                                     | Internal error                                               | Confirm if the operation is correct                          |
| 0x800003EF | Topic being rebalanced                                       | In operation                                                 | Retry                                                        |
| 0x800003F0 | Stream already exists                                        | Already exists                                               | Confirm if the operation is correct                          |
| 0x800003F1 | Stream does not exist                                             | Does not exist                                               | Confirm if the operation is correct                          |
| 0x800003F2 | Invalid stream option                                        | Internal error                                               | Report issue                                                 |
| 0x800003F3 | Stream must be dropped first                                 | Being used                                                   | Confirm if the operation is correct                          |
| 0x800003F5 | Stream temporarily does not support source db having replica > 1 | Exceeding limit                                              | Operation not allowed                                        |
| 0x800003F6 | Too many streams                                             | Exceeding limit                                              | Cannot be modified, code-level restriction                   |
| 0x800003F7 | Cannot write the same stable as other stream                 | Internal error                                               | Report issue                                                 |
| 0x800003F9 | Stream has no stored CREATE statement (created before this feature or metadata missing) | Does not exist                                               | Confirm whether the stream was created on an older version without persisted SQL; recreate the stream if needed |
| 0x8000042E | Failed to load encryption provider   | Failed to load                                               | Confirm if encryptExtDir is configured correctly                          |
| 0x80000480 | index already exists                                         | Already exists                                               | Confirm if the operation is correct                          |
| 0x80000481 | Index does not exist                                          | Does not exist                                               | Confirm if the operation is correct                          |
| 0x80000482 | Invalid sma index option                                     | Internal error                                               | Report issue                                                 |
| 0x80000483 | index already exists                                         | Already exists                                               | Confirm if the operation is correct                          |
| 0x80000484 | Index does not exist                                          | Does not exist                                               | Confirm if the operation is correct                          |
| 0x800004E0 | Encryption algorithm does not exist in the list                         | Does not exist                                               | Confirm if the operation is correct                          |
| 0x800004E1 | Invalid encryption algorithm type, support Symmetric_Ciphers_CBC_mode, Digests, Asymmetric_Ciphers now| Does not exist                                               | Confirm if the operation is correct                          |
| 0x800004E2 | Encryption algorithm already exists, please keep algorithm_id unique| Already exists                                               | Confirm if the operation is correct                          |
| 0x800004E3 | Encryption algorithm type does not match                          | Does not exist                                               | Confirm if the operation is correct                          |
| 0x800004E4 | Invalid encryption algorithm format                          | Input algorithm id is empty                                               | Confirm if the operation is correct                          |
| 0x800004E5 | Encryption algorithm in use                                  | Still in use                                                  | Remove all object which use this algorithm                          |
| 0x800004E6 | Built-in encryption algorithm cannot be dropped             | Dropping a built-in (system preset) encryption algorithm     | Built-in encryption algorithms can not be dropped; only user-defined encryption algorithms can be dropped |
| 0x800004FB | No enabled non-root user with SYSSEC role found                       | SoD policy requires an enabled user with SYSSEC role         | Create or enable a user with SYSSEC role before activating SoD |
| 0x800004FC | No enabled non-root user with SYSAUDIT role found                     | SoD policy requires an enabled user with SYSAUDIT role       | Create or enable a user with SYSAUDIT role before activating SoD |
| 0x800004FD | Operation not allowed in current SoD status                  | The operation is restricted under the current Separation-of-Duty mode | Check if SoD is mandatory and use the appropriate role user for this operation |

#### Bnode

| Error Code | Description                | Possible Error Scenarios or Reasons | Recommended Actions                       |
| ---------- | -------------------------- | ----------------------------------- | ----------------------------------------- |
| 0x80000450 | Bnode already exists       | Already created                     | Check node status                         |
| 0x80000451 | Bnode already deployed     | Already deployed                    | Confirm if correct                        |
| 0x80000452 | Bnode not deployed         | Internal error                      | Report issue                              |
| 0x80000453 | Bnode not there            | Offline                             | Confirm if correct                        |
| 0x80000454 | Bnode not found            | Internal error                      | Report issue                              |
| 0x80000455 | Bnode exec launch failed   | Internal error                      | Report issue                              |
| 0x8000261C | Invalid Bnode option       | Illegal Bnode option value          | Check and correct the Bnode option values |

#### dnode

| Error Code | Description            | Possible Error Scenarios or Reasons | Recommended Actions |
| ---------- | ---------------------- | ----------------------------------- | ------------------- |
| 0x80000408 | Dnode is offline       | Offline                             | Check node status   |
| 0x80000409 | Mnode already deployed | Already deployed                    | Confirm if correct  |
| 0x8000040A | Mnode not found        | Internal error                      | Report issue        |
| 0x8000040B | Mnode not deployed     | Internal error                      | Report issue        |
| 0x8000040C | Qnode already deployed | Already deployed                    | Confirm if correct  |
| 0x8000040D | Qnode not found        | Internal error                      | Report issue        |
| 0x8000040E | Qnode not deployed     | Internal error                      | Report issue        |
| 0x8000040F | Snode already deployed | Already deployed                    | Confirm if correct  |
| 0x80000410 | Snode not found        | Internal error                      | Report issue        |
| 0x80000411 | Snode not deployed     | Already deployed                    | Confirm if correct  |
| 0x8000041A | Encryption keys are not confirmed by the cluster | The node has no confirmed key marker and cannot act as a key source, or its key sync request was rejected | Check that dnode/config/keysync.confirmed exists and matches the keys, and that the authority node dnode 1 is running |
| 0x8000041B | Encryption key sync timeout | The startup key sync did not finish within keySyncStartupTimeout and the local keys were never confirmed by the cluster | Make sure dnode 1 (the node of firstEp) is running and reachable; increase keySyncStartupTimeout if needed |
| 0x8000041C | Local encryption keys do not match the confirmed fingerprint | The local key files were replaced or tampered with, and no reachable authority can correct them | Restore the key files from the `master.bin.bak.<timestamp>` / `derived.bin.bak.<timestamp>` backups; if the new keys are intended, delete keysync.confirmed and restart |
| 0x8000041D | Failed to back up encryption key files | The backup before overwriting the local keys failed, usually due to insufficient disk space or a non-writable directory | Check disk space and permissions on dataDir/dnode/config and restart; the existing keys are not overwritten when the backup fails |
| 0x8000042D | Request does not match the local dnode | FQDN or port in taos.cfg is changed. | Change it back  |

#### vnode

| Error Code | Description                                        | Possible Error Scenarios or Reasons             | Recommended Actions |
|------------| -------------------------------------------------- |-------------------------------------------------| ------------------- |
| 0x80000503 | Invalid vgroup ID                                  | Old client did not update cache, internal error | Report issue        |
| 0x80000512 | No writing privilege                               | No write permission                             | Seek authorization  |
| 0x80000520 | Vnode does not exist                               | Internal error                                  | Report issue        |
| 0x80000521 | Vnode already exists                               | Internal error                                  | Report issue        |
| 0x80000522 | Hash value of table is not in the vnode hash range | Table does not belong to vnode                  | Report issue        |
| 0x80000524 | Invalid table operation                            | Illegal table operation                         | Report issue        |
| 0x80000525 | Column already exists                              | Column already exists when modifying table      | Report issue        |
| 0x80000526 | Column does not exist                              | Column does not exist when modifying table      | Report issue        |
| 0x80000527 | Column is subscribed                               | Column is subscribed, cannot operate            | Report issue        |
| 0x80000529 | Vnode is stopped                                   | Vnode is closed                                 | Report issue        |
| 0x80000530 | Duplicate write request                            | Duplicate write request, internal error         | Report issue        |
| 0x80000531 | Vnode query is busy                                | Query is busy                                   | Report issue        |
| 0x80000540 | Vnode already exists but Dbid does not match             | Internal error                                  | Report issue        |
| 0x80000542 | Exceed max column id                               | ColumnId exceed max num of int16_t              | Check and correct the SQL statement                    |
| 0x80000544 | Vnode is already closed                            | Vnode is already in closed state, cannot be closed again | Report issue   |
| 0x80000545 | Vnode is not in closed state                       | Vnode is not in closed state, cannot perform the operation | Report issue |
| 0x80000548 | Offline split WAL version mismatch                | WAL versions do not match the vnode commit version during offline vgroup split | Manually restore the complete backup taken before the operation and start taosd. Stop all writes, successfully execute `FLUSH DATABASE`, stop taosd again, and take a new backup before retrying the split |

#### tsdb

| Error Code | Error Description                        | Possible Error Scenarios or Reasons                          | Recommended Actions for Users                        |
| ---------- | ---------------------------------------- | ------------------------------------------------------------ | ---------------------------------------------------- |
| 0x80000600 | Invalid table ID to write                | Writing to a non-existent table                              | Restart the client                                   |
| 0x80000602 | Invalid table schema version             | Table schema version is outdated, internal error             | No action needed, automatic internal update          |
| 0x80000603 | Table already exists                     | Table already exists                                         | Report the issue                                     |
| 0x80000604 | Invalid configuration                    | Internal error                                               | Report the issue                                     |
| 0x80000605 | Init failed                              | Startup failure                                              | Report the issue                                     |
| 0x8000060B | Timestamp is out of range                | Writing time range is out of bounds                          | Report the issue, check application write time logic |
| 0x8000060C | Submit message is messed up              | Message error, possibly due to client-server incompatibility | Report the issue                                     |
| 0x80000618 | Table does not exist                     | Table already exists                                         | Report the issue                                     |
| 0x80000619 | Supertable already exists                | Supertable already exists                                    | Report the issue                                     |
| 0x8000061A | Supertable does not exist                | Supertable does not exist                                    | Report the issue                                     |
| 0x8000061B | Invalid table schema version             | Same as TSDB_CODE_TDB_IVD_TB_SCHEMA_VERSION                  | Report the issue                                     |
| 0x8000061D | Table already exists in other supertable | Table exists, but belongs to another supertable              | Check write application logic                        |

#### query

| Error Code | Error Description                    | Possible Error Scenarios or Reasons                                                                                                                                                                                                                                                                | Recommended Actions for Users                                                                                                                                                                                                                                                                                                    |
|------------| ------------------------------------ |----------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------|----------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------|
| 0x80000700 | Invalid query handle                 | Current query handle does not exist                                                                                                                                                                                                                                                                | Preserve the scene and logs, report issue on GitHub                                                                                                                                                                                                                                                                              |
| 0x80000709 | Multiple retrieval of this query     | Current subquery is already in progress                                                                                                                                                                                                                                                            | Preserve the scene and logs, report issue on GitHub                                                                                                                                                                                                                                                                              |
| 0x8000070A | Too many groups/time window in query | Number of groups or windows in query results exceeds the limit                                                                                                                                                                                                                                     | Adjust the query statement to ensure the number of groups and windows does not exceed the limit                                                                                                                                                                                                                                  |
| 0x8000070D | System error                         | Error returned by underlying system API                                                                                                                                                                                                                                                            | Preserve the scene and logs, report issue on GitHub                                                                                                                                                                                                                                                                              |
| 0x80000720 | Scheduler does not exist                  | Client information for the current subquery does not exist                                                                                                                                                                                                                                         | Preserve the scene and logs, report issue on GitHub                                                                                                                                                                                                                                                                              |
| 0x80000721 | Task does not exist                       | Subquery does not exist                                                                                                                                                                                                                                                                            | Preserve the scene and logs, report issue on GitHub                                                                                                                                                                                                                                                                              |
| 0x80000722 | Task already exist                   | Subquery already exists                                                                                                                                                                                                                                                                            | Preserve the scene and logs, report issue on GitHub                                                                                                                                                                                                                                                                              |
| 0x80000729 | Task message error                   | Query message error                                                                                                                                                                                                                                                                                | Preserve the scene and logs, report issue on GitHub                                                                                                                                                                                                                                                                              |
| 0x8000072B | Task status error                    | Subquery status error                                                                                                                                                                                                                                                                              | Preserve the scene and logs, report issue on GitHub                                                                                                                                                                                                                                                                              |
| 0x8000072F | Job does not exist                        | Query JOB no longer exists                                                                                                                                                                                                                                                                         | Preserve the scene and logs, report issue on GitHub                                                                                                                                                                                                                                                                              |
| 0x80000739 | Query memory upper limit is reached  | Single query memory upper limit is reached                                                                                                                                                                                                                                                         | Modify memory upper limit size or optimize SQL                                                                                                                                                                                                                                                                                   |
| 0x8000073A | Query memory exhausted               | Query memory in dnode is exhausted                                                                                                                                                                                                                                                                 | Limit concurrent queries or add more physical memory                                                                                                                                                                                                                                                                             |
| 0x8000073B | Timeout for long time no fetch       | Query without fetch for a long time                                                                                                                                                                                                                                                                | Correct application to fetch data asap                                                                                                                                                                                                                                                                                           |
| 0x8000073C | Memory pool not initialized          | Memory pool not initialized in dnode                                                                                                                                                                                                                                                               | Confirm if the switch queryUseMemoryPool is enabled; if queryUseMemoryPool is already enabled, check if the server meets the basic conditions for enabling the memory pool: 1. The total available system memory is not less than 5GB; 2. The available system memory after deducting the reserved portion is not less than 4GB. |
| 0x8000073D | Alter minReservedMemorySize failed because there is not enough available system memory | Failed to update minReservedMemorySize                                                                                                                                                                                                                                                             | Check current system memory: 1. Total available system memory should not be less than 5G; 2. Available system memory after deducting reserved portion should not be less than 4G                                                                                                                                                 |
| 0x8000073E | Duplicate timestamp not allowed in count/event/state window                                          | Duplicate timestamps in the window's input primary key column. When querying supertables with count/event/state window, all subtable data will be sorted by timestamp and merged into one timeline for calculation, which may result in duplicate timestamps, causing errors in some calculations. | Ensure there are no duplicate timestamp data in subtables when querying supertables using count/event/state window.                                                                                                                                                                                                              |
| 0x80000741 | VSTB slotId not found for column     | Failed to map a source column to a virtual table slotId during query execution                                                                                                                                                                                                                    | Preserve the scene and logs, report issue on GitHub                                                                                                                                                                                                                                                                              |
| 0x80000742 | Window state not found               | Query execution failed to find the expected window state by its window key, which usually indicates an inconsistency in executor-side window state management.                                                                                                                                 | Preserve the scene and logs, report issue on GitHub                                                                                                                                                                                                                                                                              |
| 0x80000743 | Virtual table two-pass rescan stalled | The phase-2 rescan of a virtual table two-pass query (e.g. PERCENTILE) produced no data for a long time, which usually means the remote rescan task is stuck or died unexpectedly.                                                                                                                            | Preserve the scene and logs, report issue on GitHub                                                                                                                                                                                                                                                                              |
| 0x80000744 | Invalid correlation node             | A correlated-subquery node does not satisfy its data contract.                                                                                                                                                                                                                                   | Preserve the scene and logs, report issue on GitHub                                                                                                                                                                                                                                                                              |
| 0x80000745 | Correlated subquery active call limit exceeded | Too many correlated subquery calls are active for one root query on this node. | Reduce concurrent correlated subquery work. |
| 0x80000746 | Correlated subquery blocking call limit exceeded | The node has reached its limit for additional blocking correlated subquery calls. | Retry when query load is lower. |
| 0x80000747 | Invalid block handoff plan: mode not decided or inconsistent | The block handoff mode of the plan is not decided or is inconsistent | Report the issue to developers |
| 0x80000748 | Operator does not implement block handoff | An operator in the plan does not implement block handoff | Report the issue to developers |
| 0x80000749 | Block handoff requires same-process execution | Block handoff requires same-process execution, but the parallel plan crosses processes | Report the issue to developers |
| 0x8000074A | Block handoff is not allowed in stream execution | Block handoff is not allowed in stream execution | Report the issue to developers |
| 0x8000074B | Block handoff protocol mismatch | The block handoff producer and consumer protocols do not match | Report the issue to developers |

#### grant

| Error Code | Description                         | Possible Error Scenarios or Reasons                    | Recommended Actions for Users                                |
| ---------- | ----------------------------------- | ------------------------------------------------------ | ------------------------------------------------------------ |
| 0x80000800 | License expired                     | License period expired                                 | Check license information, contact delivery for updated license code |
| 0x80000801 | DNode creation limited by license   | Number of Dnodes exceeds license limit                 | Check license information, contact delivery for updated license code |
| 0x80000802 | Account creation limited by license | Number of accounts exceeds license limit               | Check license information, contact delivery for updated license code |
| 0x80000803 | Time-Series limited by license      | Number of time-series exceeds license limit            | Check license information, contact delivery for updated license code |
| 0x80000804 | DB creation limited by license      | Number of databases exceeds license limit              | Check license information, contact delivery for updated license code |
| 0x80000805 | User creation limited by license    | Number of users exceeds license limit                  | Check license information, contact delivery for updated license code |
| 0x80000806 | Conn creation limited by license    | Number of connections exceeds license limit            | Not limited yet, contact delivery for inspection             |
| 0x80000807 | Stream creation limited by license  | Number of streams exceeds license limit                | Not limited yet, contact delivery for inspection             |
| 0x80000808 | Write speed limited by license      | Write speed exceeds license limit                      | Not limited yet, contact delivery for inspection             |
| 0x80000809 | Storage capacity limited by license | Storage capacity exceeds license limit                 | Check license information, contact delivery for updated license code |
| 0x8000080A | Query time limited by license       | Number of queries exceeds license limit                | Not limited yet, contact delivery for inspection             |
| 0x8000080B | CPU cores limited by license        | Number of CPU cores exceeds license limit              | Not limited yet, contact delivery for inspection             |
| 0x8000080C | STable creation limited by license  | Number of supertables exceeds license limit            | Check license information, contact delivery for updated license code |
| 0x8000080D | Table creation limited by license   | Number of subtables/basic tables exceeds license limit | Check license information, contact delivery for updated license code |

#### sync

| Error Code | Description                  | Possible Error Scenarios or Reasons                          | Recommended Actions for Users                                |
| ---------- | ---------------------------- | ------------------------------------------------------------ | ------------------------------------------------------------ |
| 0x80000903 | Sync timeout                 | Scenario 1: Leader switch occurred, old leader node started negotiation but not yet agreed, leading to timeout. Scenario 2: Follower node response timeout, causing negotiation timeout. | Check cluster status, e.g., `show vgroups`. Check server logs and network conditions between server nodes. |
| 0x8000090C | Sync leader is unreachable   | Scenario 1: During leader election. Scenario 2: Client request routed to follower node, and redirection failed. Scenario 3: Client or server network configuration error. | Check cluster status, network configuration, application access status, etc. Check server logs and network conditions between server nodes. |
| 0x8000090F | Sync new config error        | Member configuration change error                            | Internal error, user cannot intervene                        |
| 0x80000911 | Sync not ready to propose    | Scenario 1: Recovery not completed                           | Check cluster status, e.g., `show vgroups`. Check server logs and network conditions between server nodes. |
| 0x80000914 | Sync leader is restoring     | Scenario 1: Leader switch occurred, leader is replaying logs | Check cluster status, e.g., `show vgroups`. Check server logs and observe recovery progress. |
| 0x80000915 | Sync invalid snapshot msg    | Incorrect snapshot replication message                       | Server internal error                                        |
| 0x80000916 | Sync buffer is full          | Scenario 1: High concurrency of client requests, exceeding server's processing capacity, or due to severe lack of network and CPU resources, or network connection issues. | Check cluster status, system resource usage (e.g., disk IO, CPU, network), and network connections between nodes. |
| 0x80000917 | Sync write stall             | Scenario 1: State machine execution blocked, e.g., due to system busyness, severe lack of disk IO resources, or write failures. | Check cluster status, system resource usage (e.g., disk IO and CPU), and whether there were write failures. |
| 0x80000918 | Sync negotiation win is full | Scenario 1: High concurrency of client requests, exceeding server's processing capacity, or due to severe lack of network and CPU resources, or network connection issues. | Check cluster status, system resource usage (e.g., disk IO, CPU, network), and network connections between nodes. |
| 0x800009FF | Sync internal error          | Other internal errors                                        | Check cluster status, e.g., `show vgroups`                   |

#### tq

| Error Code | Description               | Possible Scenarios or Reasons                                | Recommended Actions for Users          |
| ---------- | ------------------------- | ------------------------------------------------------------ | -------------------------------------- |
| 0x80000A0C | TQ table schema not found | The table does not exist when consuming data                 | Internal error, not passed to users    |
| 0x80000A0D | TQ no committed offset    | Consuming with offset reset = none, and no previous offset on server | Set offset reset to earliest or latest |

#### wal

| Error Code | Description           | Possible Scenarios or Reasons                   | Recommended Actions for Users |
| ---------- | --------------------- | ----------------------------------------------- | ----------------------------- |
| 0x80001001 | WAL file is corrupted | WAL file damaged                                | Internal server error         |
| 0x80001003 | WAL invalid version   | Requested log version exceeds current log range | Internal server error         |
| 0x80001005 | WAL log does not exist     | Requested log record does not exist             | Internal server error         |
| 0x80001006 | WAL checksum mismatch | Scenario: WAL file damaged                      | Internal server error         |
| 0x80001007 | WAL log incomplete    | Log file has been lost or damaged               | Internal server error         |

#### tfs

| Error Code | Description                      | Possible Scenarios or Reasons                        | Recommended Actions for Users                                |
| --------- | -------------------------------- | ---------------------------------------------------- | ------------------------------------------------------------ |
| 0x80002201 | TFS invalid configuration        | Incorrect multi-tier storage configuration           | Check if the configuration is correct                        |
| 0x80002202 | TFS too many disks on one level  | Incorrect multi-tier storage configuration           | Check if the number of disks on one level exceeds the maximum limit |
| 0x80002203 | TFS duplicate primary mount disk | Incorrect multi-tier storage configuration           | Check if the configuration is correct                        |
| 0x80002204 | TFS no primary mount disk        | Incorrect multi-tier storage configuration           | Check if the configuration is correct                        |
| 0x80002205 | TFS no disk mount on tire        | Incorrect multi-tier storage configuration           | Check if the configuration is correct                        |
| 0x80002208 | No disk available on a tier.     | TFS internal error, often occurs when disks are full | Add more disks to expand capacity                            |

#### catalog

| Error Code | Description                      | Possible Error Scenarios or Reasons   | Suggested Actions for Users                                  |
| ---------- | -------------------------------- | ------------------------------------- | ------------------------------------------------------------ |
| 0x80002400 | catalog internal error           | Internal error in catalog             | Preserve the scene and logs, report issue on GitHub          |
| 0x80002401 | catalog invalid input parameters | Incorrect input parameters in catalog | Preserve the scene and logs, report issue on GitHub          |
| 0x80002402 | catalog is not ready             | Catalog not fully initialized         | Preserve the scene and logs, report issue on GitHub          |
| 0x80002403 | catalog system error             | System error in catalog               | Preserve the scene and logs, report issue on GitHub          |
| 0x80002404 | Database is dropped              | Database cache deleted                | Preserve the scene and logs, report issue on GitHub          |
| 0x80002405 | catalog is out of service        | Catalog module has exited             | Preserve the scene and logs, report issue on GitHub          |
| 0x80002550 | Invalid msg order                | Incorrect message order               | Preserve the scene and logs, report issue on GitHub          |
| 0x80002501 | Job status error                 | Incorrect job status                  | Preserve the scene and logs, report issue on GitHub          |
| 0x80002502 | scheduler internal error         | Internal error in scheduler           | Preserve the scene and logs, report issue on GitHub          |
| 0x80002504 | Task timeout                     | Subtask timeout                       | Preserve the scene and logs, report issue on GitHub          |
| 0x80002505 | Job is dropping                  | Task being or already canceled        | Check if there was a manual or application interruption of the current task |

#### parser

| Error Code | Description                                                                                            | Possible Error Scenarios or Reasons                                        | Suggested Actions for Users                                  |
|------------|--------------------------------------------------------------------------------------------------------|----------------------------------------------------------------------------| ------------------------------------------------------------ |
| 0x80002600 | syntax error near                                                                                      | SQL syntax error                                                           | Check and correct the SQL statement                          |
| 0x80002601 | Incomplete SQL statement                                                                               | Incomplete SQL statement                                                   | Check and correct the SQL statement                          |
| 0x80002602 | Invalid column name                                                                                    | Illegal or non-existent column name                                        | Check and correct the SQL statement                          |
| 0x80002603 | Table does not exist                                                                                   | Table does not exist                                                       | Check and confirm the existence of the table in the SQL statement |
| 0x80002604 | Column ambiguously defined                                                                             | Column (alias) redefined                                                   | Check and correct the SQL statement                          |
| 0x80002605 | Invalid value type                                                                                     | Illegal constant value                                                     | Check and correct the SQL statement                          |
| 0x80002608 | Aggregation is not allowed here                                                                           | Aggregation function used in illegal clause                                | Check and correct the SQL statement                          |
| 0x80002609 | ORDER BY item must be the number of a SELECT-list expression                                           | Illegal position specified in Order by                                     | Check and correct the SQL statement                          |
| 0x8000260A | Not a GROUP BY expression                                                                              | Illegal group by statement                                                 | Check and correct the SQL statement                          |
| 0x8000260B | Not a valid SELECT expression | Illegal | Check and correct the SQL statement |
| 0x8000260C | Not a single-group group function                                                                      | Illegal use of column and function                                         | Check and correct the SQL statement                          |
| 0x8000260D | Tag count does not match                                                                               | Mismatched number of tag columns                                           | Check and correct the SQL statement                          |
| 0x8000260E | Invalid tag name                                                                                       | Invalid or non-existent tag name                                           | Check and correct the SQL statement                          |
| 0x80002610 | Value is too long                                                                                      | Value length exceeds limit                                                 | Check and correct the SQL statement or API parameters        |
| 0x80002611 | Password too short or empty                                                                            | Password is empty or less than 8 chars                                     | Use a valid password                                         |
| 0x80002612 | Port should be an integer that is less than 65535 and greater than 0                                   | Illegal port number                                                        | Check and correct the port number                            |
| 0x80002613 | Endpoint should be in the format of 'fqdn:port'                                                        | Incorrect address format                                                   | Check and correct the address information                    |
| 0x80002614 | This statement is no longer supported                                                                  | Feature has been deprecated                                                | Refer to the feature documentation                           |
| 0x80002615 | Interval too small                                                                                     | Interval value exceeds the allowed minimum                                 | Change the INTERVAL value                                    |
| 0x80002616 | Database not specified                                                                                 | Database not specified                                                     | Specify the database for the current operation               |
| 0x80002617 | Invalid identifier name                                                                                | Illegal or invalid length ID                                               | Check the names of related libraries, tables, columns, TAGs, etc. in the statement |
| 0x80002618 | Corresponding supertable not in this db                                                                | Supertable does not exist                                                  | Check if the corresponding supertable exists in the database |
| 0x80002619 | Invalid database option                                                                                | Illegal database option value                                              | Check and correct the database option values                 |
| 0x8000261A | Invalid table option                                                                                   | Illegal table option value                                                 | Check and correct the table option values                    |
| 0x80002624 | GROUP BY and WINDOW-clause cannot be used together                                                     | Group by and window cannot be used together                                | Check and correct the SQL statement                          |
| 0x80002627 | Aggregate functions do not support nesting                                                             | Functions do not support nested use                                        | Check and correct the SQL statement                          |
| 0x80002628 | STATE_WINDOW is only supported on integer/bool/varchar columns                                               | Unsupported STATE_WINDOW data type                                         | Check and correct the SQL statement                          |
| 0x80002629 | Invalid STATE_WINDOW column specification                                                              | Invalid STATE_WINDOW column specification                                  | Check and correct the SQL statement                          |
| 0x8000262A | STATE_WINDOW is not supported for super table queries                                                          | STATE_WINDOW not supported for supertable                                  | Check and correct the SQL statement                          |
| 0x8000262B | SESSION gap should be fixed time window, and greater than 0                                            | Illegal SESSION window value                                               | Check and correct the SQL statement                          |
| 0x8000262C | SESSION is only supported on the primary timestamp column                                                       | Illegal SESSION window column                                              | Check and correct the SQL statement                          |
| 0x8000262D | Interval offset cannot be negative                                                                     | Illegal INTERVAL offset value                                              | Check and correct the SQL statement                          |
| 0x8000262E | Cannot use 'year' as offset when interval is 'month'                                                   | Illegal INTERVAL offset unit                                               | Check and correct the SQL statement                          |
| 0x8000262F | Interval offset should be shorter than interval                                                        | Illegal INTERVAL offset value                                              | Check and correct the SQL statement                          |
| 0x80002630 | Sliding is not supported when the interval is a natural month/year                                           | Illegal sliding unit                                                       | Check and correct the SQL statement                          |
| 0x80002631 | Sliding value must not be larger than the interval value                                                        | Illegal sliding value                                                      | Check and correct the SQL statement                          |
| 0x80002632 | Sliding value cannot be less than 1% of interval value                                                 | Illegal sliding value                                                      | Check and correct the SQL statement                          |
| 0x80002633 | Only one tag if there is a json tag                                                                    | Only single JSON tag column supported                                      | Check and correct the SQL statement                          |
| 0x80002634 | Query block has incorrect number of result columns                                                     | Mismatched number of columns                                               | Check and correct the SQL statement                          |
| 0x80002635 | Incorrect TIMESTAMP value                                                                              | Illegal primary timestamp column value                                     | Check and correct the SQL statement                          |
| 0x80002637 | soffset/offset cannot be less than 0                                                                  | Illegal soffset/offset value                                               | Check and correct the SQL statement                          |
| 0x80002638 | slimit/soffset are only available for PARTITION/GROUP BY query                                             | slimit/soffset only supported for PARTITION BY/GROUP BY statements         | Check and correct the SQL statement                          |
| 0x80002639 | Invalid topic query                                                                                    | Unsupported TOPIC query                                                    |                                                              |
| 0x8000263A | Cannot drop supertable in batch                                                                        | Batch deletion of supertables not supported                                | Check and correct the SQL statement                          |
| 0x8000263B | Start(end) time of query range required or time range too large                                        | Window count exceeds limit                                                 | Check and correct the SQL statement                          |
| 0x8000263C | Duplicated column names                                                                                | Duplicate column names                                                     | Check and correct the SQL statement                          |
| 0x8000263D | Tags length exceeds max length                                                                         | tag value length exceeds maximum supported range                           | Check and correct the SQL statement                          |
| 0x8000263E | Row length exceeds max length                                                                          | Row length check and correct SQL statement                                 | Check and correct the SQL statement                          |
| 0x8000263F | Illegal number of columns                                                                              | Incorrect number of columns                                                | Check and correct the SQL statement                          |
| 0x80002640 | Too many columns                                                                                       | Number of columns exceeds limit                                            | Check and correct the SQL statement                          |
| 0x80002641 | First column must be timestamp                                                                         | The first column must be the primary timestamp column                      | Check and correct the SQL statement                          |
| 0x80002642 | Invalid binary/nchar column/tag length                                                                 | Incorrect length for binary/nchar                                          | Check and correct the SQL statement                          |
| 0x80002643 | Invalid number of tag columns                                                                          | Incorrect number of tag columns                                            | Check and correct the SQL statement                          |
| 0x80002644 | Permission denied                                                                                      | Permission error                                                           | Check and confirm user permissions                           |
| 0x80002645 | Invalid stream query                                                                                   | Illegal stream statement                                                   | Check and correct the SQL statement                          |
| 0x80002646 | Invalid _c0 or_rowts expression                                                                        | Illegal use of _c0 or_rowts                                                | Check and correct the SQL statement                          |
| 0x80002647 | Invalid timeline function                                                                              | Function depends on non-existent primary timestamp                         | Check and correct the SQL statement                          |
| 0x80002648 | Invalid password                                                                                       | Password does not meet standards                                           | Check and change the password                                |
| 0x80002649 | Invalid alter table statement                                                                          | Illegal modify table statement                                             | Check and correct the SQL statement                          |
| 0x8000264A | Primary timestamp column cannot be dropped                                                             | Primary timestamp column cannot be deleted                                 | Check and correct the SQL statement                          |
| 0x8000264B | Only binary/nchar column length could be modified, and the length can only be increased, not decreased | Illegal column modification                                                | Check and correct the SQL statement                          |
| 0x8000264C | Invalid tbname pseudocolumn                                                                            | Illegal use of tbname column                                               | Check and correct the SQL statement                          |
| 0x8000264D | Invalid function name                                                                                  | Illegal function name                                                      | Check and correct the function name                          |
| 0x8000264E | Comment too long                                                                                       | Comment length exceeds limit                                               | Check and correct the SQL statement                          |
| 0x8000264F | Function(s) only allowed in SELECT list, cannot mixed with non scalar functions or columns             | Illegal mixing of functions                                                | Check and correct the SQL statement                          |
| 0x80002650 | Window query not supported, since no valid timestamp column included in the result of subquery         | Window query depends on non-existent primary timestamp column              | Check and correct the SQL statement                          |
| 0x80002651 | No columns can be dropped                                                                              | Essential columns cannot be deleted                                        | Check and correct the SQL statement                          |
| 0x80002652 | Only tags can be of the JSON type                                                                              | Normal columns do not support JSON type                                    | Check and correct the SQL statement                          |
| 0x80002655 | The DELETE statement must have a definite time window range                                            | Illegal WHERE condition in DELETE statement                                | Check and correct the SQL statement                          |
| 0x80002656 | The REDISTRIBUTE VGROUP statement only supports 1 to 3 dnodes                                           | Illegal number of DNODEs specified in REDISTRIBUTE VGROUP                  | Check and correct the SQL statement                          |
| 0x80002657 | Fill not allowed                                                                                       | Function does not allow FILL feature                                       | Check and correct the SQL statement                          |
| 0x80002658 | Invalid windows pc                                                                                     | Illegal use of window pseudocolumn                                         | Check and correct the SQL statement                          |
| 0x80002659 | Window not allowed                                                                                     | Function cannot be used in window                                          | Check and correct the SQL statement                          |
| 0x8000265A | Function is not supported in stream query                                                              | Function cannot be used in stream computation                              | Check and correct the SQL statement                          |
| 0x8000265B | Group by is not allowed                                                                                   | Function cannot be used in grouping                                        | Check and correct the SQL statement                          |
| 0x8000265D | Invalid interp clause                                                                                  | Illegal INTERP or related statement                                        | Check and correct the SQL statement                          |
| 0x8000265E | Not a valid function in window                                                                          | Illegal window statement                                                   | Check and correct the SQL statement                          |
| 0x8000265F | Only a single table is supported                                                                              | Function only supported in single table queries                            | Check and correct the SQL statement                          |
| 0x80002660 | Invalid sma index                                                                                      | Illegal creation of SMA statement                                          | Check and correct the SQL statement                          |
| 0x80002661 | Invalid SELECT expression | Invalid query | Check and correct the SQL |
| 0x80002662 | Failed to get table info                                                                                 | Failed to retrieve table metadata information                              | Preserve the scene and logs, report issue on GitHub          |
| 0x80002663 | Not unique table/alias                                                                                 | Table name (alias) conflict                                                | Check and correct the SQL statement                          |
| 0x80002664 | Join requires valid time-series input                                                                  | Unsupported JOIN query without primary timestamp column output in subquery | Check and correct the SQL statement                          |
| 0x80002665 | The _TAGS pseudocolumn can only be used for subtable and supertable queries                            | Illegal tag column query                                                   | Check and correct the SQL statement                          |
| 0x80002666 | Subquery does not output primary timestamp column                                                      | Check and correct the SQL statement                                        |                                                              |
| 0x80002667 | Invalid usage of expr: %s                                                                              | Illegal expression                                                         | Check and correct the SQL statement                          |
| 0x80002687 | True_for duration cannot be negative                                                                   | Use negative value as true_for duration                                    | Check and correct the SQL statement                          |
| 0x80002688 | Cannot use 'year' or 'month' as true_for duration                                                      | Use year or month as true_for_duration                                     | Check and correct the SQL statement                          |
| 0x80002689 | Invalid using cols function                                                                            | Illegal using cols function                                                | Check and correct the SQL statement                          |
| 0x8000268A | cols function's first param must be a select function that outputs a single row                        | The first parameter of the cols function should be a selection function    | Check and correct the SQL statement                          |
| 0x8000268B | Invalid using alias for cols function                                                                  | Illegal cols function alias                                                | Check and correct the SQL statement                          |
| 0x8000268C | Join primary key column must be of timestamp type                                                      | Join primary key data type error                                           | Check and correct the SQL statement                          |
| 0x8000268D | Invalid virtual table's ref column                                                                     | Create/Update Virtual table using incorrect data source column             | Check and correct the SQL statement                          |
| 0x8000268E | Invalid table type                                                                                     | Incorrect Table type                                                       | Check and correct the SQL statement                          |
| 0x8000268F | Invalid ref column type                                                                                | Virtual table's column type and data source column's type are different    | Check and correct the SQL statement                          |
| 0x80002690 | Cannot create a child table using a virtual super table                                                           | Create non-virtual child table using virtual super table                   | Check and correct the SQL statement                          |
| 0x80002696 | Invalid sliding offset                                                                                 | Invalid sliding offset                                                     | Check and correct the SQL statement                          |
| 0x80002697 | Invalid interval offset                                                                                | Invalid interval offset                                                    | Check and correct the SQL statement                          |
| 0x80002698 | Invalid extend value                                                                                   | Invalid extend value                                                       | Check and correct the SQL statement                          |
| 0x80002699 | Algorithm ID too long, max length is 63 character                                                      | Invalid algorithm id value                                                 | Check and correct the SQL statement                          |
| 0x8000269A | Algorithm name too long, max length is 63 character                                                    | Invalid algorithm name value                                               | Check and correct the SQL statement                          |
| 0x8000269B | Algorithm description too long, max length is 127 character                                            | Invalid algorithm description value                                        | Check and correct the SQL statement                          |
| 0x8000269C | Algorithm type too long, max length is 63 character                                                    | Invalid algorithm type value                                               | Check and correct the SQL statement                          |
| 0x8000269D | Algorithm OpenSSL name too long, max length is 63 character                                            | Invalid algorithm OpenSSL name value                                       | Check and correct the SQL statement                          |
| 0x8000269E | Duplicate option                                                                                      | Option is only allowed to appear once but appeared twice or more           | Check and correct the SQL statement                          |
| 0x8000269F | Invalid option value                                                                                   | Invalid option value                                                       | Check and correct the SQL statement                          |
| 0x800026A0 | Option value too long                                                                                  | Option value too long                                                      | Check and correct the SQL statement                          |
| 0x800026A1 | Option value too short                                                                                 | Option value too short                                                     | Check and correct the SQL statement                          |
| 0x800026A2 | Option value too big                                                                                   | Option value too big                                                       | Check and correct the SQL statement                          |
| 0x800026A3 | Option value too small                                                                                 | Option value too small                                                     | Check and correct the SQL statement                          |
| 0x800026A4 | More than 1 column returned in subquery as expr | A scalar subquery projects more than one column | Project only one column |
| 0x800026A5 | More than 1 row returned in subquery as expr | A correlated value causes the scalar subquery to return multiple rows | Check its filter, or use a valid aggregate, ordering, and LIMIT to bound the result |
| 0x800026A6 | Not supported subquery as expr | The query uses an unsupported correlated form, such as correlated IN, EXISTS, ANY, or ALL | Check the supported query forms and revise the SQL |
| 0x800026A7 | Current sql does not support subquery as expr | A scalar subquery appears in an unsupported stream, subscription, DDL, or DML statement | Use a supported query entry point |
| 0x800026A8 | Expr subquery not supported in current clause | A scalar subquery appears in a clause that does not support it | Move the expression to a supported position and check existing clause rules |
| 0x800026A9 | Expr subquery not supported in current query policy | The current query policy does not support correlated scalar subqueries | Use queryPolicy 1, 2, or 3 |
| 0x800026AA | Aggregate functions cannot be used for sorting in non-aggregate queries                                | Invalid ORDER BY clause clause                                             | Check and correct the SQL statement                          |
| 0x800026AB | TRUE_FOR COUNT must be a non-negative integer not exceeding INT32_MAX                                  | The value for COUNT in a TRUE_FOR expr is invalid                          | Check and correct the SQL statement                          |
| 0x800026AC | Invalid fill mode | Using fill(near) mode in interval window | Use supported fill modes for interval window |
| 0x800026AD | Invalid fill values | Incorrect use of fill values parameter | Use the correct fill mode with fill values parameter |
| 0x800026AE | Invalid surrounding time values | Incorrect surrounding time value provided | Use correct and valid time range and time unit  |
| 0x800026AF | Invalid offset unit                                                                                    | Invalid time unit used in offset clause                                    | Check and correct the SQL statement                          |
| 0x800026B0 | Invalid offset value                                                                                   | Invalid offset value in time window                                        | Check and correct the SQL statement                          |
| 0x800026B1 | WHERE clause cannot reference EXTERNAL_WINDOW column                                                   | The WHERE clause references a column from the EXTERNAL_WINDOW subquery alias | Move the filter condition to the SELECT list or use HAVING, do not reference EXTERNAL_WINDOW columns in WHERE |
| 0x800026B2 | Invalid or unsupported timezone                                                                        | Invalid or unsupported timezone string or ambiguous timezone abbreviation  | Check the timezone configuration or SQL timezone parameter   |
| 0x800026B3 | Invalid firstDayOfWeek                                                                                 | firstDayOfWeek must be an integer in the range 0-6                        | Check and correct the firstDayOfWeek value in the SQL statement |
| 0x800026B4 | Function does not support DISTINCT                                                                     | DISTINCT used with an unsupported function, with `*`, or with an unsupported window such as ANOMALY_WINDOW | Only COUNT/SUM/AVG/MIN/MAX support DISTINCT; use a supported window type |
| 0x800026B5 | Window function is not allowed in this clause                                                          | Window function appears in an illegal clause                               | Move the window function to SELECT or ORDER BY                |
| 0x800026B6 | Window function requires ORDER BY                                                                      | Window function uses a form that requires ordering but no ORDER BY is present | Add ORDER BY to the window specification                      |
| 0x800026B7 | Referenced window name is not defined                                                                  | The named window referenced by OVER does not exist                         | Define the window name in the current query block             |
| 0x800026B8 | Duplicate window name                                                                                  | More than one WINDOW item uses the same name                               | Rename one of the WINDOW definitions                          |
| 0x800026B9 | RANGE offset frame requires exactly one ORDER BY expression                                            | RANGE frame with offset has multiple ORDER BY expressions                  | Reduce ORDER BY to one expression for this RANGE frame        |
| 0x800026BA | Invalid window frame bound                                                                             | The frame start or end bound is invalid                                    | Fix the frame boundary to a valid PRECEDING/FOLLOWING form    |
| 0x800026BB | Invalid window function argument                                                                       | Window function argument is invalid or out of range                        | Correct the function argument count, type, or value           |
| 0x800026BC | Invalid window function argument                                                                       | Window function argument is invalid or out of range                        | Correct the function argument count, type, or value           |
| 0x800026BD | The DELETE column filter only supports simple comparison predicates on a single column                 | The DELETE column filter contains a function, cross-column comparison or subquery | Rewrite it as a simple comparison between one column and a constant |
| 0x800026BE | The DELETE statement does not support OR between time range, tag and column filter conditions          | The top-level WHERE uses OR across time, tag and ordinary column conditions | Split into several DELETE statements, or rewrite using AND     |
| 0x800026BF | The DELETE column filter is not supported on tables with composite primary key                         | A composite primary key allows several rows to share one timestamp         | Not supported for now, delete by time range instead            |
| 0x800026C0 | Too many discrete ranges generated by the DELETE column filter, please narrow the condition            | Matched rows are too scattered, exceeding the generated range limit        | Narrow the time range or the filter and delete in batches      |
| 0x800026C1 | Correlated subquery table reference not found                                                          | The outer table reference used by a correlated subquery was not registered | Preserve the SQL and logs, and report the issue              |
| 0x800026C2 | Correlated subquery binding scope is not visible                                                       | The binding scope is neither the current query block nor an ancestor       | Preserve the SQL and logs, and report the issue              |
| 0x800026C3 | Correlated subquery scope not found                                                                    | The query refers to a correlation scope that does not exist                | Preserve the SQL and logs, and report the issue              |
| 0x800026C4 | Correlated subquery binding not found                                                                  | The query refers to a correlation binding that does not exist              | Preserve the SQL and logs, and report the issue              |
| 0x800026C5 | Correlated subquery expression scope mismatch                                                         | The subquery expression ID differs from the recorded scope expression ID   | Preserve the SQL and logs, and report the issue              |
| 0x800026C6 | Correlated subquery has no outer bindings                                                              | A subquery marked as correlated has no outer bindings                      | Preserve the SQL and logs, and report the issue              |
| 0x800026C7 | Invalid correlated aggregate binding source                                                           | The lifted aggregate binding source is missing or is not a column node     | Preserve the SQL and logs, and report the issue              |
| 0x800026C8 | Correlated aggregate owner is not a SELECT query                                                       | The lifted aggregate owner is not a SELECT query block                     | Preserve the SQL and logs, and report the issue              |
| 0x800026C9 | Correlated aggregate owner clause not found                                                           | The lifted aggregate owner clause cannot be determined                     | Preserve the SQL and logs, and report the issue              |
| 0x800026E8 | Virtual table two-pass scan is not supported for this query                                            | A repeat-scan function (e.g. PERCENTILE) on a virtual table whose plan shape is unsupported: the aggregate/window is not directly above the virtual scan (PROJECT/JOIN/SORT/PARTITION in between), or the origin is an external (federated) table | Rewrite the query so the aggregate/window sits directly on the virtual table |
| 0x800026E9 | limit cannot be less than 0                                                                            | Illegal limit value                                                        | Check and correct the SQL statement                          |
| 0x800026EA | ARCHIVE only supports INSERT INTO SELECT into a single existing child table                            | ARCHIVE is used on a target other than a child table, or with VALUES, FILE or automatic table creation | Write into a single existing child table with INSERT INTO ... ARCHIVE SELECT |
| 0x800026FF | Parser internal error                                                                                  | Internal error in parser                                                   | Preserve the scene and logs, report issue on GitHub          |
| 0x80002700 | Planner internal error                                                                                 | Internal error in planner                                                  | Preserve the scene and logs, report issue on GitHub          |
| 0x80002701 | Expect ts equal                                                                                        | JOIN condition validation failed                                           | Preserve the scene and logs, report issue on GitHub          |
| 0x80002702 | Cross join is not supported                                                                            | CROSS JOIN not supported                                                   | Check and correct the SQL statement                          |
| 0x80002704 | Planner slot key not found                                                                             | Planner cannot find slotId during making physic plan                       | Preserve the scene and logs, report issue on GitHub          |
| 0x80002705 | Planner invalid table type                                                                             | Planner get invalid table type                                             | Preserve the scene and logs, report issue on GitHub          |
| 0x80002706 | Planner invalid query control plan type                                                                | Planner get invalid query control plan type during making physic plan      | Preserve the scene and logs, report issue on GitHub          |
| 0x80002707 | Planner invalid window type                                                                            | Planner get invalid window type during making physic plan                  | Preserve the scene and logs, report issue on GitHub          |
| 0x80002708 | Planner primary timestamp column not found                                                             | Planner cannot find the primary timestamp column in scan columns when optimizing a window | Preserve the scene and logs, report issue on GitHub          |
| 0x80002709 | Planner dependent table scan not found                                                                 | Planner cannot find the source table scan for a referenced virtual-table column during optimization | Preserve the scene and logs, report issue on GitHub          |
| 0x8000270A | Planner invalid federated scan                                                                          | Planner finds an invalid federated-scan structure, output mapping, or remote-result schema | Preserve the scene and logs, report issue on GitHub          |

#### function

| Error Code | Error Description                            | Possible Error Scenarios or Reasons                          | Suggested User Actions                                       |
| ---------- | -------------------------------------------- | ------------------------------------------------------------ | ------------------------------------------------------------ |
| 0x80002800 | Function internal error                      | Errors caused by unreasonable function parameter inputs, with specific error descriptions returned with the error code. For example, when specifying the algorithm for the APERCENTILE function, only the string "default" can be used. Using other inputs like "t-digest" will cause this error. Or, if the second parameter of the TO_ISO8601 function specifies a timezone, and the string does not conform to timezone format standards. | Adjust the function inputs according to the specific error description. |
| 0x80002801 | Invalid function parameter number            | Incorrect number of input parameters for the function. The function requires n parameters, but the number of parameters provided by the user is not n. For example, COUNT(col1, col2). | Adjust the number of input parameters to the correct number. |
| 0x80002802 | Invalid function parameter type              | Incorrect type of input parameters for the function. The function requires numeric type parameters, but the parameters provided by the user are strings. For example, SUM("abc"). | Adjust the function parameter inputs to the correct type.    |
| 0x80002803 | Invalid function parameter value             | Incorrect value of input parameters for the function. The range of input parameters is incorrect. For example, the SAMPLE function's second parameter specifies a sampling number range of [1, 1000], and it will report an error if it is not within this range. | Adjust the function parameter inputs to the correct value.   |
| 0x80002804 | Not a built-in function                      | The function is not a built-in function. Errors will occur if the built-in function is not in the hash table. Users should rarely encounter this problem, otherwise, it indicates an error during the initialization of the internal built-in function hash or corruption. | Customers should not encounter this; if they do, it indicates a bug in the program, consult the developers. |
| 0x80002805 | Duplicate timestamps not allowed in function | Duplicate timestamps in the function's input primary key column. When querying supertables with certain time-order dependent functions, all subtable data will be sorted by timestamp and merged into one timeline for calculation, which may result in duplicate timestamps, causing errors in some calculations. Functions involved include: CSUM, DERIVATIVE, DIFF, IRATE, MAVG, STATECOUNT, STATEDURATION, TWA | Ensure there are no duplicate timestamp data in subtables when querying supertables using these time-order dependent functions. |
| 0x80002816 | Invalid timeline in function                 | The function input timeline is invalid. For functions that depend on timeline order, missing valid timeline input, NULL timestamps, out-of-order timestamps, or duplicate timestamps can make the calculation meaningless. | Check the SQL input and ensure that the function uses a valid timeline that meets the function requirements. Sort by the time column or filter invalid timestamp data when necessary. |

#### udf

| Error Code | Description                        | Possible Scenarios or Reasons                                | Recommended Actions                                          |
| ---------- | ---------------------------------- | ------------------------------------------------------------ | ------------------------------------------------------------ |
| 0x80002901 | udf is stopping                    | udf call received when dnode exits                           | Stop executing udf queries                                   |
| 0x80002902 | udf pipe read error                | Error occurred when taosd reads from taosudf pipe            | taosudf unexpectedly exits, 1) C udf crash 2) taosudf crash        |
| 0x80002903 | udf pipe connect error             | Error establishing pipe connection to taosudf in taosd       | 1) Corresponding taosudf not started in taosd. Restart taosd    |
| 0x80002904 | UDF pipe does not exist                 | Connection error occurs between two phases of udf setup, call, and teardown, causing the connection to disappear, subsequent phases continue | taosudf unexpectedly exits, 1) C udf crash 2) taosudf crash        |
| 0x80002905 | udf load failure                   | Error loading udf in taosudf                                 | 1) udf does not exist in mnode 2) Error in udf loading. Check logs |
| 0x80002906 | udf invalid function input         | udf input check                                              | udf function does not accept input, such as wrong column type |
| 0x80002907 | udf invalid bufsize                | Intermediate result in udf aggregation function exceeds specified bufsize | Increase bufsize, or reduce intermediate result size         |
| 0x80002908 | udf invalid output type            | udf output type differs from the type specified when creating udf | Modify udf, or the type when creating udf, to match the result |
| 0x80002909 | udf program language not supported | udf programming language not supported                       | Use supported languages, currently supports C, Python        |
| 0x8000290A | udf function execution failure     | udf function execution error, e.g., returning incorrect number of rows | Refer to specific error logs                                 |

#### sml

| Error Code | Description                      | Possible Scenarios or Reasons                                | Recommended Actions                                          |
| ---------- | -------------------------------- | ------------------------------------------------------------ | ------------------------------------------------------------ |
| 0x80003000 | Invalid line protocol type       | Illegal protocol passed to schemaless interface              | Check if the protocol passed is one of the three defined in taos.h TSDB_SML_PROTOCOL_TYPE |
| 0x80003001 | Invalid timestamp precision type | Illegal timestamp precision passed to schemaless interface   | Check if the protocol passed is one of the seven defined in taos.h TSDB_SML_TIMESTAMP_TYPE |
| 0x80003002 | Invalid data format              | Illegal data format passed to schemaless interface           | Refer to client-side error log hints                         |
| 0x80003004 | Not the same type as before      | Inconsistent column types within the same batch of schemaless data | Ensure the data type of the same column in each row is consistent |
| 0x80003005 | Internal error                   | General internal logic error in schemaless, typically should not occur | Refer to client-side error log hints                         |

#### sma

| Error Code | Description                   | Possible Error Scenarios or Reasons                          | Recommended Actions for Users                      |
| ---------- | ----------------------------- | ------------------------------------------------------------ | -------------------------------------------------- |
| 0x80003100 | Tsma init failed              | TSMA environment initialization failed                       | Check error logs, contact development for handling |
| 0x80003101 | Tsma already exists           | TSMA created repeatedly                                      | Avoid repeated creation                            |
| 0x80003102 | Invalid tsma env              | TSMA runtime environment is abnormal                         | Check error logs, contact development for handling |
| 0x80003103 | Invalid tsma state            | The vgroup of the stream computing result is inconsistent with the vgroup that created the TSMA index | Check error logs, contact development for handling |
| 0x80003104 | Invalid tsma pointer          | Processing the results issued by stream computing, the message body is a null pointer. | Check error logs, contact development for handling |
| 0x80003105 | Invalid tsma parameters       | Processing the results issued by stream computing, the result count is 0. | Check error logs, contact development for handling |
| 0x80003113 | Tsma optimization cannot be applied with INTERVAL AUTO offset. | Tsma optimization cannot be enabled with INTERVAL AUTO OFFSET under the current query conditions. | Use SKIP_TSMA Hint or specify a manual INTERVAL OFFSET. |
| 0x80003150 | Invalid rsma env              | Rsma execution environment is abnormal.                      | Check error logs, contact development for handling |
| 0x80003151 | Invalid rsma state            | Rsma execution state is abnormal.                            | Check error logs, contact development for handling |
| 0x80003152 | Rsma qtaskinfo creation error | Creating stream computing environment failed.                | Check error logs, contact development for handling |
| 0x80003153 | Rsma invalid schema           | Metadata information error during startup recovery           | Check error logs, contact development for handling |
| 0x80003154 | Rsma stream state open        | Failed to open stream operator state storage                 | Check error logs, contact development for handling |
| 0x80003155 | Rsma stream state commit      | Failed to commit stream operator state storage               | Check error logs, contact development for handling |
| 0x80003156 | Rsma fs ref error             | Operator file reference count error                          | Check error logs, contact development for handling |
| 0x80003157 | Rsma fs sync error            | Operator file synchronization failed                         | Check error logs, contact development for handling |
| 0x80003158 | Rsma fs update error          | Operator file update failed                                  | Check error logs, contact development for handling |

#### index

| Error Code | Description         | Possible Error Scenarios or Reasons                          | Recommended Actions for Users                      |
| ---------- | ------------------- | ------------------------------------------------------------ | -------------------------------------------------- |
| 0x80003200 | INDEX being rebuilt | 1. Writing too fast, causing the index merge thread to lag 2. Index file is damaged, being rebuilt | Check error logs, contact development for handling |
| 0x80003201 | Index file damaged  | File damaged                                                 | Check error logs, contact development for handling |

#### scalar

| Error Code | Description                                                  | Possible Error Scenarios or Reasons                          | Recommended Actions for Users                      |
| ---------- | ----------------------------------------------------------- | ------------------------------------------------------------ | -------------------------------------------------- |
| 0x80003250 | Operation not supported between data types                  | The operation or comparison is not supported between the given data types | Check and correct the SQL statement |
| 0x80003251 | Failed to convert between VARCHAR and NCHAR | When an NCHAR column/tag is compared with a string, the NCHAR value fails to be converted to/from a string, usually because the stored value does not match the configured charset or contains an invalid character encoding | Check that the server/client charset is correct and that the NCHAR value is valid |

#### tmq

| Error Code | Description           | Possible Error Scenarios or Reasons                          | Recommended Actions for Users                |
| ---------- | --------------------- | ------------------------------------------------------------ | -------------------------------------------- |
| 0x800003E6 | Consumer does not exist    | Consumer timeout offline                                     | rebuild consumer to subscribe data again     |
| 0x800003EA | Consumer not ready    | Consumer rebalancing                                         | retry after 2s     |
| 0x80004000 | Invalid message       | The subscribed data is illegal, generally does not occur     | Check the client-side error logs for details |
| 0x80004001 | Consumer mismatch     | The vnode requested for subscription and the reassigned vnode are inconsistent, usually occurs when new consumers join the same consumer group | Internal error        |
| 0x80004002 | Consumer closed       | The consumer no longer exists                                | Check if it has already been closed          |
| 0x80004017 | Invalid status, please subscribe topic first | tmq status invalidate                 | Without calling subscribe, directly poll data     |
| 0x8000401A | Fetch data timeout    | Data subscription pull timeout. Controlled by the parameter fetch.max.wait.ms          | The server may return this error due to being busy, but you can continue to poll for data       |
| 0x8000401B | Invalid TMQ commit cursor | The cursor is empty, truncated, unsupported, or malformed | Poll again and export a new cursor |
| 0x8000401C | TMQ commit cursor target mismatch | The cursor topic, group, or vgroup does not match the current consumer assignment | Poll again from the current consumer and export a new cursor |
| 0x8000401D | TMQ commit cursor belongs to an expired session | The cursor belongs to an old consumer or subscription generation | Wait for redelivery by the new consumer and submit a new cursor |
| 0x8000401E | Continuous query completed | The continuous query has reached its specified end position. | Stop fetching this topic or adjust the continuous query time range. |
| 0x8000401F | Continuous query context lost | The execution context for the current continuous query window was lost. | Follow continuous query recovery to execute the current window again. |
| 0x80004020 | Continuous query consumer group occupied | The continuous query consumer group already has an active consumer. | Use another consumer group or wait for the existing consumer to leave. |
| 0x80004021 | Continuous query consumer group does not exist | The specified continuous query consumer group does not exist. | Check the consumer group name and current subscription state. |
| 0x80004022 | Invalid continuous query time  | The continuous query timestamp, time range, interval, or delay is invalid.            | Check the time parameters and database precision.                  |
| 0x80004023 | Continuous query time overflow | A continuous query time conversion or window calculation exceeds the supported range. | Reduce the time parameters or adjust the database precision.       |
| 0x80004024 | Continuous query operation is not supported | The current environment or configuration does not support the requested continuous query operation, such as string time input or calendar intervals on some platforms. | Use integer milliseconds and fixed intervals on the platform, or use an environment that supports the operation. |
| 0x80004025 | Continuous query state is stale | The request contains a stale continuous query instance, consumer group, or initialization state. | Retrieve the current continuous query definition and consumer group state. |
| 0x80004026 | Continuous query source precision changed | The current source timestamp precision differs from the precision captured when the continuous query was created. | Check source changes and recreate the continuous query topic with the current precision. |
| 0x80004027 | Continuous query topics cannot be mixed with ordinary topics in one subscription | A subscription contains both continuous query topics and ordinary topics. | Subscribe continuous query topics and ordinary topics with separate subscriptions or consumer groups. |

#### TDgpt

| Error Code | Description                                         | Possible Error Scenarios or Reasons                           | Recommended Actions for Users                                          |
|------------|-----------------------------------------------------|---------------------------------------------------------------|------------------------------------------------------------------------|
| 0x80000440 | Analysis service response is NULL                   | The response content is empty                                 | Check the taosanode.app.log for detailed response information          |
| 0x80000441 | Analysis service is not accessible                  | Service is not work correctly, or network is broken           | Check the status of taosanode and network status                       |
| 0x80000442 | Analysis algorithm is missing                       | Algorithm used in analysis is not specified                   | Add the "algo" parameter in forecast function or anomaly_window clause |
| 0x80000443 | Analysis algorithm not loaded                       | The specified algorithm is not available                      | Check for the specified algorithm                                      |
| 0x80000444 | Analysis invalid buffer type                        | The buffered data type is invalid                             | Check the taosanode.app.log for more details                           |
| 0x80000445 | Analysis failed since anode return error            | The responses from anode with error message                   | Check the taosanode.app.log for more details                           |
| 0x80000446 | Analysis failed since too many input rows for anode | Input data is too many                                        | Reduce the rows of input data to below than the threshold              |
| 0x80000447 | white-noise data not processed                      | white noise data is not processed                             | Ignore the white noise check or use another input data                 |
| 0x80000448 | Analysis internal error, not processed              | Internal error occurs                                         | Check the taosanode.app.log for more details                           |
| 0x80000449 | Analysis failed since not enough rows               | Input data for forecasting are not enough                     | Increase the number of input rows (10 rows for forecasting at least)   |
| 0x8000044A | Co-variate/multi-variate forecast is not supported  | The algorithm not support co-variate/multi-variate forecasting | Change the specified algorithm                                         |

#### audit

| Error Code | Description                                             | Possible Error Scenarios or Reasons                                                                                                                                  | Recommended Actions for Users                                                 |
|------------|---------------------------------------------------------|----------------------------------------------------------------------------------------------------------------------------------------------------------------------|-------------------------------------------------------------------------------|
| 0x80006103 | Audit database must be encrypted                       | Invalid parameter                                                                                                 | Check and correct the SQL statement                           |
| 0x80006104 | Audit database wal_level must be 2                       | Invalid parameter                                                                                                 | Check and correct the SQL statement                           |
| 0x80006105 | Audit database keep2 must be greater than 1825d                       | Invalid parameter                                                                                                 | Check and correct the SQL statement                           |
| 0x80006106 | Audit database already exist                       | Invalid parameter                                                                                                 | Check and correct the SQL statement                           |
| 0x80006107 | Audit database is not allowed to change                       | Invalid parameter                                                                                                 | Check and correct the SQL statement                           |
| 0x80006108 | Audit database is not allowed to keep multiple vgroups        | Invalid parameter                                                                                                 | Check and correct the SQL statement                           |
| 0x80006109 | Audit database precision must be nanosecond                   | Audit database was created with non-nanosecond precision                                                          | Set precision to nanosecond (ns) when creating audit database |

#### virtual table

| Error Code | Description                                             | Possible Error Scenarios or Reasons                                                                                                                                  | Recommended Actions for Users                                                 |
|------------|---------------------------------------------------------|----------------------------------------------------------------------------------------------------------------------------------------------------------------------|-------------------------------------------------------------------------------|
| 0x80006200 | Virtual table scan internal error                       | virtual table scan operator internal error, generally does not occur                                                                                                 | Check error logs, contact development for handling                            |
| 0x80006201 | Virtual table scan invalid downstream operator type     | The incorrect execution plan generated causes the downstream operator type of the virtual table scan operator to be incorrect.                                       | Check error logs, contact development for handling                            |
| 0x80006202 | Virtual table primary timestamp column should not have a ref  | The timestamp primary key column of a virtual table should not have a data source. If it does, this error will occur during subsequent queries on the virtual table. | Check error logs, contact development for handling                            |
| 0x80006203 | Create virtual child table must use virtual super table | Create virtual child table using non-virtual super table                                                                                                             | create virtual child table using virtual super table                          |
| 0x80006204 | Virtual table not support decimal type                  | Create virtual table using decimal type                                                                                                                              | create virtual table without using decimal type                               |
| 0x80006205 | Virtual table is not supported in STMT query and STMT insert | Use virtual table in stmt query and stmt insert                                                                                                                      | do not use virtual table in stmt query and insert                             |
| 0x80006206 | Virtual table is not supported in topic                 | Use virtual table in topic                                                                                                                                           | do not use virtual table in topic                                             |
| 0x80006207 | Querying a virtual super table with origin tables from different databases is not supported | Virtual super table's child table's origin table from different databases                                                                        | make sure virtual super table's child table's origin table from same database |
| 0x80006208 | Virtual super table query find column type mismatch                         | Virtual super table's child table's column type and origin table's column type mismatch  | make sure virtual child table's column type same with origin table's column type                                                      |
| 0x80006209 | Virtual table has too many reference tables                                 | Virtual table's origin table num is too many.                                                                                                    | make sure virtual table's origin table num do not exceed 1000.                |
| 0x8000620A | Virtual table query find invalid origin scan                               | The optimizer generated an invalid origin scan node for a virtual table query during primary-key condition pushdown.                             | Keep the SQL and explain plan, then contact development for handling.         |
| 0x8000620B | Virtual table query cannot find origin timestamp column                    | The origin scan schema of a virtual table query cannot provide the timestamp primary key column needed for ts-condition pushdown.                | Keep the SQL and explain plan, then contact development for handling.         |
| 0x8000620C | Virtual table reference depth exceeds limit                                | The recursive reference chain of a virtual table query exceeds the maximum depth supported by the executor.                                      | Check the virtual-table reference chain, shorten it, or contact development. |
| 0x8000620D | Virtual table query cannot resolve ref column                              | The virtual-table query cannot resolve a valid next reference or final referenced column while recursively expanding the reference chain.         | Check the virtual-table reference chain and metadata definition, or contact development. |
| 0x8000620E | Virtual table circular reference detected                                  | A circular reference (A→B→...→A) was detected while recursively resolving the virtual-table reference chain.                                     | Check the virtual-table reference chain and eliminate the circular dependency. |
| 0x8000620F | No valid epSet for virtual super table data source node                    | The virtual super table query used stale source vgroup metadata, so no endpoint was available for the source node.                               | The client refreshes related database metadata and retries automatically. If the error persists, check cluster status and client logs. |
| 0x80006210 | Virtual table source table does not exist                                  | The source table referenced by a virtual table does not exist (dropped or renamed).                                                              | Check whether the source table exists; recreate it or fix the reference. |
| 0x80006211 | Virtual table source column not found                                      | The referenced column does not exist on the source table.                                                                                        | Check the source table schema; fix the referenced column or recreate the source. |
| 0x80006212 | Virtual table ref column unresolved                                        | A virtual-table reference column cannot be resolved (chain too deep, circular, or terminal missing).                                             | Run SHOW VTABLE VALIDATE to locate the failing hop; fix the reference chain. |
| 0x80006213 | External column filters require a direct MySQL, PostgreSQL, or SQL Server column reference | A new column filter was specified for a source other than MySQL, PostgreSQL, or SQL Server, or on an indirect virtual-table reference. | Specify filters only on direct MySQL, PostgreSQL, or SQL Server external column references. Virtual-table chains use the filter saved on the leaf column. |
| 0x80006214 | Cannot generate or execute remote SQL with the stored external column filter | SQL containing the saved column filter could not be generated, or the external database rejected it. | Check the error details, saved column filter, and remote SQL support. The saved filter must execute remotely and cannot fall back to local filtering. |
| 0x80006215 | Invalid external column filter expression | The external column filter has an invalid structure, or its saved expression cannot be decoded. | Compare unqualified column names with literals and combine comparisons with `AND`. Use string literals for dates and times. |
| 0x80006216 | Duplicate column in external column filter | A column occurs more than once in the external column filter. Column names are compared case-insensitively. | Use each filter column only once. |
| 0x80006217 | External column filter must constrain every business primary key column with an equality literal | The saved external column filter does not constrain every business primary key column with an equality literal. | Specify one `=` literal condition for each non-timestamp primary key column in the column reference filter. A query's `WHERE` clause cannot replace these conditions. |
| 0x80006218 | Ambiguous virtual table reference name | The virtual table reference matches different declaration candidates. | Use an unambiguous reference alias or a fully qualified path. |
| 0x80006219 | Virtual table reference contains a null timestamp | The consumed reference sequence contains a null timestamp. | Check the selected time column and saved column filter. |
| 0x8000621A | Virtual table reference contains duplicate timestamps | The consumed reference sequence contains equal timestamps after conversion. | Check converted values of the selected time column and the saved column filter. |
| 0x8000621B | Virtual table reference timestamps are out of order | Converted timestamps in the consumed reference sequence are out of order. | Check time-column conversion and remote read ordering. |
| 0x8000621C | Virtual table reference version conflict | The virtual table binding definition changed concurrently. | Refetch and validate the table definition before retrying. |

#### federated query

| Error Code | Description                                      | Possible Error Scenarios or Reasons                                      | Recommended Actions for Users                                      |
| ---------- | ------------------------------------------------ | ------------------------------------------------------------------------ | ------------------------------------------------------------------ |
| 0x80006400 | External source connection failed                | The external source connection failed because the address, port, or network may be unreachable | Check the external source address, port, firewall, and network connectivity |
| 0x80006401 | External source authentication failed            | The external source username or password authentication failed           | Check the external source username, password, and authentication configuration |
| 0x80006402 | External source access denied                    | The external source user has insufficient privileges                     | Check the external source privileges for the database, table, and columns |
| 0x80006403 | External query timeout                           | The external query timed out while executing or returning data           | Check the external source load, network latency, and query complexity |
| 0x80006404 | External source internal error                   | The external source returned an unrecognized internal error              | Check the external source logs and handle the original error        |
| 0x80006405 | External column type not mappable                | The external column type cannot be mapped to a supported TDengine type   | Adjust the external table column type or query fields to avoid unsupported types |
| 0x80006406 | External table has no timestamp primary key      | The external table has no column that can be converted to a TDengine timestamp primary key | Ensure the external table has a column that can be mapped to the timestamp primary key |
| 0x80006407 | External source not found                        | The referenced external source does not exist                           | Check the external source name, or create the external source first |
| 0x80006409 | SQL syntax unsupported for external source       | The SQL pushed down to the external source contains unsupported syntax   | Simplify or rewrite the SQL to avoid syntax unsupported by the external source |
| 0x8000640A | External source resource exhausted               | The external source connection pool, memory, or other resources are exhausted | Reduce concurrency, release resources, or adjust external source and TDengine configuration |
| 0x8000640B | External source already exists                   | An external source with the same name already exists during creation     | Use IF NOT EXISTS, or choose another external source name           |
| 0x8000640C | External source default namespace not configured | Path resolution requires a default database or schema, but none is configured | Configure the default database or schema, or use a fully qualified path in SQL |
| 0x8000640D | External data type conversion failed             | A row from the external source failed to convert to TDengine types       | Check the external data values and column types, and fix data that cannot be converted |
| 0x8000640E | Federated query is disabled                      | federatedQueryEnable is disabled                                        | Enable federatedQueryEnable and retry                              |
| 0x8000640F | External pushdown SQL failed, need replanning    | Pushdown SQL generation or execution failed and the query must be replanned | Check the query and external source capabilities, or contact support |
| 0x80006410 | External table not found on remote source        | The referenced table does not exist in the external source              | Check the external table name, schema, and database                 |
| 0x80006411 | External data fetch failed                       | The connection was lost or a protocol error occurred while fetching external data | Check the network and external source status, then retry            |
| 0x80006412 | External source configuration changed            | The external source configuration changed and the cached version is inconsistent | Refresh the metadata cache or retry the query                       |
| 0x80006413 | External table schema changed                    | The external table schema changed and column definitions are inconsistent | Refresh the metadata cache and confirm the external table structure matches the query |
| 0x80006414 | External source capability changed, need retry   | Runtime capability probing detected a changed external source capability | Refresh the capability cache and retry the query                    |
| 0x80006415 | External source type not supported or provider not initialized | The external source type is unsupported or its provider is not initialized | Check the external source type and server provider configuration |
| 0x80006416 | External source TLS options are incomplete       | TLS client certificate and client key are not configured together       | Configure both tls_client_cert and tls_client_key, or configure neither |
| 0x80006417 | External source database or schema not found     | The external source database or schema does not exist                   | Check the external database or schema name                          |
| 0x80006418 | Connector internal logic error                   | The external connector encountered an internal logic error              | Preserve the scene and logs, and contact support                    |
| 0x80006419 | Write operation not supported on external source table | A write, delete, drop, or alter operation was issued against an external source table | Only run supported read-only queries against external source tables |
| 0x8000641A | Database name conflicts with an existing external source | The database name conflicts with an existing external source name | Choose another database name or external source name                |
| 0x8000641B | External column not found                        | The referenced column does not exist in the external table              | Check the external column name and case, and confirm the remote table structure |
| 0x8000641C | InfluxDB tag columns cannot be used as virtual table column source | An InfluxDB tag column is referenced as a regular virtual table column source | Reference the InfluxDB tag column as a tag, or adjust the virtual table definition |
| 0x8000641D | External object identifier is too long | An external source, database, schema, table, or column identifier exceeds its TDengine limit | Use an identifier within the limit; the system never truncates or prefix-matches it |
| 0x8000641E | Too many external columns required by query | The current SQL statement references more external columns than TDengine permits | Reduce the columns referenced by this query; an oversized external table alone does not cause this error |
| 0x8000641F | Too many external tags required by query | The current SQL statement references more external tags than TDengine permits | Reduce the tags referenced by this query; an oversized external measurement alone does not cause this error |
| 0x80006420 | Oracle client and server versions are not compatible | The Oracle client and server version combination is not supported | Use an Oracle Instant Client that matches the server version |
| 0x8000642D | External column type or Field/Tag role conflict | InfluxDB metadata contains conflicting types for the same field across shards or RPs, a field/tag name collision, or column names that differ only by case | Unify field types or split the measurement, resolve name or field/tag conflicts, then refresh the external source |
| 0x8000642E | External source client authentication plugin is missing | A client authentication plugin (for example MySQL 8 caching_sha2_password) is missing or cannot be loaded, so the connection fails before the password is verified | Make sure the plugin file (for example caching_sha2_password.so) ships next to the client library, or use a mysql_native_password account |

#### stream

| Error Code | Description                           | Possible Error Scenarios or Reasons   | Recommended Actions for Users                                                                                   |
|------------|---------------------------------------|----------------------------------------------------------------------------------------------------------------|-----------------------------------------------------------------------------------------------------------------|
| 0x80007007 | Snode still in use with streams       | SNode is in use and cannot be deleted       | Check the stream usage of SNode and confirm whether to proceed with deletion                                    |
| 0x8000700E | Db used by stream                     | SNode is in use and cannot be deleted       | Check the stream's usage of the database                                                                        |
| 0x80007014 | Stream output table name too long     | Output table name exceeds length limit       | Check if the output table name rules in the stream creation statement are correct and if the result is too long |
| 0x80007016 | Stream output table name calc failed  | Output table name calculation failed      | Check if the output table name rules in the stream creation statement are correct and if NULL values exist      |
| 0x80007017 | Stream vtable calculate need redeploy | Stream vtable calculate need redeploy      | Stream will handle this error automatically                                                                      |
| 0x80007018 | Stream info contains invalid JSON format messages | Internal encoding compatibility issues in stream computing | Report the issue to developers on GitHub. |
| 0x8000701E | Invalid stream time configuration | The stream timezone or first day of week is missing or invalid | Correct the `STREAM_OPTIONS(CONFIG(...))` values and create the stream again |
| 0x8000701F | Failed to load stream timezone | The configured timezone is unavailable on the executing node | Install the required timezone data or use an available IANA timezone |
| 0x80007020 | Stream vtable redeploy timeout | A vtable runtime rebind triggered a stream redeploy that did not finish in time | Check the mnode deploy logs, then drop and recreate the stream |
| 0x80007021 | Stream task is not ready | The stream task has not finished binding its virtual tables and cannot serve data yet | It usually recovers after the binding is republished; if it persists, check the binding republish and backoff records in the trigger logs on the snode that runs the stream, and the SET_TABLE receive and install results in the vnode logs |
| 0x80007022 | Stream source precision exceeds virtual table precision | A virtual table in the stream references a source with finer timestamp precision | Run `STOP STREAM` and check each link in the reference chain. Use a source with equal or coarser precision or rebuild the virtual table in a database with sufficient precision. Then run `START STREAM` |
| 0x80004100 | Stream task does not exist | The stream computing task does not exist                     | Check the server-side error logs |
| 0x80004118 | Stream rollup tag path is illegal | The ROLLUP BY tag path is invalid | Check and correct the rollup tag path |
| 0x80004119 | Invalid ROLLUP BY clause | The stream ROLLUP BY clause is invalid | Check and correct the stream creation statement |
| 0x8000411A | Federated query is disabled for stream (federatedQueryEnable=false) | The stream references an EXTERNAL SOURCE table but federated query is disabled | Enable federatedQueryEnable, or remove the external source reference from the stream |
| 0x8000411B | External source table has no timestamp primary key column | The referenced external source table has no resolvable timestamp column | Specify a valid timestamp column for the external source table |
| 0x8000411C | PARTITION BY is not supported for the given external source type | The external source type does not support PARTITION BY | Remove PARTITION BY, or use an external source type that supports it |
| 0x8000411D | External reader has no local SStreamTriggerReaderInfo; trigger must resend uid maxTs hash | Internal stream state for the external reader is missing | Report the issue to developers on GitHub |
| 0x8000411F | Influxdb tag key is too long or convert error | the length of key or value in influxdb's tags is invalidate | If the tag name exceeds 64 characters or the tag value exceeds 256 characters, an error will be reported.After modifying the data, re-establish the stream |
| 0x80004120 | External timestamp primary key is finer than the microsecond stream cursor | The external timestamp primary key is finer than the microsecond cursor the stream reader uses (for example SQL Server `datetime2(7)` / `datetimeoffset(7)`) | Reduce the fractional precision of the external timestamp column to 6 digits or less, then recreate the stream |
| 0x80004121 | Stream has no notification URL for historical recalculation | The stream has no WebSocket notification address | Recalculate a stream with a configured notification address |
| 0x80004122 | Invalid notification persist database in create stream clause | `NOTIFY_PERSIST` is missing a valid database name, or the target database was dropped or recreated while the stream was running | If stream creation fails, specify a valid existing database in `NOTIFY_PERSIST` and retry. If the target becomes invalid while the stream is running, identify the notification data to retain and save the stream definition. Then drop the affected stream and recreate it with a valid target database |
| 0x80004123 | Notification persist super table schema is incompatible with the running stream | The target database contains a `stream_notifications` virtual super table, a super table with `KEEP` set, or a super table whose columns or tags differ from the required notification schema | Check the existing super table, or create the stream using an eligible target database without a conflicting table |
| 0x80004124 | Stream trigger table was dropped | The original trigger table was dropped. A replacement with the same name has a different UID | Verify that the trigger table is available, save the definition with `SHOW CREATE STREAM`, then drop and recreate the stream |

#### xnode

| Error Code | Description                                           | Possible Error Scenarios or Reasons                         | Recommended Actions for Users                |
|------------|-------------------------------------------------------|-------------------------------------------------------------|----------------------------------------------|
| 0x80008000 | Xnode already exists                                  | Xnode is already created                                    | Check the taosx node address                 |
| 0x80008001 | Xnode already deployed                                | Xnode is already deployed                                   | -                                            |
| 0x80008002 | Xnode not there                                       | No xnode has been created                                   | Create xnode with taosx address              |
| 0x80008003 | Xnode tool long url                                   | Xnode url is too long                                       | Make the url shorter                         |
| 0x80008004 | Xnode invalid protocol                                | Xnode invalid protocol                                      | Check and correct the taosx port             |
| 0x80008006 | Xnode invalid message content                         | Xnode invalid message content                               | Check and correct the Xnode request          |
| 0x80008007 | Xnode not found                                       | Xnode id or url not found                                   | Check the xnode id or url                    |
| 0x80008008 | Xnode xnoded exec failure                             | xnode process exited                                        | Check the xnoded process and restart taosd   |
| 0x80008009 | Xnode xnoded URL is not accessible                    | xnoded process does not running                             | restart taosd                                |
| 0x8000800A | Xnode xnoded response is null                         | xnoded response error                                       | Retry                                        |
| 0x8000800C | Xnode request action response not success code | xnoded returned an unclassified error or an unexpected response format | Check the taosd and xnoded logs to determine the cause before retrying |
| 0x8000800D | Xnode first-time setup requires username and password | Error when first create XNODE without username and password | Correct the SQL                              |
| 0x8000800E | Xnode username or password error when setup           | Username and password error when creating XNODE             | Check the username and password              |
| 0x8000800F | Xnode task already exist                              | Xnode task is already exist                                 | Check the task configuration and correct it  |
| 0x80008010 | Xnode task does not exist                              | Xnode task does not exist                                   | Use an existing task to operate               |
| 0x80008011 | Xnode task name too long                              | Xnode task name is too long                                 | Correct the configuration and retry          |
| 0x80008012 | Xnode task job syntax error                           | Xnode task job syntax error                                 | Correct the task job configuration and retry |
| 0x80008013 | Xnode task job config too long                        | Xnode task job config too long                              | Correct the task job configuration and retry |
| 0x80008014 | Xnode job does not exist                                   | Xnode job does not exist                                    | Check task job id                            |
| 0x80008015 | Xnode task/job reason too long                        | Xnode task/job reason too long                              | Report the issue to developers on GitHub    |
| 0x80008016 | Xnode xnoded response timeout                         | xnoded response timeout                                     | Retry                                        |
| 0x80008017 | Xnode where clause column does not exist               | Xnode where clause column does not exist                     | Check the where condition                    |
| 0x80008018 | Xnode where clause column type diff                   | Xnode where clause column type is not expected              | Check the where condition                    |
| 0x80008019 | Xnode where clause operator is not supported          | Xnode where clause does not support NOT                     | Check the where condition                    |
| 0x80008020 | Xnode agent does not exist                                 | The queried Xnode agent does not exist                      | Check queried agent ID or name               |
| 0x80008021 | Xnode agent already exist                             | The queried Xnode agent already exist                       | Check queried agent ID or name               |
| 0x80008022 | Xnode name duplicate                                  | The updated name is duplicate                               | Check whether the name to be updated is a duplicate of the existing data |
| 0x80008023 | Xnode task parser too long                            | The task parser column is too long                          | Check whether the parser column is too long  |
| 0x80008024 | No privilege to access xnode                          | No privilege to create/alter/drop/show xnode                | Check whether the current user has permission to operate xnode |
| 0x80008025 | No privilege to access xnode task                     | No privilege to create/alter/drop/show xnode task           | Check whether the current user has permission to operate xnode tasks |
| 0x80008026 | Xnode DSN protection failed                           | Xnode DSN protection check failed                           | Check the DSN configuration and data source protection policy, then retry |
| 0x80008027 | Connection info changed, please re-enter the password and other sensitive values | Connection info changed, please re-enter the password and other sensitive values | Re-enter the password and other sensitive values after changing connection fields such as the address, then save again |
| 0x80008028 | Xnode is already owned by another cluster | Another TDengine cluster already manages the taosX instance specified in `CREATE XNODE` | To transfer ownership, run `DROP XNODE` in the original cluster before registering the instance in the new cluster |
| 0x80008029 | Invalid xnode task type                               | `TYPE` is not `replica` (case-insensitive) when creating a task | Use `WITH TYPE 'replica'` for an active-active task, or omit `TYPE` for a normal task |
| 0x8000802A | Option not supported by replica xnode task            | When creating or modifying an active-active task, `FROM DATABASE`, `FROM TOPIC`, `TO DATABASE`, `PARSER`, or `VIA` is used | Specify source and target DSNs through `FROM` and `TO`, and remove unsupported options |
| 0x8000802B | DSN parameter %s is reserved for replica xnode task   | When creating or modifying a normal task, the source DSN contains the reserved parameter `replica` or `msg.consume.excluded` | Remove reserved parameters from the normal task's source DSN; use `WITH TYPE 'replica'` when creating an active-active task |
| 0x8000802C | Xnode credential does not match the existing credential; use ALTER XNODE SET USER ... PASS ... or ALTER XNODE SET TOKEN ... to update it | `CREATE XNODE` supplies a username/password or token that differs from the existing XNode credential | Update the credential with `ALTER XNODE SET USER ... PASS ...` or `ALTER XNODE SET TOKEN ...`; see [Password Change Impact and Remediation](../05-tdengine-sql/07-user-and-privilege/03-password-change-impact.md) |
| 0x8000802D | A relational target table can be written by one task only. | Another task already uses the same relational target table | Choose a different target table or drop the task that uses it |
| 0x8000802E | Xnode is busy, please retry later | `DRAIN XNODE` or `UNDRAIN XNODE` encountered another operation in progress on the same node | Wait for the current operation to finish and retry. Use `SHOW XNODE JOBS` to track reassignment |
| 0x8000802F | No xnode job matches the condition | The `REBALANCE XNODE JOBS` filter matched no job, or no job exists yet | Check the filter; create the task or job first when none exists |
| 0x80008030 | Xnode still has jobs | Jobs remain on the node when `UNDRAIN XNODE` runs, so the node stays in the `drain` state | Check the reported node ID and job count against `SHOW XNODE JOBS`. Move or drop the remaining jobs before retrying |

#### backup/restore

| Error Code | Error Description | Possible Error Scenarios or Reasons | Recommended Actions for Users |
| ---------- | ----------------- | ----------------------------------- | ----------------------------- |
| 0x80001100 | Backup already exists | A backup chain or backup directory already exists at the requested location | Choose a different backup location or remove the existing backup |
| 0x80001101 | Backup in progress | A backup is already running | Wait for the active backup to finish or cancel it before starting another |
| 0x80001102 | Backup cancelled | The backup was cancelled | Run the backup again when ready |
| 0x80001103 | Restore cancelled | The user declined a restore confirmation prompt | Run the restore again and confirm when prompted |
| 0x80001104 | Backup topology changed | The cluster topology differs from the previous backup, so an incremental backup cannot continue | Create a new full cluster backup |
| 0x80001105 | Backup cluster mismatch | The current cluster ID differs from the previous backup, so an incremental backup cannot continue | Create a new full backup on the current cluster |

## Connectors

Below are the error codes specific to connectors for various programming languages. In addition to returning their own error codes, connectors also return the TSDB error codes mentioned above.

### C

In the design of the C interface, error codes are represented as integers, and each error code corresponds to a specific error state. Unless otherwise specified:

- When an API returns an integer, **0** indicates success, and other values are error codes representing the cause of failure.
- When an API returns a pointer, **NULL** indicates failure.

The C connector has two types of error codes:

- General Error Codes  
  All error codes and their corresponding descriptions are in the `taoserror.h` file.  
  For detailed error code explanations, refer to: [TSDB Error Codes](#tsdb)
- WebSocket Connection Error Codes  
  In addition to general error codes, WebSocket connections use the following error codes:

| Error Code | Error Description       | Possible Error Scenarios or Reasons       | Recommended User Actions                          |
| ---------- | ----------------------- | ----------------------------------------- | ------------------------------------------------- |
| 0xE000     | DSN Error               | DSN does not meet specifications          | Check if the DSN string complies with specifications. |
| 0xE001     | Internal Error          | Uncertain                                 | Preserve the scene and logs, then report an issue on GitHub. |
| 0xE002     | Connection Closed       | Network disconnection                     | Check network status and review `taosadapter` logs. |
| 0xE003     | Send Timeout            | Network disconnection                     | Check network status.                             |
| 0xE004     | Receive Timeout         | Slow query or network disconnection       | Investigate `taosadapter` logs.                   |
| 0xE005     | I/O Error               | Network I/O exception or disk error       | Check network connection and disk status.         |
| 0xE006     | Authentication Failed   | Incorrect username/password or insufficient permissions | Verify username and password, and confirm user permissions. |
| 0xE007     | Encoding/Decoding Error | Data encoding/decoding exception          | Check data format and investigate `taosadapter` logs. |
| 0xE008     | Connection Disconnected | WebSocket connection disconnected         | Check network status and reestablish the connection. |

### Java

The Java connector may report four types of error codes:

- Errors from the JDBC driver itself (error codes ranging from 0x2301 to 0x2350)
- Errors from native connection methods (error codes ranging from 0x2351 to 0x2360)
- Errors from data subscription (error codes ranging from 0x2371 to 0x2380)
- Errors from other TDengine TSDB functional modules; refer to the TSDB Error Codes section on this page.

For specific error codes, refer to the table below:

| Error Code | Error Description                                                        | Possible Error Scenarios or Reasons                   | Recommended User Actions                                                                       |
| ---------- | ------------------------------------------------------------------------- | ----------------------------------------------------- | ---------------------------------------------------------------------------------------------- |
| 0x2301     | Connection already closed                                                 | The connection has been closed                        | Check connection status or recreate the connection to execute related commands.                |
| 0x2302     | This operation is NOT supported currently!                                | Called an unsupported interface                       | The currently used interface is not supported; switch to another connection method.            |
| 0x2303     | Invalid variables                                                         | Illegal parameters                                    | Check the corresponding interface specifications and adjust parameter types and sizes.          |
| 0x2304     | Statement is closed                                                       | The statement has been closed                        | Check if the statement is used after being closed, or verify connection status.                |
| 0x2305     | ResultSet is closed                                                       | The ResultSet has been released                      | Check if the ResultSet is used after being released.                                          |
| 0x2306     | Batch is empty!                                                           | No parameters bound to prepareStatement              | Add parameters to prepareStatement before executing `executeBatch`.                            |
| 0x2307     | Can not issue data manipulation statements with executeQuery()            | Incorrect API call                                   | Use `executeUpdate()` (not `executeQuery()`) for update operations.                            |
| 0x2308     | Can not issue SELECT via executeUpdate()                                  | Incorrect API call                                   | Use `executeQuery()` (not `executeUpdate()`) for query operations.                             |
| 0x2309     | invalid sql for executeQuery: (?)                                         | executeQuery() was used for a non-query SQL           | Use executeUpdate() or execute() instead (historical code, no longer raised by the current driver). |
| 0x230A     | Database not specified or available                                       | No database is specified, or the database is unavailable | Specify the database in the URL, or run USE to switch to an available database (historical code, no longer raised by the current driver). |
| 0x230B     | invalid sql for executeUpdate: (?)                                        | executeUpdate() was used for a query SQL              | Use executeQuery() or execute() instead (historical code, no longer raised by the current driver). |
| 0x230C     | invalid sql for execute: (?)                                              | The SQL passed to execute() is invalid                | Check the SQL syntax and the current connection context (historical code, no longer raised by the current driver). |
| 0x230D     | Parameter index out of range                                              | Parameter out of bounds                              | Check the valid range of parameters.                                                           |
| 0x230E     | Connection already closed                                                 | The connection has been closed                        | Check if the Connection is used after being closed, or verify connection status.               |
| 0x230F     | Unknown SQL type in TDengine                                              | Unsupported data type                                | Check the data types supported by TDengine TSDB.                                               |
| 0x2310     | Can't register JDBC-JNI driver                                            | Failed to register the JNI driver                    | Check if the URL is filled in correctly.                                                       |
| 0x2311     | can't register JDBC-RESTful driver                                        | Failed to register the RESTful JDBC driver            | Check that the driver jar is intact and not shadowed by another driver; the RESTful connection is deprecated, migrate to WebSocket (historical code, no longer raised by the current driver). |
| 0x2312     | url is not set                                                            | The JDBC URL is empty or has an unsupported prefix    | Check that the URL starts with jdbc:TAOS://, jdbc:TAOS-WS:// or jdbc:TAOS-RS://.               |
| 0x2313     | invalid sql                                                               | The SQL is empty or invalid                           | Check whether the SQL is an empty string (historical code, no longer raised by the current driver). |
| 0x2314     | Numeric value out of range                                                | Numeric type exceeds the allowable range             | Check if the correct interface is used for numeric types in the ResultSet.                     |
| 0x2315     | Unknown Taos type in TDengine                                             | Incorrect parameter passing                          | Verify that the correct TDengine TSDB data type is specified when converting between TDengine TSDB and JDBC data types. |
| 0x2316     | unknown timestamp precision                                               | An invalid timestamp precision was requested          | Check the database precision and the connection precision parameter; it must be ms, us or ns (historical code, no longer raised by the current driver). |
| 0x2317     | restful client protocol exception                                         | HTTP protocol error while sending a REST request      | Check the taosAdapter address and port, and whether an intermediate proxy rewrites the HTTP protocol. |
| 0x2318     | client I/O error                                                          | An I/O error occurred while the JDBC client was sending a WebSocket request or processing a REST request. | Check the network connection between the JDBC client and taosAdapter, verify that taosAdapter is running, and inspect the exception cause chain and taosAdapter logs. If an older driver only reports `ERROR (0x2318): null`, it did not provide exception details; check the client and taosAdapter logs around the time of the failure. |
| 0x2319     | User is required                                                          | Missing username parameter                           | Add username information when creating the connection.                                        |
| 0x231A     | Password is required                                                      | Missing password parameter                           | Add password information when creating the connection.                                        |
| 0x231B     | invalid json format                                                       | The JSON payload is invalid                           | Check the structure of the schemaless/JSON data being written (historical code, no longer raised by the current driver). |
| 0x231C     | http entity is null                                                       | The HTTP response body is empty                       | Check the taosAdapter logs and health; make sure the request is not dropped by a proxy.        |
| 0x231D     | Can't create connection with server within                                | Connection failure                                   | Check the connection to taosAdapter.                                                           |
| 0x231E     | Failed to complete the task within the specified time                     | Request processing timeout                           | Extend execution time by increasing the `messageWaitTimeout` parameter, or check the connection to taosAdapter. |
| 0x231F     | restful client query exception                                            | The REST query failed                                 | Use the error description in the message together with the taosAdapter logs to locate the cause. |
| 0x2320     | Type convert exception                                                    | Type conversion error                                | Verify that the correct data type is used.                                                    |
| 0x2321     | TDengine TSDB version incompatible                                        | Native connection used, and client driver version does not match the server | TDengine TSDB versions are incompatible; upgrade to the corresponding version or use a WebSocket connection. |
| 0x2322     | Resource has been freed                                                   | Resource has been released                           | Confirm the operation is correct.                                                              |
| 0x2323     | BLOB is unsupported on the server                                           | Outdated server version                              | The server does not support BLOB type; an upgrade is required.                                |
| 0x2350     | Unknown error                                                             | Unknown exception                                    | Report the issue to developers on GitHub.                                                      |
| 0x2351     | failed to create subscription                                             | Failed to create a subscription                       | Check that the topic exists, and verify the consumer parameters and privileges (historical code, no longer raised by the current driver). |
| 0x2352     | Unsupported encoding                                                      | Unsupported character set                             | An unsupported character encoding set was specified for the local connection.                  |
| 0x2353     | Internal error of database, please see taoslog for more details            | Error occurred while executing prepareStatement in local connection | Check taos logs for troubleshooting.                                                           |
| 0x2354     | JNI connection is NULL                                                    | The connection has been closed                        | When executing commands via local connection, the Connection is already closed; check the connection to TDengine TSDB. |
| 0x2355     | JNI result set is NULL                                                    | The ResultSet has been closed                        | When retrieving ResultSet via local connection, the ResultSet is abnormal; check connection status and retry. |
| 0x2356     | Invalid num of fields                                                     | Mismatched ResultSet columns                         | Mismatched meta information for the ResultSet retrieved via local connection.                  |
| 0x2357     | Empty SQL string                                                          | Empty SQL statement                                  | Fill in a valid SQL statement for execution.                                                  |
| 0x2358     | fetch to the end of resultSet                                             | The result set has already been read to the end       | Follow the JDBC semantics of isAfterLast()/next() and avoid reading past the end (historical code, no longer raised by the current driver). |
| 0x2359     | JNI alloc memory failed, please see taoslog for more details              | Insufficient memory                                  | Memory allocation error in local connection; check taos logs for troubleshooting.              |
| 0x2371     | Consumer properties must not be null!                                     | Empty subscription parameters                        | Parameters are empty when creating a subscription; fill in valid parameters.                  |
| 0x2372     | Configs contain empty key, failed to set consumer property                | Empty value in parameter key                         | The parameter key contains empty values; fill in valid parameters.                             |
| 0x2373     | Failed to set consumer property,                                          | Empty value in parameter value                       | The parameter value contains empty values; fill in valid parameters.                           |
| 0x2374     | consumer config error                                                     | The consumer configuration is invalid                 | Fix the configuration according to the message, e.g. slaveClusterHost is not supported in consumer properties. |
| 0x2375     | Topic reference has been destroyed                                        | Invalid topic reference                              | During data subscription creation, the topic reference was released; check the connection to TDengine TSDB. |
| 0x2376     | Failed to set consumer topic, topic name is empty                         | Empty topic name                                     | During data subscription creation, the subscribed topic name is empty; verify the specified topic name is correct. |
| 0x2377     | Consumer reference has been destroyed                                     | Invalid consumer reference                           | The data transmission channel for the subscription is closed; check the connection to TDengine TSDB. |
| 0x2378     | Consumer create error                                                     | Failed to create data subscription                   | Troubleshoot using error information and taos logs.                                           |
| 0x2379     | Seek offset must not be a negative number                                 | Incorrect parameter                                  | The parameter for the seek interface cannot be negative; use valid parameters.                 |
| 0x237A     | VGroup not found in result set                                            | VGroup not assigned to the current consumer          | The Rebalance mechanism causes the consumer and VGroup to be unbound.                          |
| 0x2390     | Fast writer write error                                                   | Write error in efficient write background thread      | Stop writing and rebuild the connection.                                                       |
| 0x2391     | the msg need resend after reconnect                                       | The request must be resent after a reconnect (handled inside the driver) | No action is usually required; if it keeps happening, check network stability and the taosAdapter status. |

- [TDengine TSDB Java Connector Error Code](https://github.com/taosdata/taos-connector-jdbc/blob/main/src/main/java/com/taosdata/jdbc/TSDBErrorNumbers.java)

### Rust

| Error Code | Error Description       | Possible Error Scenarios or Reasons       | Recommended User Actions                          |
| ---------- | ----------------------- | ----------------------------------------- | ------------------------------------------------- |
| 0xE000     | DSN Error               | DSN does not meet specifications          | Check if the DSN string complies with specifications. |
| 0xE001     | Internal Error          | Uncertain                                 | Preserve the scene and logs, then report an issue on GitHub. |
| 0xE002     | Connection Closed       | Network disconnection                     | Check network status and review `taosadapter` logs. |
| 0xE003     | Send Timeout            | Network disconnection                     | Check network status.                             |
| 0xE004     | Receive Timeout         | Slow query or network disconnection       | Investigate `taosadapter` logs.                   |
| 0xE005     | I/O Error               | Network I/O exception or disk error       | Check network connection and disk status.         |
| 0xE006     | Authentication Failed   | Incorrect username/password or insufficient permissions | Verify username and password, and confirm user permissions. |
| 0xE007     | Encoding/Decoding Error | Data encoding/decoding exception          | Check data format and investigate `taosadapter` logs. |
| 0xE008     | Connection Disconnected | WebSocket connection disconnected         | Check network status and reestablish the connection. |

### Node.js

When an error occurs while calling the connector API, error information and error codes can be obtained using try-catch.

Error Note: Node.js connector error codes range from 100 to 120. Errors outside this range are from other functional modules of TDengine TSDB.

For specific connector error codes, refer to the table below:

| Error Code | Error Description                                                                | Possible Error Scenarios or Reasons                   | Recommended User Actions                                                               |
| ---------- | ------------------------------------------------------------------------------- | ----------------------------------------------------- | -------------------------------------------------------------------------------------- |
| 100        | Invalid variables                                                               | Illegal parameters                                    | Check the corresponding interface specifications and adjust parameter types and sizes.  |
| 101        | Invalid URL                                                                     | Incorrect URL                                         | Verify the URL is filled in correctly.                                                  |
| 102        | Received server data but did not find a callback for processing                 | Server data received but no upper-layer callback found | Check the network environment.                                                          |
| 103        | Invalid message type                                                            | Unrecognizable received message type                  | Verify the server is functioning properly.                                              |
| 104        | Connection creation failed                                                      | Failed to create connection                           | Check network status.                                                                  |
| 105        | WebSocket request timeout                                                       | Request timeout                                       | Check network status and verify the taosAdapter service is running.                     |
| 106        | Authentication fail                                                             | Incorrect authentication parameters                   | Verify the username and password are correct.                                           |
| 107        | Unknown SQL type in TDengine                                                    | Unsupported data type                                | Check the data types supported by TDengine TSDB.                                       |
| 108        | Connection has been closed                                                      | The connection has been closed                        | Check if the Connection is used after being closed, or verify connection status.       |
| 109        | Fetch block data parse fail                                                     | Data parsing exception                               | Parsing of fetched query data failed; confirm the connector version matches the TDengine server version. |
| 110        | WebSocket connection has reached its maximum limit                              | Maximum number of WebSocket connections reached       | Report an issue on GitHub.                                                              |
| 111        | Topic partitions and positions are not equal in length                          | Mismatch between offset data for given partitions and topic partitions | Re-subscribe.                                                                           |
| 112        | Version mismatch. The minimum required TDengine TSDB version is 3.3.2.0         | Version mismatch                                      | TDengine TSDB versions lower than 3.3.2.0 are not supported; upgrade to version 3.3.2.0 or higher. |

- [TDengine TSDB Node.js Connector Error Code](https://github.com/taosdata/taos-connector-node/blob/main/nodejs/src/common/wsError.ts)

### C\#

| Error Code | Error Description                         | Possible Error Scenarios or Reasons              | Recommended User Actions                                           |
| ---------- | ----------------------------------------- | ------------------------------------------------ | ------------------------------------------------------------------ |
| 0xF001     | WebSocket Reconnection Failed             | Reconnection failed due to the exit of the connected taosAdapter | Check the status of taosAdapter and retry after a period of time.  |
| 0xF002     | WebSocket Message Mismatch                | Duplicate request IDs generated                  | Close the current connection, wait for a period, then reconnect; do not pass duplicate request IDs. |
| 0xF003     | WebSocket Connection Closed               | Using a closed WebSocket connection              | Close the current connection and retry with a new connection.      |
| 0xF004     | WebSocket Write Timeout                   | WebSocket write request timeout                  | Check for network issues, increase the write timeout parameter, then close the current connection and retry with a new one. |
| 0xF005     | WebSocket Connection Failed               | The connected taosAdapter exited                 | Check the status of taosAdapter and retry after a period of time.  |
| 0xF006     | WebSocket Close Message Received          | taosAdapter closed the connection due to heartbeat timeout caused by network issues | Check for network issues and retry after a period of time.         |

### taosAdapter

| Error Code | Error Description                              | Possible Error Scenarios or Reasons            | Recommended User Actions                                                   |
|------------|------------------------------------------------|------------------------------------------------|----------------------------------------------------------------------------|
| 0xFFFF     | taosAdapter request parameter or process error | taosAdapter request parameter or process error | Check the error cause based on the error message                           |
| 0xFFFE     | taosAdapter query request exceeded the limit   | taosAdapter query request exceeded the limit   | Reduce the concurrency of query requests                                   |
| 0xFFFD     | Query SQL has been rejected                    | Query SQL has been rejected                    | If you do not want to be intercepted, check the taosAdapter configuration. |
