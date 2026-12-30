---
sidebar_label: System and Metadata Functions
title: System and Metadata Functions
description: Syntax and usage of system and metadata functions
---

## System and Metadata Functions

### DATABASE

```sql
SELECT DATABASE();
```

**Function Classification**: Scalar function.

**Description**: Returns the currently logged-in database. If no default database was specified at login and the USE command has not been used to switch databases, it returns NULL.

### CLIENT_VERSION

```sql
SELECT CLIENT_VERSION();
```

**Function Classification**: Scalar function.

**Description**: Returns the client version.

### SERVER_VERSION

```sql
SELECT SERVER_VERSION();
```

**Function Classification**: Scalar function.

**Description**: Returns the server version.

### SERVER_STATUS

```sql
SELECT SERVER_STATUS();
```

**Function Classification**: Scalar function.

**Description**: Checks if all dnodes on the server are online; if so, it returns success, otherwise, it returns an error that the connection could not be established. To check the status of the cluster, it is recommended to use `SHOW CLUSTER ALIVE;`, which, unlike `SELECT SERVER_STATUS();`, does not return an error when some nodes in the cluster are unavailable, but instead returns different status codes, see: [SHOW CLUSTER ALIVE](../../09-system-info/03-show.md#show-cluster-alive)

### CURRENT_USER

```sql
SELECT CURRENT_USER();
```

**Function Classification**: Scalar function.

**Description**: Retrieves the current user.

### SLEEP

```sql
SELECT SLEEP(seconds);
```

**Function Classification**: Scalar function.

**Description**: Pauses execution for the specified number of seconds. When used in a table query, `SLEEP` is evaluated once per row; total wait time equals the sum of each row's duration.

**Parameters**:

- `seconds`: DOUBLE - Number of seconds to sleep (supports fractional values like 0.5); negative or NULL values skip the sleep and return 0

**Return value**: INT - Returns 0 on success or for negative/NULL arguments

**Examples**:

```sql
-- Sleep for 2 seconds
SELECT SLEEP(2);

-- Sleep for 500 milliseconds
SELECT SLEEP(0.5);

-- Negative argument returns 0 immediately
SELECT SLEEP(-1);

-- NULL argument returns 0 immediately
SELECT SLEEP(NULL);

-- Used with a table query: SLEEP is evaluated once per row;
-- total wait time equals the sum of each row's duration
SELECT
  SLEEP(1),
  col1
FROM table1;
```
