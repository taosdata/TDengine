# TDgpt REST API

Request and response examples for the routes in `lib/app.py`. Each route has a commented request, the response, and the errors it can return.

## Conventions

- Base URL: `http://<host>:6035`. 6035 is the default bind in `cfg/taosanode.config.py`. POST bodies are JSON with `Content-Type: application/json`.
- JSON has no comments. The `jsonc` blocks below carry comments for reading, so strip them before sending.
- Analysis routes report an error as `{"msg": "...", "rows": -1}`. Check `rows`, not the HTTP status. Deploy, undeploy and foundation model routes return `{"status": "error", ...}` with a real HTTP status code.
- Algorithm names are case-insensitive. `GET /list` shows the algorithms and parameters registered on the running server, and what it returns is authoritative.

### Column-oriented data

`/anomaly-detect`, `/forecast`, `/imputation`, `/correlation` and `/api/v1/analysis/pearsonr` take the same data layout:

```jsonc
{
  // Required. A list of columns, not rows. All columns have the same length.
  "data": [
    [1700000000000, 1700000001000, 1700000002000],  // timestamps
    [1.0, 2.0, 3.0]                                 // values
  ],

  // Required. One [name, type, bytes] entry per column, in the same order as data.
  // The name is what the server looks for:
  //   ts                       the timestamp column
  //   val                      the value column to analyze (required)
  //   val1                     the second series (correlation, pearsonr)
  //   past_dynamic_real*       past covariates (forecast)
  //   dynamic_real*            future covariates (forecast)
  "schema": [["ts", "TIMESTAMP", 8], ["val", "DOUBLE", 8]],

  // Optional, string. Algorithm parameters as key=value pairs separated by commas.
  "option": "k=3",

  // Optional, default 1. 1 rejects white noise data (series longer than 16 points)
  // with an error. 0 skips the check.
  "wncheck": 1
}
```

- At least 2 columns are required, and all of them must have the same number of rows.
- `/anomaly-detect`, `/forecast` and `/imputation` also need 10 to 40000 rows. The correlation routes do not check the row count.
- `option` is `key=value,key=value`. Whitespace around keys and values is trimmed. Entries without `=`, with an empty key or value, or shorter than 3 characters are skipped. The keys `rows`, `start_ts`, `time_step`, `period`, `conf`, `return_conf`, `precision` and `tz` are reserved and ignored in `option`.

## Routes

| Route | Method | Purpose |
| --- | --- | --- |
| `/` | GET | Version string |
| `/status` | GET | Readiness |
| `/list` | GET | All registered algorithms with parameters |
| `/models` | GET | Loaded model files |
| `/anomaly-detect` | POST | Anomaly detection |
| `/forecast` | POST | Forecast |
| `/imputation` | POST | Missing value imputation |
| `/correlation` | POST | DTW and TLCC |
| `/api/v1/analysis/pearsonr` | POST | Pearson correlation |
| `/regression` | POST | Regression |
| `/classification` | POST | Classification |
| `/clustering` | POST | Clustering |
| `/series-diagnosis` | POST | Whole-series diagnosis |
| `/api/v1/analysis/association` | POST | Association rules |
| `/api/v1/analysis/profile-search` | POST | Similar profile search |
| `/api/v1/analysis/batch`, `/tool/batch` | POST | Batch envelope |
| `/api/v1/analysis/batch/algos`, `/tool/batch/algos` | GET | Batch algorithms |
| `/deploy`, `/undeploy` | POST | Dynamic model deployment |
| `/api/v1/foundation-models/...` | GET, POST | Foundation model management |

## Service routes

```shell
curl -s http://localhost:6035/status
# {"protocol": 1.0, "status": "ready"}

curl -s http://localhost:6035/list
```

`GET /` returns the server version as plain text. `GET /list` returns one group per service type:

```jsonc
{
  "protocol": 1.0,
  "version": 0.1,
  "details": [
    {
      "type": "anomaly-detection",  // forecast, imputation, correlation, regression,
                                    // classification, clustering or series_diagnosis
      "algo": [
        {
          "name": "ksigma",         // the value to send in the algo field
          "desc": "...",
          "params": {"k": 3},       // option keys with their defaults
          "status": "...",
          "builtins": true          // false for a deployed model
        }
      ]
    }
  ]
}
```

`GET /models` returns the model files loaded in memory, keyed by model name.

## /anomaly-detect

Finds anomalous points in one series.

```jsonc
{
  // Optional, default ksigma. Built-ins: grubbs, iqr, ksigma, lof, copod, ecod,
  // hbos, iforest, pca. A deployed model name also works.
  "algo": "ksigma",

  // Required. Column-oriented data, 10 to 40000 rows.
  "data": [
    [1700000000000, 1700000001000, 1700000002000, 1700000003000, 1700000004000, 1700000005000, 1700000006000, 1700000007000, 1700000008000, 1700000009000, 1700000010000, 1700000011000],
    [10.1, 10.0, 9.9, 10.2, 10.0, 10.1, 9.8, 10.0, 40.0, 10.1, 9.9, 10.0]
  ],
  "schema": [["ts", "TIMESTAMP", 8], ["val", "DOUBLE", 8]],

  // Optional. Parameters of the chosen algorithm.
  "option": "k=3"
}
```

Parameters and defaults as reported by `/list`:

| algo | Parameters |
| --- | --- |
| `ksigma` | `k` (3) |
| `grubbs`, `iqr` | none |
| `lof` | `neighbors` (10), `algorithm` (auto) |
| `copod`, `ecod` | `contamination` (0.1) |
| `hbos` | `contamination` (0.1), `n_bins` (10) |
| `iforest` | `contamination` (0.1), `n_estimators` (100), `random_state` (42) |
| `pca` | `contamination` (0.1), `n_components` (none), `standardization` (1) |

Response. The values below are illustrative:

```jsonc
{
  "algo": "ksigma",
  "option": "k=3",                       // the option string as received
  "res": [[1700000008000, 1700000008000]], // anomaly windows as [start ts, end ts]
  "rows": 1,                              // number of windows
  "mask": [-1]                            // the algorithm's anomaly code for each window
}
```

If no point is anomalous, `res` is empty and `rows` is 0.

## /forecast

Forecasts the next values of one series.

```jsonc
{
  // Optional, default holtwinters. Built-ins: arima, ces, ets, holtwinters, prophet,
  // theta. The foundation models chronos, moirai, timemoe-fc, timesfm and tdtsfm_1
  // appear in /list only when they are installed and running.
  "algo": "holtwinters",

  // Required. Column-oriented data, 10 to 40000 rows.
  "data": [
    [1700000000000, 1700000001000, 1700000002000, 1700000003000, 1700000004000, 1700000005000, 1700000006000, 1700000007000, 1700000008000, 1700000009000, 1700000010000, 1700000011000],
    [1.0, 1.5, 2.1, 2.4, 3.1, 3.4, 4.0, 4.6, 5.1, 5.4, 6.1, 6.5]
  ],
  "schema": [["ts", "TIMESTAMP", 8], ["val", "DOUBLE", 8]],

  // Optional, integer from 1 to 1024. Number of values to forecast.
  "forecast_rows": 5,

  // Optional, integer. Timestamp of the first forecast value, in the unit of prec.
  "start": 1700000012000,

  // Optional, integer. Interval between forecast timestamps, in the unit of prec.
  "every": 1000,

  // Optional, number. Confidence level of the interval.
  "conf": 0.95,

  // Optional, integer. 1 returns the lower and upper bounds, 0 returns only the forecast.
  "return_conf": 1,

  // Optional, string. Timestamp precision, for example ms.
  "prec": "ms",

  // Optional, string. Time zone, for example UTC.
  "tz": "UTC",

  // Optional. Algorithm specific parameters, for example the arima orders.
  "option": ""
}
```

`forecast_rows`, `start`, `every`, `conf`, `return_conf`, `prec` and `tz` are top-level fields. They are not read from `option`, where those names are reserved. `/list` shows the `option` keys of each algorithm: `arima` has `start_p`, `max_p`, `start_q`, `max_q` and `diff`, `ces` has `model`, and `ets` has `model` and `damped`.

Response. The values below are illustrative:

```jsonc
{
  "algo": "holtwinters",
  "option": "",
  "rows": 5,                // number of forecast rows
  "mse": 2.99,              // fit error, returned by holtwinters; other algorithms may omit it or add their own fields
  "period": 0,              // the seasonal period the algorithm used
  "res": [
    [1700000012000, 1700000013000, 1700000014000, 1700000015000, 1700000016000],  // timestamps
    [6.9, 7.3, 7.8, 8.2, 8.7],                                                    // forecast values
    [6.4, 6.7, 7.1, 7.4, 7.8],                                                    // lower bound, only with return_conf=1
    [7.4, 7.9, 8.5, 9.0, 9.6]                                                     // upper bound, only with return_conf=1
  ]
}
```

The covariates `past_dynamic_real*` and `dynamic_real*` are passed to algorithms that support them and ignored by the others. Some algorithms add their own fields to the response.

## /imputation

Fills the gaps of one series.

```jsonc
{
  // Optional, default moment. A name from /list under type imputation.
  "algo": "moment",

  // Required. Column-oriented data, 10 to 40000 rows.
  "data": [
    [1700000000000, 1700000001000, 1700000002000, 1700000003000, 1700000004000, 1700000005000, 1700000006000, 1700000007000, 1700000008000, 1700000009000],
    [1.0, 1.1, 1.2, 1.3, 1.4, 1.5, 1.6, 1.7, 1.8, 1.9]
  ],
  "schema": [["ts", "TIMESTAMP", 8], ["val", "DOUBLE", 8]],

  // Optional, default ms. Timestamp precision: d, h, m, s, ms, us or ns.
  "prec": "ms",

  // Optional, default 1ms. Expected interval between samples: a number followed by
  // d, h, m, s, ms or us. No two timestamps may be closer than this interval.
  "freq": "1000ms",

  // Optional. Algorithm parameters.
  "option": ""
}
```

The default algorithm `moment` calls an upstream foundation model service. If that service is not running, the response is `{"msg": "failed to connect to the upstream imputation service", "rows": -1}`. The response fields below come from reading the handler and were not checked against a running service.

Response. The server also returns the fields the algorithm adds, so read the ones you need:

```jsonc
{
  "algo": "moment",
  "option": "",
  "rows": 10,        // number of timestamps in ts
  "ts": [],          // the regular timestamp list
  "target": [],      // the series with the gaps filled
  "mask": []         // 1 marks a point that was filled
}
```

## /correlation

Compares two series with DTW or time lagged cross correlation.

```jsonc
{
  // Required. dtw or tlcc.
  "algo": "dtw",

  // Required. Two value columns: val and val1. The row count is not limited.
  "data": [
    [1700000000000, 1700000001000, 1700000002000, 1700000003000],
    [1.0, 2.0, 3.0, 2.0],
    [1.1, 2.1, 2.9, 2.2]
  ],
  "schema": [["ts", "TIMESTAMP", 8], ["val", "DOUBLE", 8], ["val1", "DOUBLE", 8]],

  // Optional. Parameters of the algorithm. /list shows none for dtw and tlcc.
  "option": "",

  // Optional, default 1. The white noise check also applies here. Set 0 to skip it.
  "wncheck": 0
}
```

Response for `dtw`. `rows` is the length of `path`:

```jsonc
{"option": "", "rows": 4, "distance": 0.4, "path": [[0, 0], [1, 1], [2, 2], [3, 3]]}
```

Response for `tlcc`. `rows` is the number of lags:

```jsonc
{"option": "", "rows": 3, "lags": [-1, 0, 1], "ccf_vals": [0.2, 0.9, 0.1]}
```

The numbers above are illustrative. A missing `algo` returns `algo is missing in requests`, and any other name returns `unsupported algo: <name>`.

## /api/v1/analysis/pearsonr

Pearson correlation of two series. The request is the same as for `/correlation` without `algo`:

```jsonc
{
  "data": [
    [1700000000000, 1700000001000, 1700000002000, 1700000003000],
    [1.0, 2.0, 3.0, 4.0],
    [2.0, 4.1, 5.9, 8.2]
  ],
  "schema": [["ts", "TIMESTAMP", 8], ["val", "DOUBLE", 8], ["val1", "DOUBLE", 8]],
  "wncheck": 0
}
```

```jsonc
{
  "option": null,
  "rows": 1,
  "correlation_coefficient": 0.999,  // 0 when the coefficient is not finite, for example a constant series
  "p_value": 0.001                   // 1 in that case
}
```

Without the `val1` column the error is `a second data column is required for pearsonr`.

## /regression and /classification

Both score rows of features with a deployed model. `algo` is the model name from `/list` under type `regression` or `classification`. They share one request layout, which differs from the one above: every column is a feature, `ts` is not needed, and `schema` is required.

```jsonc
{
  // Required, string. Model name.
  "algo": "my_model",

  // Required. A list of feature columns. All columns have the same length. The
  // server transposes them into one row per sample.
  "data": [
    [1.0, 2.0, 3.0],   // feature x1 for 3 samples
    [0.5, 0.7, 0.9]    // feature x2 for the same samples
  ],

  // Required, non-empty. Describes the columns of data.
  "schema": [["x1", "DOUBLE", 8], ["x2", "DOUBLE", 8]],

  // Optional. Parameters of the model.
  "option": ""
}
```

Response. `res` holds one prediction per sample, in input order:

```jsonc
{"algo": "my_model", "option": "", "res": [0.8, 1.1, 1.4], "rows": 3}
```

Errors: `missing required field: algo`, `missing required field: schema`, `missing required field: data`, and `data inconsistent, number of rows in different columns are not identical`. For `/classification` the number of predictions must equal the number of samples.

## /clustering

Clusters samples. The request does not use `schema` or `option`:

```jsonc
{
  // Required, string. kmeans, dbscan or gmm.
  "algo": "kmeans",

  // Required, non-empty. Either a list of samples, each a list of numbers,
  // or a plain list of numbers, which is treated as one feature per sample.
  "data": [[1.0, 1.1], [1.1, 0.9], [8.0, 8.2], [7.9, 8.1]],

  // Optional. A timestamp per sample, so the same length as data.
  "ts": [1700000000000, 1700000001000, 1700000002000, 1700000003000],

  // Optional, an object (not an option string). Parameters of the algorithm.
  // Values are converted to the type shown. /list shows none for these algorithms.
  //   kmeans: n_clusters   integer >= 1, default 3, at most the number of samples
  //           init         k-means++ or random
  //           max_iter     integer > 0
  //           n_init       integer >= 1
  //           random_state integer
  //   dbscan: eps          number > 0, default 0.5, neighborhood radius
  //           min_samples  integer >= 1, default 5
  //           metric       distance metric name
  //   gmm:    n_components integer >= 1, default 3, at most the number of samples
  //           covariance_type full, tied, diag or spherical, default full
  //           max_iter     integer > 0
  //           random_state integer
  "params": {"n_clusters": 2}
}
```

Response. The values below are illustrative:

```jsonc
{
  "algo": "kmeans",
  "params": {"n_clusters": 2},   // the params object as received
  "labels": [0, 0, 1, 1],   // cluster id per sample
  "centers": [],            // cluster centers
  "n_clusters": 2,
  "metrics": {},            // clustering quality metrics
  "rows": 4,                // number of labels
  "n_noise": 0,             // only when the algorithm reports it, for example dbscan
  "probabilities": [],      // only when the algorithm reports them, for example gmm
  "ts": []                  // only when the algorithm returns it
}
```

Errors: `missing required field: algo`, `missing required field: data`, `data must be a non-empty list`, `ts_list length must match data length` and `clustering algorithm '<name>' not found`.

## /series-diagnosis

Scores whole series. Each series is one sample and gets one anomaly score. A higher score means more anomalous, and the caller owns the threshold.

### Endpoint

`POST http://<host>:6035/series-diagnosis` with `Content-Type: application/json`. 6035 is the default bind in `cfg/taosanode.config.py`.

### Request

```jsonc
{
  // Required, string. Algorithm name, case-insensitive.
  // Built-ins: diagnosis_iforest, ocsvm.
  // For a deployed model, use the model name given at /deploy.
  "algo": "diagnosis_iforest",

  // Required, list of series. Each series is a non-empty list of numbers.
  // Built-ins: 5 to 256 series, each with at least min_points (default 10)
  // and at most 40000 points, and at most 400000 points in total.
  // Deployed model: exactly 1 series.
  "data": [
    [10.1, 10.0, 9.9, 10.2, 10.0, 10.1, 9.8, 10.0, 10.1, 9.9],
    [10.0, 10.2, 10.1, 9.9, 10.0, 10.0, 10.1, 9.9, 10.2, 10.0],
    [9.9, 10.0, 10.1, 10.0, 10.2, 9.9, 10.0, 10.1, 10.0, 9.8],
    [10.1, 9.9, 10.0, 10.0, 10.1, 10.2, 9.9, 10.0, 10.1, 10.0],
    [10.0, 10.1, 9.9, 10.0, 40.0, 10.1, 10.0, 9.9, 10.0, 10.2]
  ],

  // Optional. Accepted for client compatibility; this endpoint does not read it.
  "schema": [["ts", "TIMESTAMP", 8], ["val", "DOUBLE", 8]],

  // Optional, must be a string. Comma separated key=value pairs that set the
  // algorithm parameters listed below. Unknown keys are ignored.
  "option": "min_points=10,clip=5"
}
```

JSON does not allow comments, so strip them before sending. A complete request:

```shell
curl -s -X POST http://localhost:6035/series-diagnosis \
  -H 'Content-Type: application/json' \
  -d '{"algo":"diagnosis_iforest","data":[[10.1,10.0,9.9,10.2,10.0,10.1,9.8,10.0,10.1,9.9],[10.0,10.2,10.1,9.9,10.0,10.0,10.1,9.9,10.2,10.0],[9.9,10.0,10.1,10.0,10.2,9.9,10.0,10.1,10.0,9.8],[10.1,9.9,10.0,10.0,10.1,10.2,9.9,10.0,10.1,10.0],[10.0,10.1,9.9,10.0,40.0,10.1,10.0,9.9,10.0,10.2]],"option":"clip=5"}'
```

### The option string

- Format: `key=value,key=value`. Whitespace around keys and values is trimmed.
- Entries without `=`, with an empty key or value, or shorter than 3 characters are skipped silently.
- The keys `rows`, `start_ts`, `time_step`, `period`, `conf`, `return_conf`, `precision` and `tz` are reserved and ignored.
- A known key with an invalid value is rejected with an error response.

### Algorithms and parameters

| algo | Score | Parameters |
| --- | --- | --- |
| `diagnosis_iforest` | IsolationForest fitted on the request dataset | `min_points`, `clip`, `n_estimators`, `contamination`, `random_state` |
| `ocsvm` | OneClassSVM fitted on the request dataset | `min_points`, `clip`, `nu`, `kernel`, `gamma` |

| Parameter | Type and range | Default | Meaning |
| --- | --- | --- | --- |
| `min_points` | integer, >= 10 | 10 | Minimum points per series. It can only be raised. |
| `clip` | number, >= 0 | 0 | Upper bound for each score. 0 means no bound. |
| `n_estimators` | integer, 10 to 500 | 100 | Number of trees. |
| `contamination` | `auto` or number in (0, 0.5] | `auto` | Expected outlier fraction. |
| `random_state` | integer, 0 to 4294967295 | 0 | Random seed. |
| `nu` | number in (0, 1] | 0.1 | Lower bound on the support vector fraction. |
| `kernel` | `rbf`, `linear`, `poly`, `sigmoid` | `rbf` | SVM kernel. |
| `gamma` | `scale`, `auto` or number > 0 | `scale` | Kernel coefficient. |

The two model algorithms (`diagnosis_iforest`, `ocsvm`) use the TDmodel feature layout: 22 catch22 features followed by 22 summary features per series, standardized across the request. They fit on the request itself, so results on very small datasets are unreliable.

### Response

Built-in algorithms return one score per input series, in input order:

```jsonc
{
  "algo": "diagnosis_iforest",  // the algorithm name, lower-cased
  "res": [0.0, 0.0, 0.0, 0.0, 0.05444888531686787],  // one float per series, higher = more anomalous (values shown are for the request above without option)
  "rows": 5                     // number of series scored
}
```

A deployed model takes one series and returns a single score:

```jsonc
{
  "algo": "my_model",      // the deployed model name
  "score": 0.25,           // float, higher = more anomalous
  "rows": 1
}
```

`diagnosis_iforest` and `ocsvm` fit on the request dataset, so their scores are relative to it and should not be compared across requests.

### Errors

An error is a JSON body with `rows` set to -1 and a `msg`. Check `rows` rather than relying on the HTTP status.

```json
{"msg": "series diagnosis needs between 5 and 256 series, got 4", "rows": -1}
```

Typical messages:

- `missing required field: algo` or `missing required field: data`
- `option must be a string`
- `series N must be a non-empty list of numbers`
- `invalid data values in series N: ...`
- `series N too long: got X points, max is 40000`
- `dataset too large: more than 400000 points in total ...`
- `series diagnosis needs between 5 and 256 series, got N`
- `series N too short for diagnosis: got X points, need >= 10`
- `series N contains NaN, Inf, or None values`
- `a deployed model accepts exactly 1 series, got N`
- A parameter message, for example `parameter 'nu' must be in (0, 1]`

### Discovering algorithms

`GET /list` returns every registered service. The entry with `type` equal to `series_diagnosis` lists the built-ins and the deployed models with their parameters.

### Deployed models

A model deployed through `/deploy` with config `algo` set to `iforest_diagnosis` or `svm_diagnosis` is called through the same endpoint with exactly one series. It uses the feature layout declared in its config (`feature_fns` and `catch22_policy`). Without them, catch22 features only and the legacy constant-series policy are assumed. The minimum series length is 10.

## /api/v1/analysis/association

Mines association rules with Apriori. This route does not use the column layout, and `option` is a JSON object here, not a string.

```jsonc
{
  // Required. Either a list of transactions or a 0/1 matrix.
  // transactions: one list of item names (strings) per transaction.
  // matrix: one row per transaction, one 0/1 value per item (converted to boolean).
  // The format is detected from the first row: a list of strings means transactions.
  "data": [
    ["bread", "milk"],
    ["bread", "butter"],
    ["bread", "milk", "butter"],
    ["milk", "butter"]
  ],

  // Optional. Accepted but not used.
  "schema": null,

  // Optional, an object. Every key is optional.
  "option": {
    // number in [0, 1], default 0.3. With fewer than 100 transactions a value
    // below 0.05 is raised to 0.05.
    "min_support": 0.3,

    // number in [0, 1], default 0.6.
    "min_confidence": 0.6,

    // integer >= 1, default 100. Maximum number of rules returned.
    "max_rules": 100,

    // "matrix" or "transactions". Overrides the detection from the data.
    "data_format": "transactions"
  }
}
```

At most 200 distinct items are accepted.

```jsonc
{
  "rows": 3,                 // number of rules
  "algo": "apriori",
  "option": {},              // the option object as received
  "rules": [],               // the rules found, at most max_rules
  "itemsets": [],            // the frequent itemsets
  "num_transactions": 4,
  "num_items": 3
}
```

Errors: `'data' is required in payload`, `empty data provided`, `min_support must be between 0.0 and 1.0`, `min_confidence must be between 0.0 and 1.0`, `max_rules must be >= 1` and `Too many features (N), max 200 allowed ...`.

## /api/v1/analysis/profile-search

Finds the windows of a target series that look like a source profile.

```jsonc
{
  // Optional, default none. none, min-max, z-score or centering.
  // Applied to the source and to every candidate before comparing.
  "normalization": "z-score",

  // Required. The similarity measure.
  "algo": {
    // dtw or cosine.
    "type": "dtw",

    // Optional. dtw only, except the window sizes, which are the same for both.
    "params": {
      "radius": 5,               // integer 1 to 10, default 1
      "min_window": 5,           // integer >= 1, smallest window length searched
      "max_window": 20,          // integer >= min_window, largest window length searched
      "window_size_step": 2,     // integer >= 1, default 1. dtw only
      "window_sliding_step": 1   // integer >= 1, default 1
    }
  },

  // Required. Choose how many matches to return. Set num or threshold, never both.
  "result": {
    "num": 3,                    // integer 1 to 500, the best N matches
    // "threshold": 0.5,         // dtw: distance >= 0 and smaller is better.
                                 // cosine: similarity in [-1, 1] and larger is better.
                                 // At most 500 matches are returned.
    "exclude_source": true,      // drop the match that is the source window itself
    "exclude_overlap": true      // drop a match that overlaps a better ranked one
  },

  // Required. The profile to look for, at most 10000 points. Either an object
  // with data and an optional ts of the same length, or a plain list of numbers.
  "source_data": {
    "ts": [1000, 2000, 3000, 4000, 5000],
    "data": [1, 2, 3, 4, 5]
  },

  // Required. The series to search. data is either one series with a ts of the
  // same length, or a list of profiles (at most 10000, 100000 points in total).
  // For cosine every profile must have the same length as source_data.
  "target_data": {
    "ts": [1, 2, 3, 4, 5, 6],
    "data": [1, 2, 3, 4, 5, 6]
  }
}
```

`target_data.ts` is either a list of timestamps, such as `[1, 2, 3, 4, 5, 6]`, or a list of `[start, end]` windows, such as `[[1, 5], [2, 6]]`. Values must be finite numbers.

Response. The values below are illustrative:

```jsonc
{
  "rows": 3,
  "metric_type": "dtw_distance",   // or cosine_similarity
  "matches": [
    {"criteria": 0.12, "ts_window": [1, 5], "num": 7},  // num is the number of points in the window
    {"criteria": 0.21, "ts_window": [2, 6], "num": 5},
    {"criteria": 0.35, "ts_window": [3, 7], "num": 4}
  ]
}
```

Matches are sorted best first: ascending `criteria` for `dtw_distance`, descending for `cosine_similarity`. Errors include `"num" and "threshold" cannot be set at the same time`, `either "num" or "threshold" must be provided` and `unsupported normalization: <name>`.

## /api/v1/analysis/batch

Builds a golden batch envelope: the center, lower and upper curves of a process that repeats in several batches. `/tool/batch` is the same route under its legacy name.

```jsonc
{
  // Required. Measured values, 10 to 40000 finite numbers.
  "data": [1.0, 1.2, 1.5, 1.9, 2.4, 2.6, 2.9, 3.3, 3.6, 4.0, 1.1, 1.3, 1.6, 2.0, 2.3, 2.7, 3.0, 3.2, 3.7, 4.1],

  // Required. One timestamp per value, integers, in ascending order.
  "ts": [0, 1, 2, 3, 4, 5, 6, 7, 8, 9, 20, 21, 22, 23, 24, 25, 26, 27, 28, 29],

  // Required. The batches as [start, end] timestamp pairs, at most 1000.
  "window": [[0, 9], [20, 29]],

  // Optional. Omit it for the built-in pipeline. An empty string is rejected.
  // A user provided batch algorithm is selected by name, and
  // GET /api/v1/analysis/batch/algos lists the names.
  // "algo": "my_batch_algo",

  // Optional. Parameters of the chosen algorithm. For the built-in pipeline the
  // keys below are the defaults. An unknown key, or a value outside its range,
  // is ignored and the default is kept. "plot" cannot be set by the request.
  "config": {
    "hampel":     {"window_size": 7, "sigma": 3, "active": true},  // window_size 1 to 100, sigma 1 to 3
    "derivative": {"max_rate": 50, "active": true},
    "normalize":  {"target_len": 1000, "method": "linear"},        // target_len 100 to 100000, method linear or cubic
    "savgol":     {"window": 9, "polyorder": 2, "active": true},   // window 3 to 100000, polyorder 0 to 5
    "golden":     {"method": "median_percentile", "lower_percentile": 10, "upper_percentile": 90}  // percentiles 0 to 100
  }
}
```

Response. The three curves have the same length:

```jsonc
{
  "rows": 1000,        // length of each curve
  "center": [],        // median curve
  "lower": [],         // lower bound
  "upper": [],         // upper bound
  "algo": "...",       // the algorithm that produced the curves
  "version": null,     // version of a user provided algorithm, null for the built-in one
  "entry_sha256": null // checksum of a user provided algorithm, null for the built-in one
}
```

Errors: `'data', 'ts', and 'window' are required fields in the payload.`, `'ts' and 'data' must have the same length`, `'data' length must be in [10, 40000]`, `'ts' must be sorted in ascending order`, `'window' must be a list with at most 1000 entries` and `unknown batch algorithm '<name>', available: ...`.

### GET /api/v1/analysis/batch/algos

Lists the batch algorithms. `/tool/batch/algos` is the same route.

```jsonc
{
  "protocol": 1.0,
  "algo": [
    {
      "name": "...",
      "description": "built-in golden batch envelope pipeline",
      "version": null,
      "entry_sha256": null,
      "builtin": true,
      "config": {}   // the default pipeline configuration shown above
    }
  ]
}
```

User provided algorithms follow the built-in one in the list, each with its own parameters.

## /deploy

Registers a model so that the analysis routes can call it by name. Unlike the analysis routes, it answers with `{"status": ...}` and a real HTTP status code.

JSON form, for a model that needs no file:

```jsonc
{
  // Required. Name of the deployed model. Later requests send it in the algo field.
  "model_name": "my_iforest",

  // Required. The model configuration.
  "config": {
    // Required. The algorithm type, not the model name. The type decides which
    // route and which /list group the model appears in.
    //   forecast:          arima, prophet, deepar
    //   anomaly-detection: iforest, svm
    //   regression:        linear_regression, lasso, ridge, elasticnet, svr,
    //                      polynomial_regression, xgboost_regression, pls
    //   classification:    logistic_regression, decision_tree, xgboost
    //   series diagnosis:  iforest_diagnosis, svm_diagnosis
    // Any other value is rejected with HTTP 400.
    "algo": "iforest",

    // Optional. Parameters of the algorithm.
    "best_params": {"n_estimators": 10, "contamination": 0.05}
  }
}
```

Multipart form, for a model with a file. The `config` form field is a JSON string and the file goes in `model_binary`. A `.pkl` file holds a scikit-learn model, or a dict with a `model` key, and a `.tar.gz` archive holds a deep learning model. The server stores the file and sets `model_path` in the saved config:

```shell
curl -s -X POST http://localhost:6035/deploy \
  -F 'config={"model_name":"my_diag","algo":"iforest_diagnosis"}' \
  -F 'model_binary=@model.pkl'
```

A series diagnosis model can also declare the features it was trained on in the same config: `feature_fns` (a list of catch22 and summary feature names) and `catch22_policy` (`legacy` or `zero_constant`). Without them the model is scored on catch22 features only, with the `legacy` policy.

Responses:

```jsonc
{"status": "success", "message": "Model my_iforest deployed successfully"}   // HTTP 200
{"status": "error", "error": "Missing required fields in request payload, required: model_name and config"}   // HTTP 400
```

Other errors are HTTP 400 for an invalid model name, an unsupported `algo`, an invalid `config` JSON or an invalid model file, and HTTP 500 when a file cannot be saved. A failed deploy removes the files it wrote.

This section comes from reading `model_mgmt.py`. The multipart form is the least tested part, because the rules for a valid `model_name` and the handling of `model_path` were not read in full.

## /undeploy

Removes a deployed model and its files.

```jsonc
{
  // Required. The model_name used at /deploy.
  "model_name": "my_iforest"
}
```

```jsonc
{"status": "success", "message": "Model my_iforest undeployed successfully"}   // HTTP 200
{"status": "error", "error": "Model my_iforest not found"}                     // HTTP 404
```

A missing payload, a missing `model_name` or an invalid one returns HTTP 400. A directory that cannot be removed returns HTTP 500.

## /api/v1/foundation-models

Manages the time series foundation models and their shared runtime. Downloads, starts, stops and deletes run in the background. They answer with HTTP 202 and a `task_id`, which is polled through the status route.

| Route | Method | Purpose |
| --- | --- | --- |
| `/api/v1/foundation-models` | GET | List the foundation models with their status. Optional query `release`. |
| `/api/v1/foundation-models/<model_name>` | GET | One model. Optional query `release`. |
| `/api/v1/foundation-models/download` | POST | Download a model |
| `/api/v1/foundation-models/download-start` | POST | Download a model, then start it |
| `/api/v1/foundation-models/start` | POST | Start a model |
| `/api/v1/foundation-models/stop` | POST | Stop a model |
| `/api/v1/foundation-models/delete` | POST | Delete a model |
| `/api/v1/foundation-models/runtime` | GET | Status of the shared runtime. Optional query `release`. |
| `/api/v1/foundation-models/runtime/download` | POST | Install the shared runtime |
| `/api/v1/foundation-models/runtime/delete` | POST | Delete the shared runtime |
| `/api/v1/foundation-models/runtime/upgrade` | POST | Upgrade the shared runtime |
| `/api/v1/foundation-models/runtime/upgrades/<task_id>` | GET | Status of a runtime upgrade |
| `/api/v1/foundation-models/runtime/upgrades/<task_id>/recover` | POST | Recover a runtime upgrade |
| `/api/v1/foundation-models/<task_id>/status` | GET | Status of one background operation |
| `/api/v1/foundation-models/status/stream/all` | GET | Server-Sent Events with every operation update |

The default `GET /api/v1/foundation-models` reports a locally validated shared runtime
as `state: installed` when the catalog reports `outdated` or a failed target download.
`version` identifies the installed runtime. Local archive `size` and `digest` may be null.
`error`, when present, describes the failed target operation. Active transfers keep
their progress. An explicit `release` or `resource_base_url` preserves the target state.

`GET /api/v1/foundation-models/runtime` uses the bundled target by default.
Pass `?release=1.0.1` to check a specific release.

| Response field | Meaning |
| --- | --- |
| `data.installed.version` | Local runtime version, for example `1.0.0`. Older packages encode it in `installed.runtime_id` as `tsfm-runtime-1.0.0`. An unknown version is `null`. |
| `data.target.version` | Runtime package version offered by the selected catalog. |
| `data.target.release` | Catalog release to submit as `release` with `target.sha256` as `expected_sha256` when upgrading. |
| `data.upgrade_available` | Whether the installed and target archive digests differ when both resources are available. |

If `installed` or `target` is `null`, check `installed_error` or `target_error` respectively.

For the default `GET /api/v1/foundation-models`, a failed, timed-out or unreadable catalog
check falls back to the local inventory. HTTP 200 with `data.catalog_available: false`
lists only locally validated resources. `data.release` identifies the requested catalog.
Each resource's `version` describes the local installation and missing metadata may be null.
If the local inventory also fails, the original check error is returned. Queries with an
explicit `release` or `resource_base_url` report catalog errors directly.
See the [TSFM upgrade and compatibility guide (Chinese)](../packaging/TDGPT-TSFM-UPGRADE-CN.md).

### IDMP update queries

The [integration guide](../packaging/TDGPT-TSFM-UPGRADE-CN.md#6-idmp-更新接口) describes two queries. IDMP calls them through the `/tdgpt/api/v1` proxy prefix.

| Query | Client use |
| --- | --- |
| `GET /api/v1/foundation-models?catalog=bundled` | Load local runtime and model state plus bundled candidates when the page opens. |
| `GET /api/v1/foundation-models/updates?release=latest` | Check for updates on demand. TDgpt resolves the release once and returns `installed`, `target`, and `comparison` for each runtime or model. |

The `taosanodectl resource updates --release latest --format json` command uses the same comparison as the update query. IDMP uses the returned fields to display versions and changes. For a confirmed replacement, use the resolved `data.release` and the selected `target.sha256` as `release` and `expected_sha256`. Model replacement accepts this digest parameter on the existing download route with an explicit release and replace=true. A changed digest returns HTTP 409 during submission or fails the task before applying the replacement if it changes after submission. Update checks return 502 for an unreadable catalog and 504 when the query subprocess times out.

### IDMP update query responses

These HTTP 200 examples show selected resources and fields.

#### Bundled list

`GET /api/v1/foundation-models?catalog=bundled`

```json
{
  "status": "success",
  "data": {
    "release": "1.0.1",
    "catalog_available": true,
    "resources": [
      {
        "kind": "runtime",
        "name": "tsfm_runtime",
        "state": "installed",
        "version": "1.0.0",
        "bundled_version": "1.0.1",
        "model_state": "idle",
        "size": null,
        "digest": null
      },
      {
        "kind": "model",
        "name": "chronos",
        "state": "installed",
        "version": "1.0.0",
        "bundled_version": "1.0.0",
        "model_state": "idle",
        "service_status": "stopped"
      },
      {
        "kind": "model",
        "name": "moirai",
        "state": "missing",
        "version": null,
        "bundled_version": "1.0.0",
        "model_state": "missing"
      }
    ]
  }
}
```

If the bundled catalog cannot be read and the local inventory is available, the response can still return HTTP 200 with `catalog_available=false` and `release=null`.

#### Combined update check

`GET /api/v1/foundation-models/updates?release=latest`

```json
{
  "status": "success",
  "data": {
    "release": "1.0.1",
    "resources": [
      {
        "kind": "runtime",
        "name": "tsfm_runtime",
        "installed": {
          "state": "installed",
          "version": "1.0.0"
        },
        "target": {
          "version": "1.0.1",
          "sha256": "556f49759847b5f80ef7381ec269be79b29269638c92250a5c33f70878765609"
        },
        "comparison": "different"
      },
      {
        "kind": "model",
        "name": "chronos",
        "installed": {
          "state": "installed",
          "version": "1.0.0"
        },
        "target": {
          "version": "1.0.0",
          "sha256": "1e831352cb335315bfb61d72b3c79bd9d0034b8799bc221370683f7726ace028",
          "required_runtime": "1.0.0"
        },
        "comparison": "same"
      }
    ]
  }
}
```

If the update query times out, HTTP 504 returns the following body. Keep displaying the previously loaded local view.

```json
{
  "status": "error",
  "message": "Update check timed out"
}
```

### Download

`download` and `download-start` take the same body:

```jsonc
{
  // Required. A model name from the repository, for example moirai.
  // The special name tsfm_runtime installs the shared runtime instead of a model.
  "model_name": "moirai",

  // Optional. Release to download. The documented default is 1.0.1.
  "release": "1.0.1",

  // Optional. Resource repository URL. The configured default is used when omitted.
  "resource_base_url": "https://example.com/resources",

  // Optional, default false. Allow overwriting an installed model.
  "replace": false
}
```

`runtime/download` takes the same body without `model_name`. A runtime installed from a different release is refused unless `replace` is true.

```jsonc
{"status": "queued", "task_id": "download-moirai-abc123ef"}   // HTTP 202, illustrative
```

A missing `model_name` returns HTTP 400. A model or release that is not in the repository returns HTTP 404 with a `message`.

### Confirming a model replacement

Submit requests with `expected_sha256` to `/download`. The `/download-start` route returns HTTP 400 for this field.

Example request body for `POST /api/v1/foundation-models/download`. Use the release and digest from the update result.

```json
{
  "model_name": "chronos",
  "release": "1.0.1",
  "replace": true,
  "expected_sha256": "1e831352cb335315bfb61d72b3c79bd9d0034b8799bc221370683f7726ace028"
}
```

If the target digest changed before submission, HTTP 409 returns this body.

```json
{
  "status": "error",
  "message": "Target package changed; check updates again"
}
```

### Start, stop and delete

The three routes take one field and return a `task_id` with HTTP 202. A missing `model_name` returns HTTP 400. `delete` with `tsfm_runtime` deletes the shared runtime.

```jsonc
{
  // Required. The model to act on.
  "model_name": "moirai"
}
```

### Runtime upgrade

```jsonc
{
  // Required. An explicit release version. latest is not accepted.
  // Letters, digits, dot, underscore and hyphen, up to 128 characters.
  "release": "1.0.2",

  // Required. 64 lowercase hex characters, the checksum from the runtime inventory.
  "expected_sha256": "0000000000000000000000000000000000000000000000000000000000000000",

  // Optional. Resource repository URL.
  "resource_base_url": "https://example.com/resources"
}
```

The response is HTTP 202 with a `task_id` of the form `upgrade-` followed by 32 hex characters, or HTTP 200 when the release is already installed. Poll it with `GET .../runtime/upgrades/<task_id>`. A bad request returns HTTP 400, and an upgrade is refused with HTTP 409 while other model operations are queued or running. While a runtime upgrade or maintenance task is active, the runtime and model download, start, stop and delete routes also return HTTP 409.

### Status

```shell
curl -s http://localhost:6035/api/v1/foundation-models/download-moirai-abc123ef/status
curl -N http://localhost:6035/api/v1/foundation-models/status/stream/all
```

An operation is `queued`, `running`, `completed` or `failed`, and its status carries `task_id`, `status` and `progress`. The stream sends one event for each change of status or progress, and replays an operation that finished moments ago.

The response bodies of the status and list routes were not read in full, so the field lists above are the ones named in the code. Check a real response for the rest.
