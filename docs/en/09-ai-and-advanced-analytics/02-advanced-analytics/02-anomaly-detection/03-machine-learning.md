---
title: Machine Learning Algorithms
sidebar_label: Machine Learning Algorithms
---

TDgpt supports custom machine and deep learning models for anomaly detection. You can integrate any model developed with PyTorch or Keras by writing a small adapter class and deploying it to the Anode. For a step-by-step guide, see [Add Machine Learning Models to TDgpt](../../01-tdgpt/06-dev/02-ml/index.md).

## IForest

Isolation Forest is an unsupervised ensemble anomaly detection algorithm based on isolation trees. It builds multiple trees by randomly selecting features and split values, then measures how quickly a data point is isolated. Points that are isolated in fewer steps receive a higher anomaly score. IForest does not require a pretrained model file; TDgpt fits the detector from the input data on each call.

| Parameter | Description | Required | Default |
| --- | --- | --- | --- |
| `contamination` | Expected proportion of anomalies; range `(0, 0.5]` | No | `0.1` |
| `n_estimators` | Number of isolation trees; must be greater than `0` | No | `100` |
| `random_state` | Random seed | No | `42` |

```sql
--- Multivariate anomaly detection with IForest
SELECT
  _WSTART,
  COUNT(*)
FROM foo ANOMALY_WINDOW(foo.i32, foo.i64, 'algo=iforest,contamination=0.1,n_estimators=100,random_state=42')
```

## Algorithms in Development

- One-Class Support Vector Machines (SVM)
