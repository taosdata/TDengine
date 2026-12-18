---
title: 机器学习算法
sidebar_label: 机器学习算法
---

TDgpt 支持将自定义机器/深度学习模型用于异常检测。只需编写一个适配器类并部署到 Anode，即可集成任何基于 PyTorch 或 Keras 开发的模型。详细步骤见 [添加机器学习模型](../../01-tdgpt/06-dev/02-ml/index.md)。

## IForest

IForest（Isolation Forest）是基于隔离树的无监督集成学习异常检测算法。该算法通过随机选择特征和切分值构建多棵隔离树，并根据数据点被隔离所需的路径长度计算离群程度。数据点越容易被隔离，路径越短，越可能是异常点。IForest 不需要预训练模型文件，TDgpt 会在每次调用时基于输入数据拟合检测器。

| 参数 | 说明 | 是否必选 | 默认值 |
| --- | --- | --- | --- |
| contamination | 预期异常点比例，取值范围为 `(0, 0.5]` | 否 | `0.1` |
| n_estimators | 隔离树数量，必须大于 `0` | 否 | `100` |
| random_state | 随机种子 | 否 | `42` |

```sql
--- 使用 IForest 进行多变量异常检测
SELECT
  _WSTART,
  COUNT(*)
FROM foo ANOMALY_WINDOW(foo.i32, foo.i64, 'algo=iforest,contamination=0.1,n_estimators=100,random_state=42')
```

## 后续添加的算法

- One-Class Support Vector Machines (SVM)
