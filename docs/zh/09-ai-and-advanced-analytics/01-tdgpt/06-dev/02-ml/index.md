---
title: 添加机器学习模型
sidebar_label: 添加机器学习模型
---

机器/深度学习模型一般要求训练集样本量足够大，才能取得不错的预测效果。训练过程要消耗一定量的时间和计算资源，并需要根据输入的数据进行定期的训练以及更新模型。TDgpt 内置了 PyTorch 和 Keras 机器学习库。所有使用 PyTorch 或 Keras 开发的模型均可以驱动运行。

本章介绍将预训练完成的机器/深度学习分析模型以自定义算法方式添加到 TDgpt 中的方法。

## 概述

自定义算法部署到 Anode 的 `custom_algo_dir` 目录，默认位于 `/var/lib/taos/taosanode/custom`。各类型算法放入对应子目录：

| 类型 | 目录 | 基类 |
| --- | --- | --- |
| 异常检测 | `custom/ad/` | `AbstractAnomalyDetectionService` |
| 预测 | `custom/fc/` | `AbstractForecastService` |
| 分类 | `custom/classification/` | `AbstractClassificationService` |
| 回归 | `custom/regression/` | `AbstractRegressionService` |

## 准备模型文件

将训练好的模型文件保存到 Anode 的模型目录，默认为 `/usr/local/taos/taosanode/model/`。建议为每个模型建立子目录，便于管理多个文件：

```bash
/usr/local/taos/taosanode/model/
└── my-model/
    ├── my-model.keras      # 或 .pt / .pkl，取决于加载方式
    └── my-model.info       # 可选：归一化参数、阈值等附加信息
```

## 编写适配代码

创建一个继承自对应 TDgpt 基类的 Python 文件，放入 `custom/` 下对应的子目录中。以下示例展示了异常检测模型所需的接口：

```python
import os
import joblib
import numpy as np
from lib.base import AbstractAnomalyDetectionService
from lib.conf import Configure
from lib.errors import failed_load_model_except
from lib.taosanalytics.model_cache import ModelFileManager

class _MyModelDetectionService(AbstractAnomalyDetectionService):
    name = "my_model"   # 在 SHOW ANODES FULL 中显示的算法名称
    desc  = "my anomaly detection model"

    def __init__(self):
        super().__init__()
        self.model = None
        # 通过缓存管理器注册模型文件，实现一次加载、多次复用
        ModelFileManager.get_instance().load_model_file(
            self.name,
            os.path.join(Configure.get_instance().get_model_directory(),
                         "my-model/my-model"),
            _MyModelDetectionService.do_load_model,
            self.name,
        )

    def execute(self):
        if self.input_is_empty():
            return []
        if self.model is None:
            failed_load_model_except(self.name)
        # 执行推理，返回列表：1 = 正常，-1 = 异常
        raise NotImplementedError("在此实现推理逻辑")

    def set_params(self, params):
        info = ModelFileManager.get_instance().get_model(self.name)
        self.model = info["model"]

    def get_params(self):
        return {}

    @classmethod
    def do_load_model(cls, path):
        # 返回 (model_info_dict, 创建时间字符串)。ModelFileManager 原样存储该字典；
        # set_params() 通过 get_model() 取回字典后，用 info["model"] 获取已加载的模型对象。
        raise NotImplementedError("在此实现模型加载逻辑")
```

预测、分类或回归模型分别继承 `AbstractForecastService`、`AbstractClassificationService` 或 `AbstractRegressionService`，并实现对应的 `execute()` 签名。

## 使用 AI Skill 部署

TDgpt 提供 AI Skill，位于 `skills/tdgpt-custom-algorithm/`（安装路径为 `<install_dir>/skills/`，源码路径为 `tools/tdgpt/skills/`）。将 AI 工具指向该 Skill 的 `SKILL.md`，可自动完成依赖检查、文件复制、Anode 重启和注册验证。

也可以手动部署：

1. 将适配代码复制到 `custom/ad/`（或对应算法类型的目录）。
2. 将模型文件复制到 `/usr/local/taos/taosanode/model/my-model/`。
3. 重启 taosanode，并执行 `UPDATE ALL ANODES`。
4. 执行 `SHOW ANODES FULL`，确认算法已出现在列表中。

## 通过 SQL 调用模型

```sql
SELECT _wstart, COUNT(*)
FROM foo
ANOMALY_WINDOW(val, 'algo=my_model');
```

如果 `set_params()` 读取额外参数，可在选项字符串中传入，例如 `algo=my_model,model=my-model`。

## 注意事项

- 该方式不支持热加载，部署后必须重启 Anode 才会生效。
- 内置算法随 TDgpt 发布，不能放入 `custom/` 目录覆盖。
- 需要独立虚拟环境或进程隔离的模型应使用动态模型接入方式，详见动态模型文档。
