---
title: Add Machine Learning Models to TDgpt
sidebar_label: Add Machine Learning Models to TDgpt
---

Machine and deep learning models generally require a sufficiently large training dataset to achieve good prediction performance. The training process consumes time and computational resources and often requires regular retraining and model updates based on new input data. TDgpt has built-in support for the PyTorch and Keras machine learning libraries, allowing any model developed with Torch or Keras to be seamlessly integrated and executed within the TDgpt framework.

This document describes how to add a trained machine or deep learning model to TDgpt as a custom algorithm.

## Overview

Custom algorithms are deployed to the Anode's `custom_algo_dir` directory, which defaults to `/var/lib/taos/taosanode/custom`. Each algorithm type has its own subdirectory:

| Type | Directory | Base class |
| --- | --- | --- |
| Anomaly detection | `custom/ad/` | `AbstractAnomalyDetectionService` |
| Forecast | `custom/fc/` | `AbstractForecastService` |
| Classification | `custom/classification/` | `AbstractClassificationService` |
| Regression | `custom/regression/` | `AbstractRegressionService` |

## Prepare the Model Files

Save your trained model files to the Anode's model directory, `/usr/local/taos/taosanode/model/` by default. Create a subdirectory for each model to keep files organized:

```bash
/usr/local/taos/taosanode/model/
└── my-model/
    ├── my-model.keras      # or .pt / .pkl / any format your loader accepts
    └── my-model.info       # optional: normalization stats, thresholds, etc.
```

## Write an Adapter

Create a Python file that subclasses the appropriate TDgpt base class. Place it in the corresponding subdirectory under `custom/`. The following skeleton shows the required interface for an anomaly detection model:

```python
import os
import joblib
import numpy as np
from lib.base import AbstractAnomalyDetectionService
from lib.conf import Configure
from lib.errors import failed_load_model_except
from lib.taosanalytics.model_cache import ModelFileManager

class _MyModelDetectionService(AbstractAnomalyDetectionService):
    name = "my_model"   # the name that appears in SHOW ANODES FULL
    desc  = "my anomaly detection model"

    def __init__(self):
        super().__init__()
        self.model = None
        # Register the model file with the cache manager so it is loaded once
        # and reused across requests.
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
        # Run inference and return a list: 1 = normal, -1 = anomaly
        raise NotImplementedError("implement inference here")

    def set_params(self, params):
        info = ModelFileManager.get_instance().get_model(self.name)
        self.model = info["model"]

    def get_params(self):
        return {}

    @classmethod
    def do_load_model(cls, path):
        # Return (model_info_dict, creation_time_str).  ModelFileManager
        # stores the dict verbatim; set_params() retrieves it via
        # get_model() and reads info["model"] to get the loaded object.
        raise NotImplementedError("implement model loading here")
```

For forecast, classification, or regression models, subclass `AbstractForecastService`, `AbstractClassificationService`, or `AbstractRegressionService` respectively, and implement the corresponding `execute()` signature.

## Deploy with the AI Skill

TDgpt ships an AI skill at `skills/tdgpt-custom-algorithm/` (installed to `<install_dir>/skills/`, source at `tools/tdgpt/skills/`). Point your AI tool at that skill's `SKILL.md` to have it check dependencies, copy files, restart the Anode, and verify registration automatically.

Alternatively, deploy manually:

1. Copy the adapter file to `custom/ad/` (or the directory for your algorithm type).
2. Copy model files to `/usr/local/taos/taosanode/model/my-model/`.
3. Restart taosanode and run `UPDATE ALL ANODES`.
4. Run `SHOW ANODES FULL` to confirm the algorithm appears in the list.

## Use the Model in SQL

```sql
SELECT _wstart, COUNT(*)
FROM foo
ANOMALY_WINDOW(val, 'algo=my_model');
```

Pass any extra parameters your `set_params()` reads through the options string, for example `algo=my_model,model=my-model`.

## Notes

- There is no hot reload. The Anode must be restarted before a newly deployed adapter takes effect.
- Built-in algorithms ship with TDgpt and cannot be overridden by placing files under `custom/`.
- Models that need their own virtual environment or process isolation use the dynamic model path; see the dynamic model documentation for details.
