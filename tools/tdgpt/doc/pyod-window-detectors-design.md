# Design spec: deploying tdmodel PyOD detectors (ae1svm, alad, deep_svdd) to TDgpt

Status: implemented on branch `feat/tdgpt-pyod-window-detectors`, not yet merged. Decisions recorded in section 10 are final unless marked open.

## 1. Goal and scope

A model trained in tdmodel with `ae1svm`, `alad` or `deep_svdd` can be deployed to a TDgpt node and used through the existing `/anomaly-detection` path.

The work has two parts:

- **TDgpt** (sections 3, 5 to 8): register the three algorithms and add a window-scoring detector.
- **Producer contract** (section 4): the deploy request must carry a pickle that uses public PyOD class paths and an ALAD model that scores deterministically. tdmodel implements this in its own change. TDgpt only states the requirement and rejects anything that does not meet it.

Out of scope: training, threshold calibration, and any PyOD algorithm other than these three.

### 1.1 Independence from tdmodel

TDgpt and tdmodel can run on different servers, and TDgpt must not depend on tdmodel in any way:

- TDgpt never imports, installs or ships tdmodel code. Nothing in this design requires a tdmodel package, repository checkout or network call to tdmodel at runtime, in tests or at build time.
- The only coupling is the deploy request: an HTTP multipart message with a JSON config and a pickle. Section 2.1 and section 4 state that contract in full, so TDgpt is implemented and reviewed against this document, not against tdmodel's source.
- TDgpt contains no tdmodel module names. The pickle refers only to classes from the public `pyod` and `torch` packages.

## 2. Background

### 2.1 What the deploy request carries

`model_binary`: a joblib pickle of `{"model": <detector>, "pipeline": <dict>}`.

Config fields: `algo`, `window_size`, `stride`, `feature_columns`, `contamination`, `threshold`, `score_basis` (`"outlier_score"`), `thresholds`, `score_stats`. There is no `best_params` and no `mode`; these detectors always score windows.

`pipeline` keys: `feature_columns`, `scaler_type`, `missing_strategy`, `max_missing_ratio`, `fill_values` (keyed by column name), `center`, `scale`.

Detector class paths inside the pickle must be the public `pyod.models.*` paths (section 4.1).

### 2.2 What TDgpt does today

`do_deploy_dynamic_model` in `lib/taosanalytics/handlers/model_mgmt.py`:

1. Save the files and validate the pickle with `joblib.load` (`_save_pkl_model`).
2. Register the service with `loader.register_service_from_file`.

For these three algorithms, step 2 fails today: `register_service_from_file` raises `unsupported algorithm '<algo>'` because the name is not in `ServiceRegistry._anomaly_models`. The handler removes the model directory and answers HTTP 400. So deploying these models has never worked.

### 2.3 Environment

| Package | Full venv (`requirements_ess.txt`) | Full Docker image (`DockerfileTDgpt.base`) | Lite (`requirements_docker.txt`, `DockerfileTDgpt.lite.base`) | Windows (`requirements_windows_core.txt`) |
| --- | --- | --- | --- | --- |
| `pyod` | 2.0.5 | 2.0.5 | 2.0.5 | 2.0.5 |
| `torch` today | 2.4.1 (+cpu on x86_64) | 2.3.1+cpu on amd64, unpinned on arm64, installed before the requirements file | none | 2.3.1+cpu |
| `torch` after this change | 2.4.1 (unchanged) | 2.4.1 on both architectures | none | 2.4.1+cpu |
| Python | per venv | 3.10 | 3.12 | per venv |

The Docker Full image already contains torch, so these models need no new package there, only the pin change in section 6. Lite has no torch.

## 3. Changes in TDgpt

| Area | File | Change |
| --- | --- | --- |
| Upload validation | `lib/taosanalytics/handlers/model_mgmt.py` (`joblib.load` in `_save_pkl_model`) | Check `torch` and `pyod` availability and the versions before loading. After loading, apply the same rules a request applies (`validate_deploy`, section 5.2), so a model that cannot be scored is refused at deploy. Turn a `ModuleNotFoundError` into a clear 400 (section 7) |
| Registration | `lib/service_registry.py` | Add `ae1svm`, `alad`, `deep_svdd` to `_anomaly_models` |
| Dispatch | `lib/dynamic/wrapper/anomaly.py` (`_DETECTOR_CLASSES`) | Register three detector classes |
| Detector | `lib/dynamic/algo/detector.py` | Add `PyODWindowDetector(BaseModelAnomalyDetector)` and three subclasses that set `target_algo` |
| Support code | `lib/dynamic/pyod_support.py` (new) | Deploy-time checks, preprocessing, windows, scoring and the model cache. `torch` and `pyod` are imported lazily, so the module loads on editions without them |
| Image sanity check | `packaging/docker/DockerfileTDgpt.base` | Extend the `pyod` import check with `ae1svm`, `alad` and `deep_svdd` |
| Torch pin | `packaging/docker/DockerfileTDgpt.base`, `requirements_windows_core.txt` | Bump to 2.4.1 (section 6) |

There is no pickle shim and no `sys.modules` aliasing.

## 4. Producer contract

### 4.1 Public class paths

The pickle must reference the detector as `pyod.models.ae1svm.AE1SVM`, `pyod.models.alad.ALAD` or `pyod.models.deep_svdd.DeepSVDD`, and any other PyOD helper class by its `pyod.*` path. TDgpt has no knowledge of any other path. A pickle that refers to an unknown module is rejected with the message in section 7.

Why this contract: TDgpt then carries no table of producer-private module names, and a rename on the producer side cannot break deployment.

Verified on a scratch prototype: an ALAD pickle written under `pyod.models.alad` loaded in a Python process that had no `lib` package, using only upstream `pyod 2.0.5` and `torch 2.4.1+cpu`, and returned the same scores as before the dump. The pickle held no other PyOD module path. The same check is still needed for `ae1svm` and `deep_svdd`.

### 4.2 Deterministic ALAD scoring

`ALAD.decision_function` does not call `eval()`, so dropout (default 0.2) stays active when it scores and two calls on the same input return different scores. The threshold recorded at training was calibrated the same way.

The producer must therefore:

- put `enc`, `dec`, `disc_xx`, `disc_zz` and `disc_xz` in eval mode before it computes the training scores and the threshold, and keep that state in the pickle;
- retrain existing ALAD models, because their recorded thresholds were calibrated with dropout active.

Verified on the same prototype: before `eval()`, two calls returned different scores. After `eval()` on those five modules, repeated calls were identical, and the eval state survived the pickle round trip. `AE1SVM` and `DeepSVDD` already call `eval()` and need no change.

TDgpt does not rely on this alone: section 5 step 6 sets eval mode on every `torch.nn.Module` attribute of the model before scoring.

### 4.3 Engine versions

The deploy config carries a new field `engine_versions`, for example `{"pyod": "2.0.5", "torch": "2.4.1"}`. The producer fills it from the packages that wrote the pickle. The field name and shape are proposed here and are part of the contract once the producer implements them.

TDgpt compares it with its installed packages before it loads the pickle:

- `pyod` must match exactly.
- `torch` must match on major and minor version. A patch difference and a `+cpu` suffix are ignored.
- A missing `engine_versions` field, or a missing key inside it, is rejected. A silent fallback would hide a producer that does not send the field.

A mismatch returns the 400 in section 7 and names both versions. TDgpt has no hard-coded pyod version.

The check runs again every time the detector builds its model, not only at deploy. A node can be upgraded after a model was deployed, and the model must not be served against different library versions without notice. Installed versions are read once per process, so the repeat check costs little. Upgrading a package needs a restart anyway.

## 5. Detector behavior

`PyODWindowDetector._predict`:

1. Read `window_size`, `stride`, `feature_columns` and `threshold` from the config, and `pipeline` from the pickle. Fail with a clear error if `threshold` is missing: a model without a recorded threshold cannot be scored.
2. Require `len(input_data_lists) == len(feature_columns)`. TDgpt columns are positional and map to `feature_columns` by order. Require `pipeline["feature_columns"]` to equal the config's `feature_columns`, in the same order. `center`, `scale` and `fill_values` belong to the columns the pipeline was fitted on, so a different order or name would shift the scores silently.
3. Preprocess the column matrix with the state in `pipeline`, which the producer fitted on training data:
   - if a column's missing ratio exceeds `max_missing_ratio`, raise `ValueError`;
   - apply `missing_strategy`: `median` fills nulls from `fill_values` (keyed by column name), `ffill` fills forward then backward then with 0, `error` raises on any null;
   - when `scaler_type` is not `none`, scale with `(x - center) / scale`.

   This must match the producer exactly; a mismatch silently shifts scores relative to the threshold.
4. Do not reuse `ModelLoader.apply_pipeline_preprocessing`. It looks up `fill_values` by integer column index, so name-keyed values would never apply, and it divides by `scale + 1e-8`, which does not match the recorded state.
5. Build windows from the preprocessed matrix in float32: for each start `0, stride, 2*stride, ...` with `start + window_size <= n`, take the `(window_size, n_cols)` slice and flatten it row-major (time first, columns interleaved) to a row of length `window_size * n_cols`. Append a final window starting at `n - window_size` if the stride grid did not end there. This row layout is the model's input contract and differs from the per-column concatenation used by `IsolationForestModelDetector`.
6. Set eval mode on every `torch.nn.Module` found in the model's attributes (`for v in vars(model).values()`), then call `model.decision_function(X)` under `torch.no_grad()`. A window is anomalous when `score > threshold` (strict; the score basis is `outlier_score`).
7. Map windows to points with the covering-window rule: a point is `-1` if any covering window is anomalous, otherwise `valid_code`. This is the rule the other TDgpt detectors use. If `n < window_size`, return all `valid_code` and log a warning.

### 5.2 One set of rules at deploy and at request time

`pyod_support.window_params`, `check_pipeline` and `read_artifact` are the only definitions of what makes a model scorable. The deploy handler calls them through `validate_deploy`, and the detector calls them per request, so the two cannot drift apart. They check:

- `window_size` and `stride` are positive integers, and `feature_columns` is a non-empty list of unique names;
- `threshold` is a finite number;
- the pickle is a dict with a `model` that has `decision_function`, which is stricter than the generic `predict` check used for other algorithms;
- the pipeline's `feature_columns` match the config, `missing_strategy` is known, and `center` and `scale` have one value per column.

### 5.1 Model cache

Loading a pickle that holds torch modules costs more than the scoring of a short request, so the detector caches the loaded model.

- Key: the absolute pickle path, its modification time and its size. A redeploy writes a new file or changes either value, so it misses the cache without extra signalling.
- Value: the model after step 6's eval-mode call, and the parsed `pipeline`.
- Unregistering a model removes its entry in the worker that handled the request. Other workers drop theirs when the pickle's key changes or the bound evicts it.
- A small bounded LRU. The size is read from the environment variable `TDGPT_PYOD_MODEL_CACHE_SIZE` and defaults to 8. All access takes a lock, because the registry serves requests from several threads.
- Scoring under `torch.no_grad()` does not change the model, so one cached instance can serve concurrent requests. Add a test that scores one cached ALAD instance from several threads and compares the results.

## 6. Dependencies and editions

- The three models need `torch` and `pyod==2.0.5`.
- **Full venv and Full Docker image:** both contain torch and pyod. No new dependency.
- **Torch pin 2.4.1.** The producer trains with torch 2.4.1, so TDgpt moves to the same version instead of relying on cross-version pickle loading. Changes:
  - `packaging/docker/DockerfileTDgpt.base`, main builder (line 23): `torch==2.3.1+cpu` becomes `torch==2.4.1+cpu` on amd64. The arm64 branch installs an unpinned `torch`, so change it to `torch==2.4.1`.
  - `packaging/docker/DockerfileTDgpt.base`, Moirai venv (line 82): it carries the same 2.3.1 pin on amd64, and its arm64 branch already uses 2.4.1. Move amd64 to 2.4.1 so the image has one torch version. `uni2ts` accepts 2.4.1 (`requirements_tsfm.txt` already pins it).
  - `requirements_windows_core.txt`: `torch==2.3.1+cpu` becomes `torch==2.4.1+cpu`.
  - The Full venv (`requirements_ess.txt`) already pins 2.4.1.
  - `DockerfileTDgpt.base` also gains an import check for `AE1SVM`, `ALAD` and `DeepSVDD`, next to the existing PyOD check.
  - This change does not edit `DockerfileTDgpt`. That file builds the final image from `tdengine/tdgpt-env-${ARCH}:${TDGPT_ENV_VERSION}`, and the environment image is built from `DockerfileTDgpt.base`. Whoever publishes the new environment image must then raise `TDGPT_ENV_VERSION`, because rebuilding only the program layer keeps torch 2.3.1. The Windows venv is rebuilt the same way.
  - The git history shows the torch pin was changed before for security scan findings (`0464e4ed5b7`, `b055c8d5ce8`). Check the current scan results for 2.4.1 before merging.
- **Lite:** `requirements_docker.txt` and `DockerfileTDgpt.lite.base` install no torch. Lite does not support these models. Deploying one returns the 400 in section 7. Adding torch to Lite is a large size increase and is not part of this change.
- TDgpt keeps numba and llvmlite for its own PyOD statistical detectors, so the install-size saving from the tdmodel change does not apply here.

## 7. Errors

| Condition | Result |
| --- | --- |
| `torch` or `pyod` missing | Deploy returns 400 with the reason |
| `engine_versions` missing, or its `pyod` or `torch` version differs from the installed one (section 4.3) | Deploy returns 400 naming both versions |
| Algorithm not supported in this edition (Lite) | Deploy returns 400 naming the edition |
| Pickle refers to a module that is not `pyod.*` or `torch.*` (for example a producer-private path) | Deploy returns 400: "model pickle uses non-public class paths; the producer must write `pyod.models.*` paths" |
| Pickle loads but is not a PyOD detector, or the config or pipeline fails the rules in section 5.2 | Deploy returns 400 `Invalid model pkl file` with the reason |
| Node libraries changed after deploy so `engine_versions` no longer match | Detection raises the version mismatch error (section 4.3) |
| Column count differs from `feature_columns` | `ValueError` at detect time |

## 8. Tests

- **Golden fixtures** for each algorithm: a small pickle, config, input series and expected flags. Build them with upstream `pyod 2.0.5` directly, with fixed seeds, in a script that lives in the TDgpt repository. They need no producer code at all. ALAD fixtures are built in eval mode. Commit the files with a short README that records the torch and pyod versions used. The test loads them and compares flags exactly.
- **Rejection fixture:** a pickle that refers to a non-public module path returns the 400 in section 7.
- Deploy-time rules (section 5.2): each bad `window_size`, `stride`, `feature_columns` and `threshold` value, a pipeline fitted on other or reordered columns, a pickle with only `predict`, and a pickle without a `model` key all return 400 at deploy.
- A model deployed under one library version and used under another raises the mismatch error.
- Multi-column order, NaN handling for each `missing_strategy`, `n < window_size`, and the tail window.
- ALAD scored twice on the same input returns identical flags, including when the fixture was saved in train mode (step 6 enforces eval).
- `engine_versions`: matching, missing, pyod mismatch, torch minor mismatch, and a torch patch or `+cpu` difference that is accepted.
- Model cache: second request does not reload, a redeploy (new mtime) does, unregister evicts, the LRU bound holds, and one cached ALAD instance scored from several threads gives identical results.
- Deploy, register, detect and unregister through the HTTP handlers.
- Lite: deploying one of the three algorithms returns the edition error.

## 9. Rollout

- The producer contract (section 4) and the TDgpt change are independent in code and must both be in place before the feature works end to end.
- Until the producer writes public class paths, deploying one of these models returns the section 7 error about non-public paths. Deploy never worked, so nothing regresses.
- `ver-1.0.18` of the producer already contains these detectors, and its pickles reference `pyod.models.*`. The producer does not read that format after it vendors PyOD, so models trained on 1.0.18 must be retrained. This does not affect TDgpt: deploy never worked for these models, and a retrained model is sent with public class paths and `engine_versions`.
- ALAD models trained on 1.0.18 have a threshold calibrated with dropout active (section 4.2). Retraining after the eval-mode fix replaces it. TDgpt sets eval mode before scoring, so a model that was not retrained scores deterministically, but its threshold is still the old one.
- The torch pin bump (section 6) needs a rebuilt Docker environment image, a raised `TDGPT_ENV_VERSION` and a rebuilt Windows venv before the feature works there. Until then a node still on torch 2.3.1 rejects models trained with 2.4.1 through the `engine_versions` check.
- Add the three algorithms and the edition note to the TDgpt docs.

## 10. Decisions

Decided:

1. **ALAD scoring:** fixed on the producer side by putting the modules in eval mode and retraining (section 4.2). TDgpt also sets eval mode before scoring.
2. **Docker image:** the Full image has torch, so it supports these models. Lite does not.
3. **Class paths:** the producer writes public `pyod.models.*` paths at deploy time, so TDgpt has no shim and no knowledge of producer module names (section 4.1).

4. **Point-flag convention:** the covering-window rule (section 5 step 7). It matches the other TDgpt detectors. The producer's own score service anchors each window on its last row, so point flags can differ slightly between the two.
5. **Version contract:** the producer adds `engine_versions` to the deploy config and TDgpt checks it (section 4.3). TDgpt hard-codes no version.
6. **Model cache:** cache the loaded model by pickle path, modification time and size (section 5.1).
7. **Tail window:** keep it (section 5 step 5), so the last points are covered when `stride > 1`. A tail window is a window the model never saw in that position, so it can raise one extra flag near the end of a request.
8. **Torch pin:** bump Docker and Windows to 2.4.1 to match the producer (section 6).

Open:

9. **Name and shape of `engine_versions`.** Section 4.3 proposes a JSON object keyed by package name. Confirm it with the producer before either side implements it.
10. **Torch scan results.** Confirm that 2.4.1 passes the current security scan before the pin bump merges (section 6).
