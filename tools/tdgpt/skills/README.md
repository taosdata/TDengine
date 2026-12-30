# TDgpt AI Skills

This directory contains agent skills published with TDgpt. Point an AI agent at a
skill's `SKILL.md` and it performs the task end to end with the scripts and
templates that ship next to it.

| Skill | Description |
| --- | --- |
| [tdgpt-custom-algorithm](tdgpt-custom-algorithm/SKILL.md) | Deploy user-defined anomaly detection (`ad`), forecast (`fc`), classification, regression and batch envelope (`batch`) algorithms to a TDgpt Anode. Generates an Adapter when the user model does not follow the TDgpt class hierarchy. |

## Layout

```text
skills/
├── README.md
└── tdgpt-custom-algorithm/
    ├── SKILL.md
    ├── scripts/deploy_custom_algorithm.py
    └── templates/
        ├── adapter_ad_template.py
        ├── adapter_fc_template.py
        ├── adapter_classification_template.py
        ├── adapter_regression_template.py
        ├── adapter_batch_template.py
        ├── anomaly_ad_template.py
        ├── forecast_template.py
        ├── classification_template.py
        ├── regression_template.py
        └── batch_env_template.py
```

## Where algorithms land

The deploy script writes into the Anode's `custom_algo_dir`, `<data_dir>/custom`
by default (`/var/lib/taos/taosanode/custom` for a native Linux installation).
Each algorithm type has its own subdirectory and registration contract:

| Type | Directory | Registration contract |
| --- | --- | --- |
| `ad` anomaly detection | `custom/ad/` | `AbstractAnomalyDetectionService`, `execute()` returns flags |
| `fc` forecast | `custom/fc/` | `AbstractForecastService`, `execute()` returns a result dict |
| `classification` | `custom/classification/` | `AbstractClassificationService`, `execute()` returns labels |
| `regression` | `custom/regression/` | `AbstractRegressionService`, `execute()` returns values |
| `batch` envelope | `custom/batch/` | class `_X` with `build(ts, values, windows, params)` |

Imputation, correlation, clustering and series diagnosis have no user extension
directory. Dynamically loaded models and models that run in their own virtual
environment follow separate paths.

## Using a skill

Each skill is self-contained: the agent reads `SKILL.md`, then calls the scripts
under `scripts/` and copies files from `templates/`. `scripts/deploy_custom_algorithm.py`
uses only the Python standard library and never installs packages without the
user's explicit confirmation (`--install-missing` also requires `--yes`).

```bash
python3 scripts/deploy_custom_algorithm.py \
  --tdgpt-url http://192.168.1.20:6035 \
  --model-name my_ad \
  --algorithm-type ad \
  --script ./my_ad.py \
  --deploy-mode remote --ssh root@192.168.1.20 \
  --check
```

Useful flags: `--check` (preflight only), `--dry-run` (resolve and validate,
write nothing), `--verify-only` (rerun registration and call checks), `--asset`
(ship weights or configuration files next to the entry), `--custom-dir` /
`--config` / `--venv-python` (override target paths), `--allow-ephemeral` (write
into an unmounted container path).

## Requirements

- `ad` / `fc` / `classification` / `regression` / `batch` user algorithms are supported.
- Execution host: Linux/macOS. The deployment script relies on a POSIX shell
  (`sh`, `chmod`, `sha256sum`, `base64`). Windows native and local Docker
  deployments are rejected; a Windows host can only use
  `--deploy-mode remote` against a Linux target.
- Target TDgpt main venv is detected automatically or supplied with
  `--venv-python`.
- Docker deployments must use a persistent bind mount or named volume for
  `custom_algo_dir`; the script refuses to write into an unmounted container
  path unless `--allow-ephemeral` is set.
- Restarting is not implicit: `--restart` defaults to `none`, which only prints
  the command to run.

## Related documentation

- 中文：[使用 AI 部署用户算法](../../../docs/zh/09-ai-and-advanced-analytics/01-tdgpt/06-dev/04-ai.md)
- English: [Deploy Algorithms with AI](../../../docs/en/09-ai-and-advanced-analytics/01-tdgpt/06-dev/04-ai.md)
