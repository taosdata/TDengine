# Copyright (c) 2025 TAOS Data, Inc. <jhtao@taosdata.com>
#
# SPDX-License-Identifier: AGPL-3.0-or-later
#
# This program is free software: you can use, redistribute, and/or modify
# it under the terms of the GNU Affero General Public License, version 3
# or later ("AGPL"), as published by the Free Software Foundation.
#
# This program is distributed in the hope that it will be useful, but WITHOUT
# ANY WARRANTY; without even the implied warranty of MERCHANTABILITY or
# FITNESS FOR A PARTICULAR PURPOSE.
#
# You should have received a copy of the GNU Affero General Public License
# along with this program. If not, see <http://www.gnu.org/licenses/>.

"""load and return the available services"""

import copy
import importlib
import inspect
import json
import os
import stat
import sys
import threading
from collections import defaultdict
from pathlib import Path

from lib.base import (
    AbstractAnomalyDetectionService,
    AbstractClassificationService,
    AbstractClusteringService,
    AbstractCorrelationService,
    AbstractForecastService,
    AbstractImputationService,
    AbstractRegressionService,
    AbstractSeriesDiagnosisService,
)
from lib.conf import Configure
from lib.custom_algorithms import module_prefix
from lib.dynamic.wrapper import (
    DynamicAnomalyService,
    DynamicClassificationService,
    DynamicForecastService,
    DynamicRegressionService,
    DynamicSeriesDiagnosisService,
)
from lib.errors import NotFoundDynamicModelError
from lib.log import AppLogger
from lib.taosanalytics.algo.envelop.batch_algorithms import (
    DEFAULT_ALGO,
    discover_plugins,
)
from lib.taosanalytics.algo.envelop.batch_algorithms import (
    KIND as BATCH_KIND,
)
from lib.util import safely_remove_file

# Category directories under the custom algorithm root whose modules are
# imported and registered as services. The batch plugins live under BATCH_KIND
# and are discovered separately.
_CUSTOM_SERVICE_KINDS = ("ad", "fc", "classification", "regression")


class ServiceRegistry:
    """Singleton register for multiple anomaly detection algorithms and forecast algorithms"""

    _forecast_models = ["arima", "prophet", "deepar"]
    _anomaly_models = ["iforest", "svm", "ae1svm", "alad", "deep_svdd"]
    _regression_models = [
        "linear_regression",
        "lasso",
        "ridge",
        "elasticnet",
        "svr",
        "polynomial_regression",
        # `xgboost` (bare) belongs to the classification models: this list is
        # checked before it, so reusing the name here would route classifiers away.
        "xgboost_regression",
        "pls",
    ]
    _classification_models = [
        "logistic_regression",
        "decision_tree",
        "xgboost",
    ]
    _clustering_models = ["kmeans", "dbscan", "gmm"]
    _series_diagnosis_models = ["iforest_diagnosis", "svm_diagnosis"]

    _base_class_name = [
        AbstractAnomalyDetectionService.__name__,
        AbstractForecastService.__name__,
        AbstractImputationService.__name__,
        AbstractCorrelationService.__name__,
        AbstractRegressionService.__name__,
        AbstractClassificationService.__name__,
        AbstractClusteringService.__name__,
        AbstractSeriesDiagnosisService.__name__,
    ]

    def __init__(self):
        self.services = defaultdict()
        # Batch envelope plugins are kept out of `services` on purpose: `/list`
        # iterates that mapping and reads `service.type` before entering its
        # try block, so a member without the service interface would turn every
        # mnode poll into a 500.
        self.batch_services = {}
        self._loaded = False
        self._services_lock = threading.RLock()

    def get_batch_algo(self, name):
        """return the registered batch envelope plugin, or None"""
        return self.batch_services.get(name, None)

    def get_batch_algo_list(self):
        """return the descriptions of the registered batch envelope plugins"""
        return [plugin.describe() for plugin in self.batch_services.values()]

    def get_service(self, name):
        """get the required service"""
        with self._services_lock:
            self.sync_dynamic_services()
            return copy.copy(self.services.get(name, None))

    def sync_dynamic_services(self):
        """Synchronize dynamic services with the shared config directory."""
        with self._services_lock:
            dynamic_service_names = [
                name
                for name, service in self.services.items()
                if isinstance(
                    service,
                    (
                        DynamicForecastService,
                        DynamicAnomalyService,
                        DynamicRegressionService,
                        DynamicClassificationService,
                        DynamicSeriesDiagnosisService,
                    ),
                )
            ]

            for name in dynamic_service_names:
                service = self.services.get(name)
                if service is None:
                    continue

                config_file_path = getattr(service, "config_file_path", None)
                if config_file_path and not Path(config_file_path).exists():
                    del self.services[name]
                    AppLogger.info(
                        "remove dynamic model '%s' from memory because config file is gone",
                        name,
                    )

            dyn_dir = Path(Configure.get_instance().get_dynamic_model_directory())
            if not dyn_dir.exists() or not dyn_dir.is_dir():
                return

            # Support both old format (model_name.json in root) and new format (model_name/model_name.json)
            for item_path in dyn_dir.iterdir():
                if item_path.is_file() and item_path.suffix == ".json":
                    # Old format: direct json file in root directory
                    model_name = item_path.stem
                    if model_name in self.services:
                        continue

                    try:
                        self.register_service_from_file(str(item_path))
                    except Exception as e:
                        AppLogger.error(
                            "failed to sync dynamic model from file %s: %s, skipping",
                            str(item_path),
                            str(e),
                        )
                elif item_path.is_dir():
                    # New format: model_name subdirectory
                    model_name = item_path.name
                    if model_name in self.services:
                        continue

                    config_file_name = f"{model_name}.json"
                    config_path = item_path / config_file_name

                    if not config_path.exists():
                        AppLogger.debug(
                            "model subdirectory '%s' found but config file '%s' not found, skipping",
                            model_name,
                            config_file_name,
                        )
                        continue

                    try:
                        self.register_service_from_file(str(config_path))
                    except Exception as e:
                        AppLogger.error(
                            "failed to sync dynamic model from file %s: %s, skipping",
                            str(config_path),
                            str(e),
                        )

            # Check for orphaned pkl files (config deleted but pkl still exists)
            for item_path in dyn_dir.iterdir():
                if item_path.is_dir():
                    # New format: check pkl in subdirectory
                    model_name = item_path.name
                    config_file_name = f"{model_name}.json"
                    config_path = item_path / config_file_name

                    if not config_path.exists():
                        pkl_file_name = f"{model_name}.pkl"
                        pkl_path = item_path / pkl_file_name

                        if pkl_path.exists():
                            safely_remove_file(str(pkl_path), model_name, "orphaned pkl file")

                        # Remove empty directory after orphaned pkl is deleted
                        try:
                            if item_path.exists() and not any(item_path.iterdir()):
                                item_path.rmdir()
                                AppLogger.info(
                                    "removed empty orphaned directory '%s'",
                                    model_name,
                                )
                        except Exception as e:
                            AppLogger.debug(
                                "failed to remove empty directory '%s': %s",
                                model_name,
                                str(e),
                            )
                elif item_path.is_file() and item_path.suffix == ".pkl":
                    # Old format: check pkl in root directory
                    model_name = item_path.stem
                    config_path = dyn_dir / f"{model_name}.json"

                    if not config_path.exists():
                        safely_remove_file(str(item_path), model_name, "orphaned pkl file")

    def get_typed_services(self, type_str: str) -> list:
        """get specified type service"""
        all_items = []
        with self._services_lock:
            AppLogger.info(
                "Fetching services of type: %s, total: %d", type_str, len(self.services)
            )
            services_snapshot = list(self.services.items())

        for key, val in services_snapshot:
            if val.type == type_str:
                try:
                    one = {
                        "name": key,
                        "desc": val.get_desc(),
                        "params": val.get_params(),
                        "status": val.get_status(),
                        "builtins": val.is_builtins,
                    }
                    all_items.append(one)
                except AttributeError as e:
                    AppLogger.error(
                        "failed to get service: %s info, reason: %s", key, e
                    )

        return all_items

    def get_service_list(self):
        """return all available service info"""
        self.sync_dynamic_services()

        info = {
            "protocol": 1.0,
            "version": 0.1,
            "details": [
                self.get_forecast_algo_list(),
                self.get_anomaly_algo_list(),
                self.get_imputation_algo_list(),
                self.get_corr_algo_list(),
                self.get_regression_algo_list(),
                self.get_classification_algo_list(),
                self.get_clustering_algo_list(),
                self.get_series_diagnosis_algo_list(),
            ],
        }

        return info

    def get_anomaly_algo_list(self):
        """get all available service list"""
        return {
            "type": "anomaly-detection",
            "algo": self.get_typed_services("anomaly-detection"),
        }

    def get_imputation_algo_list(self):
        """get all available service list"""
        return {"type": "imputation", "algo": self.get_typed_services("imputation")}

    def get_forecast_algo_list(self):
        """get all available service list"""
        return {"type": "forecast", "algo": self.get_typed_services("forecast")}

    def get_corr_algo_list(self):
        return {"type": "correlation", "algo": self.get_typed_services("correlation")}

    def get_regression_algo_list(self):
        return {"type": "regression", "algo": self.get_typed_services("regression")}

    def get_classification_algo_list(self):
        return {
            "type": "classification",
            "algo": self.get_typed_services("classification"),
        }

    def get_clustering_algo_list(self):
        return {"type": "clustering", "algo": self.get_typed_services("clustering")}

    def get_series_diagnosis_algo_list(self):
        return {"type": "series_diagnosis", "algo": self.get_typed_services("series_diagnosis")}

    def register_service_from_file(self, config_file: str):
        """Load and register algorithms from a single json file.
        which is a algorithm parameter file that defines the algorithm name, description, parameters, and other metadata.

        config_file: a json format file that contains the algorithm definition,
        including the file path of the algorithm implementation and its metadata.

        """

        with self._services_lock:
            if not config_file.endswith(".json"):
                msg = f"not a json file: {config_file}"
                raise ValueError(msg)

            config_path = Path(config_file)
            # Derive model_name consistently as the single source of truth.
            # Strategy: use parent directory name when in a subdirectory (new format),
            # otherwise use config file stem (old format at root).
            # This ensures {model_name}/{model_name}.json always registers as model_name,
            # matching the orphaned cleanup logic which searches for {dirname}.pkl.
            parent_name = config_path.parent.name
            config_stem = config_path.stem

            # If parent and stem match, this is the new format (model/model.json) or old format (root/model.json)
            # If they don't match, this is either old root format (root/something.json) or
            # misnamed new format (model/different_name.json)
            # For robustness: prefer parent name if they differ AND parent is not a generic name
            if parent_name == config_stem:
                # Standard case: either model/model.json or root/model.json → use the name
                model_name = config_stem
            else:
                # Names differ: use parent directory as the source of truth (new format, any name)
                # This handles model/custom_name.json → register as "model", matching orphan cleanup
                model_name = parent_name

            AppLogger.info("loading algorithm/model from file: %s (model: %s)", config_file, model_name)

            with open(config_file, "r", encoding="utf-8") as f:
                file_content = f.read()
                try:
                    config = json.loads(file_content)
                except Exception as e:
                    msg = f"failed to load dynamic model configuration, file: {config_file}: {e}"
                    raise ValueError(msg) from e

            if not isinstance(config, dict):
                raise ValueError(
                    f"invalid config format in file: {config_file}, expected a JSON object"
                )

            if "algo" in config:
                algo_name = config["algo"]

                if algo_name.lower() in ServiceRegistry._forecast_models:
                    # only parameters model
                    # create a simple service object with the metadata, the actual implementation
                    # can be loaded later when execute.
                    serv = DynamicForecastService(
                        name=model_name,
                        desc=f"dynamic generated model training from {algo_name}",
                        algo=algo_name,
                        path=config_file,
                    )
                elif algo_name.lower() in ServiceRegistry._anomaly_models:
                    serv = DynamicAnomalyService(
                        name=model_name,
                        desc=f"dynamic generated anomaly detection from {algo_name}",
                        algo=algo_name,
                        path=config_file,
                    )
                elif algo_name.lower() in ServiceRegistry._regression_models:
                    serv = DynamicRegressionService(
                        name=model_name,
                        desc=f"dynamic generated regression from {algo_name}",
                        algo=algo_name,
                        path=config_file,
                    )
                elif algo_name.lower() in ServiceRegistry._classification_models:
                    serv = DynamicClassificationService(
                        name=model_name,
                        desc=f"dynamic generated classification from {algo_name}",
                        algo=algo_name,
                        path=config_file,
                    )
                elif algo_name.lower() in ServiceRegistry._series_diagnosis_models:
                    serv = DynamicSeriesDiagnosisService(
                        name=model_name,
                        desc=f"dynamic generated sequence diagnosis from {algo_name}",
                        algo=algo_name,
                        path=config_file,
                    )
                else:
                    msg = f"unsupported algorithm '{algo_name}' in dynamic model configuration file: {config_file}"
                    raise ValueError(msg)

                if model_name in self.services:
                    raise RuntimeError(
                        f"model with name '{model_name}' already exists, register failed"
                    )

                ServiceRegistry._register_service(self.services, model_name, serv)
                AppLogger.info(
                    "register dynamic model:'%s' from %s, total:%d",
                    model_name,
                    config_file,
                    len(self.services),
                )
            else:
                msg = "failed to register dynamic service, missing 'algo' field in "
                f"dynamic model configuration file: {config_file}"
                raise ValueError(msg)

    def unregister_dynamic_service(self, name: str):
        """unregister the dynamic service, e.g. when the model is deleted or updated."""
        with self._services_lock:
            if name in self.services:
                if self.services[name].is_builtins:
                    raise RuntimeError(
                        f"try to unregister built-in model:'{name}', operation not allowed"
                    )

                if not isinstance(
                    self.services[name],
                    (
                        DynamicForecastService,
                        DynamicAnomalyService,
                        DynamicRegressionService,
                        DynamicClassificationService,
                        DynamicSeriesDiagnosisService,
                    ),
                ):
                    raise RuntimeError(
                        f"try to unregister non-dynamic model:'{name}', operation not allowed"
                    )

                del self.services[name]
                AppLogger.info("unregister dynamic model:'%s'", name)
            else:
                raise NotFoundDynamicModelError(
                    f"try to unregister non-existing model:'{name}', operation failed"
                )

    @staticmethod
    def _register_service(container, name: str, service):
        """register service for all kinds"""
        if name in container:
            AppLogger.error("service with name '%s' already exists", name)
            raise RuntimeError(
                f"service with name '{name}' already exists, failed to register service"
            )

        container[name] = service

    def _register_services_in_dir(
        self, cur_directory, lib_prefix, sub_directory, required: bool = True
    ):
        """the implementation of load services"""
        service_directory = str(os.path.join(cur_directory, sub_directory))

        if not os.path.exists(service_directory):
            AppLogger.fatal(
                "service directory:%s does not exist, failed to load service",
                service_directory,
            )

            if required:
                # fail fast if try to register the built-in service to diagnose the bug.
                raise FileNotFoundError(
                    f"service directory:{service_directory} does not exist"
                )
            else:
                # ignore the failure and continue in case of registering custom models
                return

        all_files = sorted(os.listdir(service_directory))

        for item in all_files:
            if item in ("__init__.py", "__pycache__") or not item.endswith(".py"):
                continue

            full_path = os.path.join(service_directory, item)
            if os.path.isdir(full_path):
                continue

            # do load algorithm
            name = lib_prefix + item.split(".")[0]

            try:
                module = importlib.import_module(name)
            except Exception as e:
                AppLogger.error(
                    "failed to import module %s (%s): %s, skipping", name, full_path, str(e)
                )
                continue

            AppLogger.info("load algorithm:%s", name)

            for class_name, _ in inspect.getmembers(module, inspect.isclass):

                if class_name in ServiceRegistry._base_class_name or (
                    not class_name.startswith("_")
                ):
                    continue

                algo_cls = getattr(module, class_name)

                if algo_cls.__module__ != module.__name__:
                    AppLogger.warning(
                        "class %s in module %s is not defined in the module, skipping",
                        class_name,
                        name,
                    )
                    continue

                if algo_cls.__module__ != name:
                    AppLogger.warning(
                        "class %s in module %s is imported from another module %s, skipping",
                        class_name,
                        name,
                        algo_cls.__module__,
                    )
                    continue

                if algo_cls is not None:
                    version = sys.version_info

                    # ignore the shesd for python 3.12 version due to the pandas version compatibility issue
                    if (version.major, version.minor) == (
                        3,
                        12,
                    ) and class_name == "_SHESDService":
                        AppLogger.info(
                            "%s not loaded due to Pandas compatibility problem on Python 3.12",
                            class_name,
                        )
                        continue

                    try:
                        obj = algo_cls()
                        ServiceRegistry._register_service(
                            self.services, algo_cls.name, obj
                        )
                    except Exception as e:
                        AppLogger.error(
                            "failed to register service:%s from %s: %s, skipping",
                            class_name,
                            full_path,
                            str(e),
                        )
                        continue

    def load_custom_services(self):
        """Discover persistent ad/fc/classification/regression/batch plugins.

        The directories are read in place; none of them is added to sys.path.
        """
        config = Configure.get_instance()
        root = Path(config.get_custom_algo_directory())
        explicit = bool(os.environ.get("TDGPT_CUSTOM_ALGO_DIR")) or (
            config.custom_algo_explicit
        )
        if not root.exists():
            if explicit:
                raise FileNotFoundError(f"custom algorithm directory does not exist: {root}")
            return
        if not root.is_dir() or not os.access(root, os.R_OK | os.X_OK):
            raise OSError(f"custom algorithm directory is not readable: {root}")
        self._warn_if_world_writable(root)
        try:
            prefix = module_prefix(root)
        except Exception as exc:
            AppLogger.error("failed to initialize custom algorithm package %s: %s, skipping", root, exc)
            return
        for kind in _CUSTOM_SERVICE_KINDS:
            directory = root / kind
            if directory.exists():
                self._register_services_in_dir(str(root), f"{prefix}.{kind}.", kind, True)

        self.load_custom_batch_services(root, prefix)

    @staticmethod
    def _warn_if_world_writable(root):
        """Flag writable directories whose files this service imports and runs.

        The scan reads user code from ``<root>/ad``, ``<root>/fc``,
        ``<root>/classification``, ``<root>/regression`` and ``<root>/batch``,
        so a root that is not writable below it does not clear them: any one of
        them being writable lets another user replace a file that then runs as
        this service. The root itself is checked too, because whoever can write
        there can replace one of those directories.

        The check is advisory. Refusing to start here would strand deployments
        whose directory mode predates this rule, while the log entry keeps the
        exposure visible.

        Windows is skipped: CPython synthesises a fixed ``st_mode`` (0o40777) for
        directories there, independent of the real ACLs, so the check would
        report every installation on every start.
        """
        if os.name == "nt":
            return

        root = Path(root)
        directories = [root]
        directories.extend(root / kind for kind in _CUSTOM_SERVICE_KINDS)
        directories.append(root / BATCH_KIND)

        for directory in directories:
            try:
                mode = directory.stat().st_mode
            except OSError as exc:
                AppLogger.debug(
                    "unable to stat custom algorithm directory %s: %s", directory, exc
                )
                continue
            if mode & stat.S_IWOTH:
                AppLogger.warning(
                    "custom algorithm directory %s is world-writable; user code is "
                    "imported and executed from it, restrict ownership to the "
                    "service user (0750 is sufficient)",
                    directory,
                )

    def load_custom_batch_services(self, root, prefix):
        """Discover batch envelope plugins under ``<custom_algo_dir>/batch``."""
        directory = Path(root) / BATCH_KIND
        if not directory.is_dir():
            AppLogger.debug(
                "batch algorithm directory '%s' does not exist, skipping", directory
            )
            return
        try:
            plugins = discover_plugins(directory, prefix, reserved=(DEFAULT_ALGO,))
        except Exception as exc:
            AppLogger.error(
                "failed to load batch algorithms from %s: %s, skipping", directory, exc
            )
            return

        with self._services_lock:
            self.batch_services.update(plugins)

        AppLogger.info(
            "loaded %d custom batch algorithm(s) from %s: %s",
            len(plugins),
            directory,
            ", ".join(sorted(plugins)) or "none",
        )

    def load_all_services(self) -> None:
        """register all algorithms/models in the specified directory"""
        if self._loaded:
            AppLogger.warning(
                "already register all service abort from the register all procedure"
            )
            return

        # start to load all services
        current_directory = os.path.dirname(os.path.abspath(__file__))

        self._register_services_in_dir(
            current_directory, "lib.taosanalytics.algo.ad.", "taosanalytics/algo/ad/", True
        )
        self._register_services_in_dir(
            current_directory, "lib.taosanalytics.algo.fc.", "taosanalytics/algo/fc/", True
        )
        self._register_services_in_dir(
            current_directory, "lib.taosanalytics.algo.imputat.", "taosanalytics/algo/imputat/", True
        )
        self._register_services_in_dir(
            current_directory, "lib.taosanalytics.algo.correl.", "taosanalytics/algo/correl/", True
        )

        self._register_services_in_dir(
            current_directory, "lib.taosanalytics.algo.cluster.", "taosanalytics/algo/cluster/", True
        )

        self._register_services_in_dir(
            current_directory, "lib.taosanalytics.algo.diagnosis.", "taosanalytics/algo/diagnosis/", True
        )

        # load user defined ML model-driven script.
        AppLogger.info("start to load custom defined models")

        self.load_custom_services()

        AppLogger.info("start to load custom defined models from config files")

        dyn_dir = Configure.get_instance().get_dynamic_model_directory()

        if Path(dyn_dir).exists() and os.path.isdir(dyn_dir):
            dyn_dir_path = Path(dyn_dir)
            # Support both old format (root json) and new format (subdir/model_name.json)
            for item_path in dyn_dir_path.iterdir():
                if item_path.is_file() and item_path.suffix == ".json":
                    # Old format: direct json file in root directory
                    try:
                        self.register_service_from_file(str(item_path))
                    except Exception as e:
                        AppLogger.error(
                            "failed to register dynamic model from file %s: %s, skipping",
                            item_path.name,
                            str(e),
                        )
                elif item_path.is_dir():
                    # New format: model_name subdirectory
                    model_name = item_path.name
                    config_file_name = f"{model_name}.json"
                    config_path = item_path / config_file_name

                    if config_path.exists():
                        try:
                            self.register_service_from_file(str(config_path))
                        except Exception as e:
                            AppLogger.error(
                                "failed to register dynamic model from file %s: %s, skipping",
                                config_file_name,
                                str(e),
                            )
        else:
            AppLogger.debug(
                "dynamic model directory '%s' does not exist or is not a directory, "
                "skipping loading dynamic models from config files",
                dyn_dir,
            )

        # mark the register procedure.
        self._loaded = True


loader: ServiceRegistry = ServiceRegistry()
