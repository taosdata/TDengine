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

"""utility methods to helper query processing"""

import argparse
import math
import os
import re
import shutil
from pathlib import Path

from lib.errors import white_noise_error_msg
from lib.log import AppLogger

SINGLE_COLUMN_ERROR_MSG = "only one column provided, more columns are expected"


def to_float(value, name, expected="a number"):
    """Return ``value`` as a finite float, or raise one consistent ValueError.

    Parameters arrive as JSON payload fields, as text parsed by
    ``parse_options`` or as values read from the configuration file, so every
    caller needs the same TypeError/ValueError handling. ``expected`` keeps
    keyword parameters readable in the message, for example
    ``to_float(raw, "parameter 'gamma'", "'scale' or 'auto'")``.

    NaN and +/-Inf are rejected here: callers range-check the result with a
    comparison, and every comparison against NaN is False, so a non-finite
    value would pass those bounds silently.

    Booleans are rejected for the same reason as in to_int(): they are ints in
    Python, so ``float(True)`` would quietly turn a stray flag into ``1.0``.
    """
    if isinstance(value, bool):
        raise ValueError(f"{name} must be {expected}, got bool")
    try:
        result = float(value)
    except (TypeError, ValueError, OverflowError):
        # OverflowError covers an int too wide for float, such as ``2 ** 1024``,
        # which JSON can carry because Python integers are unbounded.
        raise ValueError("%s must be %s, got: %r" % (name, expected, value))
    if not math.isfinite(result):
        raise ValueError("%s must be %s, got: %r" % (name, expected, value))
    return result


def to_int(value, name, expected="an integer"):
    """Return ``value`` as an integer, or raise one consistent ValueError.

    Rejects booleans (which are technically ints in Python) and OverflowError
    from excessively large numbers. Mirrors to_float() for consistency.
    """
    if isinstance(value, bool):
        raise ValueError(f"{name} must be {expected}, got bool")
    try:
        return int(value)
    except (ValueError, TypeError, OverflowError):
        raise ValueError(f"{name} must be {expected}, got: {value!r}")


def get_algo(json_obj, default):
    """get and normalize the algorithm name from a request"""
    algo = json_obj.get("algo", default)
    if not isinstance(algo, str):
        raise ValueError('\"algo\" must be a string')
    return algo.lower()


def validate_columns(payload):
    """return the row count of column-oriented data, rejecting ragged columns"""
    if not isinstance(payload, list):
        raise ValueError("invalid data format: data must be a list of columns")

    for column in payload:
        # A JSON object also has a length, so testing ``len`` alone accepts it
        # and the caller's transpose then fails while indexing by row number.
        if not isinstance(column, (list, tuple)):
            raise ValueError("invalid data format: data must be a list of columns")

    lengths = {len(column) for column in payload}
    if len(lengths) != 1:
        raise ValueError(
            "data inconsistent, number of rows in different columns are not identical"
        )
    return lengths.pop()


def normalize_json_values(values):
    """convert numpy scalars so the response stays JSON serializable"""
    return [value.item() if hasattr(value, "item") else value for value in values]


def validate_pay_load(json_obj, check_rows=True):
    """validate the input payload"""
    if "data" not in json_obj:
        raise ValueError('"data" does not exist in request json')

    data = json_obj["data"]

    if len(data) <= 1:
        raise ValueError(SINGLE_COLUMN_ERROR_MSG)

    rows = len(data[0])

    if rows != len(data[1]):
        raise ValueError(
            "data inconsistent, number of rows in different columns are not identical"
        )

    if check_rows and (rows < 10 or rows > 40000):
        raise ValueError(
            f"number of rows should between 10 and 40000, actual {rows} rows"
        )

    if "schema" not in json_obj:
        raise ValueError("schema is missing")

    index = get_data_index(json_obj["schema"])
    if index == -1:
        raise ValueError("invalid schema info, data column is missing")


def convert_results_to_windows(result, ts_list, valid_code):
    """generate the window according to anomaly detection result"""
    skey, ekey = -1, -1
    mask = math.nan

    wins = []
    mask_list = []

    if ts_list is None or result is None or len(result) != len(ts_list):
        return wins

    for index, val in enumerate(result):
        if val != valid_code:
            if val == mask or math.isnan(mask):
                ekey = ts_list[index]
                if skey == -1:
                    skey, mask = ts_list[index], val
            else:
                wins.append([skey, ekey])
                mask_list.append(mask)
                skey, ekey, mask = ts_list[index], ts_list[index], val
        else:
            if ekey != -1:
                wins.append([skey, ekey])
                mask_list.append(mask)
                skey, ekey, mask = -1, -1, math.nan

    if ekey != -1:
        wins.append([skey, ekey])
        mask_list.append(mask)

    return wins, mask_list


def is_white_noise(input_list):
    """determine whether the input list is a white noise list or not"""
    if len(input_list) <= 16:  # the number of items in the list is insufficient
        return False

    from statsmodels.stats.diagnostic import acorr_ljungbox

    res = acorr_ljungbox(input_list, lags=[6, 12, 16], boxpierce=True, return_df=True)
    q_lb = res.lb_pvalue.array[2]
    return q_lb >= 0.05


def is_stationary(input_list):
    """determine whether the input list is weak stationary or not"""
    from statsmodels.tsa.stattools import adfuller

    adf, pvalue, usedlag, nobs, critical_values, _ = adfuller(input_list, autolag="AIC")
    AppLogger.info("adf is:%f critical value is:%s", adf, critical_values)
    return pvalue < 0.05


_RESERVED_PARAM_KEYS = frozenset(
    {"rows", "start_ts", "time_step", "period", "conf", "return_conf", "precision", "tz"}
)


def parse_options(option_str) -> dict:
    """
    the option format is like the following string: "algo=ksigma,k=2,invalid_option=invalid_str"
    convert it to the dict format
    """
    options = {}

    if option_str is None or len(option_str) == 0:
        return options

    opt_list = option_str.split(",")
    for line in opt_list:
        if "=" not in line or len(line.strip()) < 3:
            continue

        kv_pair = line.strip().split("=")
        key = kv_pair[0].strip()
        val = kv_pair[1].strip()
        if key == "" or val == "":
            continue

        # Reject reserved structured-payload keys to prevent option injection
        if key in _RESERVED_PARAM_KEYS:
            continue

        options[key] = val

    return options


def get_data_index(schema):
    """get the data index according to the schema info"""
    for index, val in enumerate(schema):
        if val[0] == "val":
            return index

    return -1


def get_past_dynamic_data(data, schema):
    past_dynamic = []

    for index, val in enumerate(schema):
        if val[0].startswith("past_dynamic_real"):
            past_dynamic.append(data[index])

    return None if len(past_dynamic) == 0 else past_dynamic


def get_dynamic_data(data, schema):
    dynamic = []

    for index, val in enumerate(schema):
        if val[0].startswith("dynamic_real"):
            dynamic.append(data[index])

    return None if len(dynamic) == 0 else dynamic


def get_more_data_list(data, schema, name="val1"):
    second_list = []

    for index, val in enumerate(schema):
        if val[0] == name:
            second_list = data[index]

    return None if len(second_list) == 0 else second_list


def get_ts_index(schema):
    """get the timestamp index according to the schema info"""
    for index, val in enumerate(schema):
        if val[0] == "ts":
            return index
    return -1


def create_sequences(values, time_steps):
    """create sequences for training model"""
    import numpy as np

    output = []
    for i in range(len(values) - time_steps + 1):
        output.append(values[i : (i + time_steps)])
    return np.stack(output)


def do_initial_check(request):
    if not request.is_json:
        AppLogger.error("recv invalid request, only json allowed. %s", request.data)
        raise ValueError("invalid request format")

    try:
        req_json = request.json
    except Exception:
        AppLogger.error("recv invalid request, invalid json format:%s", request.data)
        raise

    AppLogger.debug("req payload: %s", req_json)
    return req_json


def do_check_before_exec(request, check_rows=True):
    req_json = do_initial_check(request)

    # 1. validate the input data in json format
    try:
        validate_pay_load(req_json, check_rows)
    except ValueError as e:
        AppLogger.error("validate req json failed, %s", e)
        raise

    payload = req_json["data"]

    # 2. white noise data check
    wn_check = req_json["wncheck"] if "wncheck" in req_json else 1
    data_index = get_data_index(req_json["schema"])
    ts_index = get_ts_index(req_json["schema"])

    if data_index == -1:
        raise ValueError(
            "failed to find the data attribute in the payload, data index: %s",
            data_index,
        )

    if wn_check:
        data = payload[data_index]
        try:
            is_wn = is_white_noise(data)
        except Exception as e:
            AppLogger.error("failed to check white noise data, %s", str(e))
            raise

        if is_wn:
            AppLogger.debug("%s is %s", data, white_noise_error_msg())
            raise ValueError(white_noise_error_msg())

    options = req_json["option"] if "option" in req_json else None

    return req_json, payload, options, data_index, ts_index


def parse_time_delta_string(time_str: str):
    match = re.match(r"^(\d*)([smhdw]|ns|ms|us)$", time_str.lower())
    if not match:
        raise ValueError(f"failed to parse time string: {time_str}")

    value = int(match.group(1)) if len(match.group(1)) > 0 else 1
    unit = match.group(2)
    return value, unit


def parse_args():
    """Parse command line arguments (only used when running directly with python)"""
    parser = argparse.ArgumentParser(description='TDgpt analytics service')
    parser.add_argument('-c', '--config', dest='conf_path', default=None,
                        help='path to configuration file')
    parser.add_argument('--tls', dest='tls_enabled', action='store_true', default=False,
                        help='enable TLS for the server')
    parser.add_argument('--tls-cert', dest='tls_cert_file', default=None,
                        help='path to TLS certificate file')
    parser.add_argument('--tls-key', dest='tls_key_file', default=None,
                        help='path to TLS private key file')
    parser.add_argument('--tls-ca', dest='tls_ca_file', default=None,
                        help='path to TLS CA certificate file (optional)')
    return parser.parse_args()


def safely_remove_file(file_path, model_name, file_type="file"):
    """Safely remove a file with consistent error handling and logging."""
    try:
        if Path(file_path).exists():
            os.remove(file_path)
            AppLogger.info("Model %s %s removed successfully", model_name, file_type)
    except FileNotFoundError:
        pass
    except Exception as cleanup_error:
        AppLogger.warning(
            "Error removing %s for model %s: %s",
            file_type,
            model_name,
            str(cleanup_error),
        )


def safely_remove_directory(dir_path, model_name):
    """Safely remove a directory with consistent error handling and logging.

    Args:
        dir_path: Path to the directory to remove
        model_name: Model name for logging

    Returns:
        True if removed successfully, False otherwise (not found, permission denied, etc.)
    """
    try:
        shutil.rmtree(dir_path)
        AppLogger.info("Model %s directory removed successfully", model_name)
        return True
    except FileNotFoundError:
        AppLogger.info(
            "Model %s directory was already removed by another worker", model_name
        )
        return False
    except Exception as cleanup_error:
        AppLogger.warning(
            "Error removing model %s directory: %s",
            model_name,
            str(cleanup_error),
        )
        return False


def insert_ts_list(res, start_ts, time_step, fc_rows):
    """insert the ts list before return results"""
    ts_list = [start_ts + i * time_step for i in range(fc_rows)]
    res.insert(0, ts_list)
    return res

