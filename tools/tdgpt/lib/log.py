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

import logging
import os
from pathlib import Path


class AppLogger:
    """system log_inst class (singleton)"""

    _LOG_STR_FORMAT = "%(asctime)s - %(threadName)s - %(levelname)s - %(message)s"

    _instance = None
    _lock = __import__("threading").Lock()

    def __new__(cls):
        with cls._lock:
            if cls._instance is None:
                cls._instance = super().__new__(cls)
                cls._instance.log_inst = logging.getLogger(__name__)
                cls._instance.log_inst.setLevel(logging.INFO)
        return cls._instance

    @classmethod
    def get_instance(cls) -> logging.Logger:
        """return the singleton instance"""
        if cls._instance is None:
            cls()

        return cls._instance.log_inst

    @classmethod
    def set_handler(cls, file_path: str):
        """set the log_inst handler"""
        path = Path(file_path)

        # create directory (including intermediate parents) if not exists
        path.parent.mkdir(parents=True, exist_ok=True)

        logger = cls.get_instance()
        abs_file_path = os.path.abspath(file_path)

        # remove and close any existing file handlers that point to a different file
        # to avoid writing logs to multiple files and leaking file descriptors;
        # if a handler for this exact file already exists, nothing to do
        has_matching = False
        for h in list(logger.handlers):
            if isinstance(h, logging.FileHandler):
                if getattr(h, "baseFilename", None) == abs_file_path:
                    has_matching = True
                else:
                    logger.removeHandler(h)
                    h.close()

        if has_matching:
            return

        handler = logging.FileHandler(file_path, encoding="utf-8")
        handler.setFormatter(logging.Formatter(cls._LOG_STR_FORMAT))

        logger.addHandler(handler)

    @classmethod
    def set_log_level(cls, log_level):
        """adjust log level"""
        try:
            logger = cls.get_instance()
            logger.setLevel(log_level)
            logger.info(f"set log level:{log_level}")
        except ValueError as e:
            cls.get_instance().error(f"failed to set log level: {log_level}, {e}")

    @classmethod
    def debug(cls, msg, *args, **kwargs):
        cls.get_instance().debug(msg, *args, **kwargs)

    @classmethod
    def info(cls, msg, *args, **kwargs):
        cls.get_instance().info(msg, *args, **kwargs)

    @classmethod
    def warning(cls, msg, *args, **kwargs):
        cls.get_instance().warning(msg, *args, **kwargs)

    @classmethod
    def error(cls, msg, *args, **kwargs):
        cls.get_instance().error(msg, *args, **kwargs)

    @classmethod
    def fatal(cls, msg, *args, **kwargs):
        cls.get_instance().fatal(msg, *args, **kwargs)


def setup_log_info(name: str):
    """prepare the log info for unit test"""
    # Imported here, not at module level: lib.conf reads the log path through
    # lib.util, and a module-level import of lib.conf from this module would
    # close the cycle lib.conf -> lib.util -> lib.log -> lib.conf.
    from lib.conf import Configure

    _GIT_HUB_HOST = "/home/runner/work/TDengine/TDengine/tools/tdgpt/log/"

    # base_dir = _GIT_HUB_HOST if os.environ.get('GITHUB_ACTIONS') else Configure.get_instance().get_log_dir()
    base_dir = Configure.get_instance().get_log_dir()

    log_file = os.path.join(base_dir, name)
    AppLogger.set_handler(log_file)

    try:
        AppLogger.set_log_level(logging.DEBUG)
    except ValueError as e:
        print(f"set log level failed:{e}")
