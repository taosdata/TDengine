# Copyright (c) 2026 TAOS Data, Inc. <jhtao@taosdata.com>
#
# SPDX-License-Identifier: AGPL-3.0-or-later
#
# This program is free software: you can use, redistribute, and/or modify
# it under the terms of the GNU Affero General Public License, version 3
# or later ("AGPL-3.0-or-later") as published by the Free Software Foundation.
#
# This program is distributed in the hope that it will be useful, but WITHOUT
# ANY WARRANTY; without even the implied warranty of MERCHANTABILITY or FITNESS
# FOR A PARTICULAR PURPOSE. See the GNU Affero General Public License for more
# details.
#
# You should have received a copy of the GNU Affero General Public License
# along with this program. If not, see <http://www.gnu.org/licenses/>.

import ctypes
import json
import os
import re
import time


_WAL_META_PATTERN = re.compile(r"meta-ver[0-9]+")
_GENERIC_READ = 0x80000000
_FILE_SHARE_ALL = 0x00000001 | 0x00000002 | 0x00000004
_OPEN_EXISTING = 3
_FILE_ATTRIBUTE_NORMAL = 0x80
_INVALID_HANDLE_VALUE = ctypes.c_void_p(-1).value


def _open_with_delete_sharing(path):
    if os.name != "nt":
        return open(path, "r", encoding="utf-8")

    import msvcrt

    kernel32 = ctypes.WinDLL("kernel32", use_last_error=True)
    create_file = kernel32.CreateFileW
    create_file.argtypes = [
        ctypes.c_wchar_p,
        ctypes.c_uint32,
        ctypes.c_uint32,
        ctypes.c_void_p,
        ctypes.c_uint32,
        ctypes.c_uint32,
        ctypes.c_void_p,
    ]
    create_file.restype = ctypes.c_void_p
    close_handle = kernel32.CloseHandle
    close_handle.argtypes = [ctypes.c_void_p]
    close_handle.restype = ctypes.c_int

    handle = create_file(
        os.path.abspath(path),
        _GENERIC_READ,
        _FILE_SHARE_ALL,
        None,
        _OPEN_EXISTING,
        _FILE_ATTRIBUTE_NORMAL,
        None,
    )
    if handle == _INVALID_HANDLE_VALUE:
        raise ctypes.WinError(ctypes.get_last_error())

    try:
        fd = msvcrt.open_osfhandle(handle, os.O_RDONLY)
    except OSError:
        close_handle(handle)
        raise
    return os.fdopen(fd, "r", encoding="utf-8")


def read_wal_meta_file(path):
    """Read one committed WAL meta file without blocking rotation on Windows."""
    with _open_with_delete_sharing(path) as meta_file:
        return json.load(meta_file)


def read_current_wal_meta(wal_path, timeout=2.0):
    """Read the newest committed WAL meta file without blocking rotation.

    On Windows, ordinary Python file opens deny deletion. A reader then makes
    taosd's rename-and-delete rotation fail with Permission denied. Open with
    FILE_SHARE_DELETE and retry if rotation removes the selected file before
    the handle is acquired.
    """
    deadline = time.monotonic() + timeout
    last_error = None
    while True:
        if os.path.isdir(wal_path):
            candidates = [
                name
                for name in os.listdir(wal_path)
                if _WAL_META_PATTERN.fullmatch(name)
            ]
            if candidates:
                filename = max(candidates, key=lambda name: int(name[len("meta-ver"):]))
                path = os.path.join(wal_path, filename)
                try:
                    return filename, read_wal_meta_file(path)
                except OSError as error:
                    last_error = error

        if time.monotonic() >= deadline:
            if last_error is not None:
                raise FileNotFoundError(
                    f"could not read a committed WAL meta file in {wal_path}: {last_error}"
                ) from last_error
            raise FileNotFoundError(f"committed WAL meta file not found in {wal_path}")
        time.sleep(0.01)
