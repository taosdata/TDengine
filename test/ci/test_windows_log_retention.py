# Copyright (c) 2026 TAOS Data, Inc. <jhtao@taosdata.com>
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

import os
from pathlib import Path
import tempfile
import time
import unittest
from unittest.mock import patch, MagicMock
import zipfile

with patch.dict('sys.modules', {'psutil': MagicMock()}):
    import run_win_cases
from run_windows_ci import prune_windows_logs


class WindowsLogRetentionTests(unittest.TestCase):
    def test_publish_before_removing_raw_logs(self):
        with tempfile.TemporaryDirectory() as temporary:
            raw = Path(temporary) / 'log_run'
            raw.mkdir()
            (raw / 'case.log').write_text('evidence')
            result = raw.parent / 'result_run.txt.part'
            result.write_text('test result')
            with patch.object(run_win_cases, 'zip_dir', side_effect=OSError('disk full')):
                with self.assertRaises(OSError):
                    run_win_cases.publish_logs(raw, result)
            self.assertTrue((raw / 'case.log').exists())
            self.assertFalse(raw.with_suffix('.zip').exists())
            self.assertTrue(result.exists())
            run_win_cases.publish_logs(raw, result)
            self.assertFalse(raw.exists())
            self.assertEqual(result.with_suffix('').read_text(), 'test result')
            with zipfile.ZipFile(raw.with_suffix('.zip')) as archive:
                self.assertEqual(archive.read('case.log'), b'evidence')

    def test_scan_error_prevents_publication_and_cleanup(self):
        with tempfile.TemporaryDirectory() as temporary:
            raw = Path(temporary) / 'log_run'
            evidence = raw / 'case-evidence'
            evidence.mkdir(parents=True)
            log = evidence / 'server.log'
            log.write_text('evidence')
            result = raw.parent / 'result_run.txt.part'
            result.write_text('test result')
            scandir = os.scandir

            def fail_evidence_scan(path):
                if not isinstance(path, int) and Path(path) == evidence:
                    raise PermissionError('cannot scan evidence')
                return scandir(path)

            with patch.object(os, 'scandir', side_effect=fail_evidence_scan):
                with self.assertRaisesRegex(PermissionError, 'cannot scan evidence'):
                    run_win_cases.publish_logs(raw, result)

            self.assertTrue(log.is_file())
            self.assertTrue(result.is_file())
            self.assertFalse(result.with_suffix('').exists())
            self.assertFalse(raw.with_suffix('.zip').exists())

    def test_only_expired_managed_job_directories_are_removed(self):
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary).resolve()
            now = int(time.time())
            cutoff = now - 7 * 86400
            expired, current, recent, boundary, legacy, linked = [root / name for name in (
                'PR-7-100-job-10', 'PR-7-100-job-11', 'PR-local-200-job-12',
                'PR-7-100-job-13', 'PR-7-100', 'PR-7-100-job-14',
            )]
            for folder in (expired, current, recent, boundary, legacy, linked):
                folder.mkdir()
                log = folder / 'log.zip'
                log.touch()
                modified = now if folder == recent else cutoff if folder == boundary else cutoff - 1
                os.utime(log, (modified, modified))
                os.utime(folder, (cutoff - 1, cutoff - 1))
            outside = linked / 'outside'
            try:
                outside.symlink_to(legacy, target_is_directory=True)
            except OSError:
                os.utime(linked / 'log.zip', (now, now))
            link_created = outside.is_symlink()
            os.utime(linked, (cutoff - 1, cutoff - 1))
            prune_windows_logs(root, current, now=now)
            self.assertTrue(expired.exists())
            prune_windows_logs(root, current, apply=True, now=now)
            self.assertFalse(expired.exists())
            for folder in (current, recent, boundary, legacy, linked):
                self.assertTrue(folder.exists(), folder)
            if link_created:
                self.assertTrue(outside.is_symlink())
