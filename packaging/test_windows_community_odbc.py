# Copyright (c) 2026 TAOS Data, Inc. <jhtao@taosdata.com>
# SPDX-License-Identifier: AGPL-3.0-or-later

"""Static contracts for Community destination-time ODBC registration."""
from pathlib import Path
import unittest

ISS = Path(__file__).parent / "windows" / "iss"


class CommunityOdbcTest(unittest.TestCase):
    def test_both_roles_generate_destination_instructions_for_each_architecture(self):
        for role in ("community-client", "community-server"):
            script = (ISS / (role + ".iss")).read_text()
            self.assertIn('#include "community_odbc_code.issinc"', script)
            self.assertNotIn('Parameters: "/S /F win_odbc_install.ini"', script)
            self.assertNotIn('odbcconf.exe', script)
            self.assertIn("RemoveCommunityOdbc();", script)
            self.assertNotIn("DeleteOdbcDriverRegistry", script)

    def test_registration_uses_installed_path_and_actual_connector_names(self):
        code = (ISS / "community_odbc_code.issinc").read_text()
        self.assertIn("ExpandConstant('{app}\\taos_odbc\\')", code)
        self.assertIn("RegisterCommunityOdbcDriver(HKLM64", code)
        self.assertIn("RegisterCommunityOdbcDriver(HKLM32", code)
        self.assertIn("RegWriteStringValue", code)
        self.assertNotIn("SaveStringToFile", code)
        self.assertIn("if CurStep = ssPostInstall then", code)
        self.assertIn("DsnRoot + '\\MyTDengine'", code)
        self.assertIn("'MyTDengine', 'TDengine'", code)
        self.assertNotIn("C:\\TDengine", code)

    def test_removal_checks_driver_ownership_in_each_registry_view(self):
        code = (ISS / "community_odbc_code.issinc").read_text()
        for machine, user, arch in (("HKLM64", "HKCU64", "x64"), ("HKLM32", "HKCU32", "x86")):
            self.assertIn(f"RemoveCommunityOdbcView({machine}, {user}, '{arch}')", code)
        self.assertEqual(code.count("CompareText(RegisteredPath, DriverPath) = 0"), 2)
        self.assertNotIn("Wow6432Node", code)
        self.assertNotIn("TAOS_ODBC_DRIVER", code)
        self.assertNotIn("TAOS_ODBC_DSN", code)


if __name__ == "__main__":
    unittest.main()
