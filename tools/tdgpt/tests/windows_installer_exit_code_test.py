import re
import unittest
from pathlib import Path

INSTALLER = Path(__file__).parents[1] / "packaging/installer/tdgpt-lite.iss"


class WindowsInstallerExitCodeTest(unittest.TestCase):
    installer_name = "tdgpt-lite.iss"
    failure_paths = 3

    @classmethod
    def setUpClass(cls):
        cls.source = INSTALLER.with_name(cls.installer_name).read_text()

    def routine(self, name):
        match = re.search(
            rf"(?:procedure|function) {name}\b.*?(?=\n(?:procedure|function) |\Z)",
            self.source,
            re.S,
        )
        self.assertIsNotNone(match, name)
        return match.group()

    def test_failure_records_state_without_terminating_setup(self):
        body = self.routine("ReportInstallFailure")
        self.assertIn("PostInstallFailed := True;", body)
        self.assertIn("installation failure:", body.lower())
        self.assertNotIn("ExitProcess", body)
        self.assertNotIn("Abort;", body)

    def test_custom_exit_code_distinguishes_failure_and_success(self):
        body = self.routine("GetCustomSetupExitCode")
        self.assertRegex(
            body,
            r"if PostInstallFailed then\s+Result := 1\s+else\s+Result := 0;",
        )

    def test_each_post_install_failure_returns_through_finally(self):
        body = self.routine("WaitForPostInstall")
        calls = re.findall(r"ReportInstallFailure\(.*?\);\s*exit;", body, re.S)
        self.assertEqual(len(calls), self.failure_paths)
        self.assertEqual(body.count("ReportInstallFailure("), self.failure_paths)
        self.assertIn("if StatusValue = 'error' then", body)
        self.assertRegex(body, r"(?s)if StatusValue = 'success' then.*?break;")
        self.assertRegex(
            body,
            r"finally\s+(?:LogTdgpt\([^\n]+\);\s+)?InstallProgressPage.Hide;",
        )

    def test_failure_page_cannot_fall_through_to_success_text(self):
        body = self.routine("CurPageChanged")
        self.assertIn("PostInstallFailed then", body)
        failure = body.index("PostInstallFailed then")
        success_marker = (
            "'Installation complete'"
            if "'Installation complete'" in body
            else "UpdateFinishedPageText()"
        )
        success = body.index(success_marker)
        self.assertLess(failure, success)
        self.assertIn("'Installation failed'", body[failure:success])
        self.assertIn("PostInstallFailureDetail", body[failure:success])
        self.assertIn("exit;", body[failure:success])


class FullWindowsInstallerExitCodeTest(WindowsInstallerExitCodeTest):
    installer_name = "tdgpt.iss"
    failure_paths = 2


if __name__ == "__main__":
    unittest.main()
