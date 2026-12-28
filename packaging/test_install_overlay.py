"""Exercise package overlay/cleanup in temporary trees without host services."""
import os
import mmap
import platform
import shutil
import subprocess
import tempfile
import unittest
from pathlib import Path

HERE = Path(__file__).resolve().parent
INSTALLER = HERE / "tools/install.sh"


def function(source, name):
    start = source.index("function " + name + "() {\n")
    return source[start:source.index("\n}\n", start) + 3]


class OverlayInstallTests(unittest.TestCase):
    def test_uninstall_plugins_follow_data_removal(self):
        source = (HERE / "tools/remove.sh").read_text()
        options = source[source.index('# main\n'):source.index('# Default path\n')]
        prompt = source[source.index('if [ "$interactive_remove" == "yes" ]; then\n'):
                        source.index('if [ "$osType" = "Darwin" ]; then\n')]
        cleanup = source[source.index('if [ X$remove_flag == X"true" ]; then\n'):
                         source.index('if [[ -e /etc/os-release ]]; then\n')]
        script = '\n'.join((
            'set -e', options,
            'install_main_dir=$customDir\nosType=Darwin\nuser_mode=1\nPREFIX=taos',
            'installDir=$install_main_dir\ndata_link_dir="$installDir/data"\nconfig_dir="$installDir/cfg"',
            'bin_dir="$installDir/bin"\nconnector_dir="$installDir/connector"\ndriver_dir="$installDir/driver"',
            'examples_dir="$installDir/examples"\ninclude_dir="$installDir/include"',
            'plugins_dir="$installDir/plugins"\nshare_dir="$installDir/share"',
            function(source, "batch_remove_paths_and_clean_dir"),
            function(source, "remove_data_and_config"), function(source, "remove_install_dir"),
            prompt, cleanup,
        ))
        confirmation = "I confirm that I would like to delete all data, log and configuration files"
        cases = (
            (("-e", "no"), "", True),
            (("-e", "yes"), "", False),
            ((), "n\n", True),
            ((), "y\nwrong confirmation\n", True),
            ((), f"y\n{confirmation}\n", False),
        )
        for args, response, preserve in cases:
            with self.subTest(args=args, response=response), tempfile.TemporaryDirectory() as temp:
                root = Path(temp) / "install"
                files = ("plugins/parsers/libhebeipower.so", "plugins/parsers/libcustom.so",
                         "taosx/plugins/parsers/legacy.so", "cfg/retained", "data/vnode/retained", "log/taosd.log")
                for relative in (*files, "bin/taosd"):
                    path = root / relative
                    path.parent.mkdir(parents=True, exist_ok=True)
                    path.write_text(relative)
                result = subprocess.run(["bash", "-c", script, "rmtaos", "-d", str(root), *args],
                                        input=response, text=True, capture_output=True)
                self.assertEqual(result.returncode, 0, result.stdout + result.stderr)
                self.assertFalse((root / "bin").exists())
                for relative in files:
                    path = root / relative
                    self.assertEqual(path.exists(), preserve, relative)
                    if preserve:
                        self.assertEqual(path.read_text(), relative)
                if not args:
                    self.assertIn("remove all the data, plugins, logs and configuration files?", result.stdout)

    def test_legacy_stream_warning_precedes_server_upgrade_changes(self):
        source = INSTALLER.read_text()
        start = source.index("vercomp() {\n")
        comparison = source[start:source.index("\n}\n", start) + 3]
        script = "\n".join((
            "set -e",
            comparison,
            function(source, "is_version_compatible"),
            function(source, "warn_legacy_stream_upgrade"),
            function(source, "updateProduct"),
            'log() { printf "%s\\n" "$2"; }',
            'ps() { printf "%s\\n" "$serverName"; }',
            'kill_process() { echo "stopping server"; }',
            'dpkg() { echo "ii tdengine"; }',
            'deb_erase() { echo "removing package"; }',
            'sleep() { :; }',
            'install_main_path() { echo "replacing files"; exit 0; }',
            'updateProduct "$@"',
        ))
        cases = (
            ("3.3.6.0", "3.3.8.0", (), "0", True),
            ("3.3.6.73", "3.4.4.7", (), "0", True),
            ("3.3.6.30", "3.4.4.2-rc.1", (), "0", True),
            ("3.3.6.30", "3.3.10.0", (), "0", True),
            ("3.3.6.30", "3.3.7.99", (), "0", False),
            ("3.3.6.30", "3.3.6.31", (), "0", False),
            ("3.3.60.0", "3.4.4.2", (), "0", False),
            ("3.3.8.0", "3.4.4.2", (), "0", False),
            ("3.3.6.30", "3.4.4.2", ("client",), "0", False),
            ("3.3.6.30", "3.4.4.2", (), "1", False),
        )

        def run_case(old, new, args=(), image="0", silent_mode="1", input_text=None):
            with tempfile.TemporaryDirectory() as tmp:
                root = Path(tmp)
                (root / "bin").mkdir()
                (root / "driver").mkdir()
                daemon = root / "bin/taosd"
                daemon.write_text(f'#!/bin/sh\necho "taosd version: {old} compatible_version: 3.0.0.0"\n')
                daemon.chmod(0o755)
                (root / "driver/vercomp.txt").write_text("3.0.0.0\n")
                (root / f"driver/libtaos.so.{new}").touch()
                (root / "driver/libtaos.so").symlink_to(f"libtaos.so.{new}")
                env = dict(os.environ, installDir=tmp, script_dir=tmp, packageRole="full",
                           imageBuild=image, service_mod="2", osinfo="ubuntu", serverName="taosd",
                           productName="TDengine TSDB", silent_mode=silent_mode)
                return subprocess.run(["bash", "-c", script, "installer", *args], env=env,
                                      input=input_text, text=True, stdout=subprocess.PIPE,
                                      stderr=subprocess.STDOUT, check=True)

        warning = "requires legacy stream cleanup and recreation"
        for old, new, args, image, expected in cases:
            with self.subTest(old=old, new=new, args=args, image=image):
                result = run_case(old, new, args, image)
                self.assertIn("replacing files", result.stdout)
                self.assertEqual(warning in result.stdout, expected)
                if expected:
                    self.assertIn(f"from {old} to {new}", result.stdout)
                    self.assertIn("back up mnode metadata", result.stdout)
                    self.assertIn("complete all cleanup steps", result.stdout)
                    for action in ("removing package", "stopping server", "replacing files"):
                        self.assertLess(result.stdout.index(warning), result.stdout.index(action))

        for silent_mode, input_text, expected in (
            ("0", "\n", True),
            ("0", "y\n", True),
            ("0", "yes\n", True),
            ("0", "n\n", False),
            ("0", "no\n", False),
            ("1", "n\n", True),
        ):
            with self.subTest(silent_mode=silent_mode, input_text=input_text):
                result = run_case("3.3.6.73", "3.4.4.7", silent_mode=silent_mode, input_text=input_text)
                self.assertIn(warning, result.stdout)
                self.assertEqual("replacing files" in result.stdout, expected)
                self.assertEqual("Upgrade cancelled." in result.stdout, not expected)
                if not expected:
                    self.assertNotIn("removing package", result.stdout)
                    self.assertNotIn("stopping server", result.stdout)

    def test_native_package_pre_install_warning(self):
        helper = (HERE / "tools/warn-package-stream-upgrade.sh").read_text()
        deb = (HERE / "deb/DEBIAN/preinst").read_text()
        spec = (HERE / "rpm/tdengine.spec").read_text()
        rpm = spec.split("\n%pre\n", 1)[1].split("\n%post\n", 1)[0]
        rpm = rpm.replace("%include %{_communitypackagingdir}/tools/warn-package-stream-upgrade.sh", helper)
        rpm = rpm.replace("%%{VERSION}", "%{VERSION}").replace("%{name}", "tdengine-tsdb")
        stubs = """
pidof() { [[ "$1" == taosd || "$1" == systemd ]]; }
sudo() { "$@"; }
systemctl() { echo "stopping server"; }
sleep() { :; }
rpm() {
    [[ "$3" == '%{VERSION}\\n' && "$4" == "$fixture_package" ]] || return 1
    printf '%s\\n' "$fixture_version"
}
dpkg-query() {
    [[ "$1" == -W && "$2" == '-f=${db:Status-Status} ${Version}' &&
       "$3" == tdengine && "$3" == "$fixture_package" ]] || return 1
    printf '%s %s\\n' "$fixture_status" "$fixture_version"
}
"""
        cases = (
            ("upgrade", "3.3.6.30", "3.3.8.0", "tdengine-tsdb", True),
            ("install", "3.3.6.13", "3.4.4.2", "tdengine", True),
            ("install", "3.3.6.13", "3.3.7.99", "tdengine", False),
            ("upgrade", "3.3.6.30", "3.3.7.99", "tdengine-tsdb", False),
            ("upgrade", "3.3.60.0", "3.4.4.2", "tdengine-tsdb", False),
            ("upgrade", "3.3.8.0", "3.4.4.2", "tdengine-tsdb", False),
            ("install", "", "3.4.4.2", "", False),
        )
        for package, hook in (("deb", helper + "\n" + deb), ("rpm", rpm)):
            package_cases = [(*case, "installed") for case in cases]
            if package == "deb":
                package_cases.append(("install", "3.3.6.13", "3.4.4.2", "tdengine", False, "config-files"))
            for action, old, new, name, expected, status in package_cases:
                with self.subTest(package=package, action=action, old=old, new=new, name=name, status=status):
                    script = hook.split("# if taos.cfg", 1)[0].replace("%{version}", new)
                    script = script.replace("@PACKAGE_VERSION@", new)
                    script = script.replace("/var/lib/taos/dnode/dnodeCfg.json", "/dev/null/not-a-config")
                    env = dict(os.environ, fixture_package=name, fixture_version=old, fixture_status=status)
                    args = [action, old, new] if action == "upgrade" else [action]
                    result = subprocess.run(["bash", "-ec", stubs + script, package, *args],
                                            env=env, text=True, stdout=subprocess.PIPE,
                                            stderr=subprocess.STDOUT, check=True)
                    self.assertIn("stopping server", result.stdout)
                    self.assertEqual("complete all cleanup steps" in result.stdout, expected)
                    if expected:
                        self.assertIn("back up mnode metadata", result.stdout)
                        self.assertLess(result.stdout.index("WARNING:"), result.stdout.index("stopping server"))

    def test_cleanup_option_is_disabled_unless_explicit(self):
        source = INSTALLER.read_text()
        options = source[source.index("imageBuild=0"):source.index("# Package archives carry")]
        for args, expected in (([], "0"), (["--clean-install"], "1")):
            result = subprocess.run(["bash", "-c", options + '\nprintf "%s" "$cleanInstall"',
                                     "installer", *args], text=True, capture_output=True, check=True)
            self.assertEqual(result.stdout, expected)


    def test_extension_rejects_clean_install_before_any_writes(self):
        import shutil

        for detected_by in ("argument", "role-marker", "manifest"):
            with self.subTest(detected_by=detected_by), tempfile.TemporaryDirectory() as tmp:
                root = Path(tmp)
                package = root / "package"
                package.mkdir()
                shutil.copy2(INSTALLER, package / "install.sh")
                args = []
                if detected_by == "argument":
                    args = ["-m", "extension"]
                elif detected_by == "role-marker":
                    (package / ".package-role").write_text("extension\n")
                else:
                    (package / ".extension-files").write_text("plugins/fixture.bin\n")
                target = root / "target"
                target.mkdir()
                sentinel = target / "existing-file"
                sentinel.write_text("preserve me")
                before = sorted(p.relative_to(root) for p in root.rglob("*"))
                result = subprocess.run(["bash", str(package / "install.sh"),
                                         "--clean-install", "-d", str(target), *args],
                                        text=True, capture_output=True)
                self.assertNotEqual(result.returncode, 0)
                self.assertIn("--clean-install is supported only for full/core", result.stderr)
                self.assertEqual(sentinel.read_text(), "preserve me")
                self.assertEqual(sorted(p.relative_to(root) for p in root.rglob("*")), before)

    def test_optional_files_and_metadata_survive_core_overlay(self):
        for prior in ("full", "core-extension"):
            for clean in (False, True):
                with self.subTest(prior=prior, clean=clean), tempfile.TemporaryDirectory() as tmp:
                    root = Path(tmp)
                    target = root / "installed"
                    package = root / "package"
                    package.mkdir()
                    (package / ".package-info").write_text("version=new\n")
                    preserved = {
                        "plugins/plugin.bin": "plugin",
                        "connector/connector.jar": "connector",
                        "taosx/plugins/legacy.bin": "legacy plugin",
                        "driver/libdependency.so": "dependency",
                        "bin/optional-tool": "tool",
                        "examples/example.txt": "example",
                        "include/optional.h": "header",
                        "share/tsdb-docs/manual.txt": "docs",
                        ".extension-files": "plugins/plugin.bin\ndriver/libdependency.so\n",
                        ".package-role.extension": "extension\n",
                    }
                    for name, text in {**preserved, "cfg/taos.cfg": "config",
                                       "data/data.bin": "data", "log/taos.log": "log",
                                       ".package-role": "full\n", ".package-info": "old"}.items():
                        path = target / name
                        path.parent.mkdir(parents=True, exist_ok=True)
                        path.write_text(text)
                    if prior == "full":
                        (target / ".extension-files").unlink()
                        (target / ".package-role.extension").unlink()
                    source = INSTALLER.read_text()
                    script = "set -e\n" + function(source, "remove_previous_package_files") + "\n" + function(source, "install_main_path") + "\ninstall_main_path\n"
                    env = dict(os.environ, install_main_dir=str(target),
                               bin_dir=str(target / "bin"), driver_dir=str(target / "driver"),
                               configDir=str(target / "cfg"), script_dir=str(package),
                               verMode="cluster", cleanInstall=str(int(clean)))
                    subprocess.run(["bash", "-c", script], env=env, check=True)
                    for name, text in preserved.items():
                        if prior == "full" and name.startswith("."):
                            continue
                        if clean:
                            self.assertFalse((target / name).exists(), name)
                        else:
                            self.assertEqual((target / name).read_text(), text)
                    for name in ("cfg/taos.cfg", "data/data.bin", "log/taos.log"):
                        self.assertTrue((target / name).exists(), name)
                    self.assertEqual((target / ".package-info").read_text(), "version=new\n")

    def test_driver_overlay_removes_superseded_core_and_retains_extensions(self):
        for version in ("3.9", "3.4.3.3.alpha", "3.4.3.3.beta1", "3.4.3.3-rc.1", "3.4.3.3.custom-build"):
            with self.subTest(version=version):
                with tempfile.TemporaryDirectory() as tmp:
                    root = Path(tmp)
                    for name in ("package space [x]/driver", "installed/driver"):
                        (root / name).mkdir(parents=True)
                    (root / f"package space [x]/driver/libtaos.so.{version}").write_text("new")
                    (root / "package space [x]/driver/libtaos.so.3").symlink_to(f"libtaos.so.{version}")
                    (root / "installed/driver/libtaos.so.3.1").write_text("old")
                    (root / "installed/driver/libtaos.so.3.1.debug").write_text("old symbols")
                    old_prereleases = ("3.0.alpha", "3.0.beta1", "3.0-rc.1", "legacy-build")
                    for old_version in old_prereleases:
                        (root / f"installed/driver/libtaos.so.{old_version}").write_text("old prerelease")
                    (root / f"installed/driver/libtaos.so.{version}.debug").write_text("current symbols")
                    for stem in ("libtaosnative", "libtaosws", "libtaospyudf"):
                        (root / f"package space [x]/driver/{stem}.so.{version}").write_text("new")
                        (root / f"installed/driver/{stem}.so.3.1").write_text("old")
                    if platform.system() == "Linux":
                        for stem in ("libtaos", "libtaosnative"):
                            (root / f"package space [x]/driver/{stem}.so").symlink_to(f"{stem}.so.{version}")
                            (root / f"installed/driver/{stem}.so").symlink_to(f"{stem}.so.3.1")
                    extensions = ("libtaos_ext_influx_arrow.so", "libcrypto.so.10", "libtaos_custom.so")
                    for name in extensions:
                        (root / "installed/driver" / name).write_text("extension")
                    source = function(INSTALLER.read_text(), "install_lib")
                    script = "set -e\noracle_write_active_client() { :; }\ninstall_fq_runtime_links() { :; }\n" + function(INSTALLER.read_text(), "copy_package_files") + "\n" + source + "\ninstall_lib\n"
                    env = dict(os.environ, script_dir=str(root / "package space [x]"), driver_dir=str(root / "installed/driver"),
                               lib_link_dir=str(root / "links"), lib64_link_dir=str(root / "links64"),
                               osType="Linux", user_mode="1")
                    subprocess.run(["bash", "-c", script], env=env, check=True)
                    self.assertEqual((root / "links/libtaos.so.3").resolve().read_text(), "new")
                    if platform.system() == "Linux":
                        for stem in ("libtaos", "libtaosnative"):
                            self.assertEqual(os.readlink(root / f"installed/driver/{stem}.so"), f"{stem}.so.{version}")
                    for stem in ("libtaos", "libtaosnative", "libtaosws", "libtaospyudf"):
                        self.assertFalse((root / f"installed/driver/{stem}.so.3.1").exists())
                        self.assertEqual((root / f"installed/driver/{stem}.so.{version}").read_text(), "new")
                    self.assertFalse((root / "installed/driver/libtaos.so.3.1.debug").exists())
                    for old_version in old_prereleases:
                        self.assertFalse((root / f"installed/driver/libtaos.so.{old_version}").exists())
                    self.assertEqual((root / f"installed/driver/libtaos.so.{version}.debug").read_text(), "current symbols")
                    for name in extensions:
                        self.assertEqual((root / "installed/driver" / name).read_text(), "extension")

    @unittest.skipUnless(platform.system() == "Linux", "Exercises Linux .so installation and GNU cp semantics")
    def test_client_alias_install_upgrade_and_library_uninstall(self):
        installer = (HERE / "tools/install_client.sh").read_text()
        remover = (HERE / "tools/remove_client.sh").read_text()
        helpers = "\n".join(function(installer, name) for name in (
            "install_main_path", "link_versioned_driver_library", "install_lib"))
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            installed = root / "installed"
            links = root / "links"
            links64 = root / "links64"
            for directory in (links, links64):
                directory.mkdir()
            env = dict(os.environ, install_main_dir=str(installed), script_dir=str(root / "package"),
                       lib_link_dir=str(links), lib64_link_dir=str(links64), osType="Linux",
                       csudo="", productName2="TDengine", verMode="edge")
            for version in ("3.4.3.9.1104", "3.4.3.9.1105"):
                package = root / "package/driver"
                if package.exists():
                    shutil.rmtree(package)
                package.mkdir(parents=True)
                for stem in ("libtaos", "libtaosnative"):
                    (package / f"{stem}.so.{version}").write_text(version)
                    (package / f"{stem}.so").symlink_to(f"{stem}.so.{version}")
                subprocess.run(["bash", "-ec", helpers
                                + "\nldconfig() { :; }\ninstall_main_path\ninstall_lib"],
                               env=env, check=True)
                for stem in ("libtaos", "libtaosnative"):
                    alias = installed / f"driver/{stem}.so"
                    self.assertEqual(os.readlink(alias), f"{stem}.so.{version}")
                    self.assertEqual(alias.read_text(), version)
                    for directory in (links, links64):
                        self.assertEqual((directory / f"{stem}.so").resolve(), alias.resolve())
                if version.endswith("1105"):
                    self.assertFalse((installed / "driver/libtaos.so.3.4.3.9.1104").exists())
            subprocess.run(["bash", "-ec", function(remover, "clean_lib") + "\nclean_lib"],
                           env=env, check=True)
            self.assertEqual(list(links.iterdir()), [])
            self.assertEqual(list(links64.iterdir()), [])

    @unittest.skipUnless(platform.system() == "Linux", "Exercises Linux Oracle cleanup with GNU readlink -m")
    def test_server_uninstall_removes_driver_aliases_without_following_them(self):
        source = (HERE / "tools/remove.sh").read_text()
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            driver = root / "installed/driver"
            driver.mkdir(parents=True)
            outside = root / "user-file"
            outside.write_text("keep")
            for stem in ("libtaos", "libtaosnative"):
                (driver / f"{stem}.so.3.4.3.9.1104").write_text("library")
                (driver / f"{stem}.so").symlink_to(f"{stem}.so.3.4.3.9.1104")
            (driver / "user-link").symlink_to(outside)
            env = dict(os.environ, install_main_dir=str(root / "installed"), osType="Linux")
            for name in ("bin", "connector", "driver", "examples", "include", "plugins", "share"):
                env[f"{name}_dir"] = str(root / "installed" / name)
            subprocess.run(["bash", "-ec", function(source, "clean_private_oracle_links")
                            + "\n" + function(source, "remove_install_dir") + "\nremove_install_dir"],
                           env=env, check=True)
            self.assertFalse(driver.exists())
            self.assertEqual(outside.read_text(), "keep")

    def test_absent_core_family_and_failed_copy_do_not_remove_existing_libraries(self):
        for failed in (False, True):
            with self.subTest(failed=failed), tempfile.TemporaryDirectory() as tmp:
                root = Path(tmp)
                for name in ("package/driver", "installed/driver"):
                    (root / name).mkdir(parents=True)
                (root / "package/driver/liboptional.so").write_text("incoming extension")
                if failed:
                    (root / "package/driver/libtaos.so.3.9").write_text("incoming core")
                old = root / "installed/driver/libtaos.so.3.1"
                old.write_text("existing core")
                source = INSTALLER.read_text()
                script = "set -e\noracle_write_active_client() { :; }\ninstall_fq_runtime_links() { :; }\n" + function(source, "copy_package_files") + "\n" + function(source, "install_lib")
                if failed:
                    script += "\ncopy_package_files() { return 1; }\n"
                script += "\ninstall_lib\n"
                env = dict(os.environ, script_dir=str(root / "package"), driver_dir=str(root / "installed/driver"),
                           lib_link_dir=str(root / "links"), lib64_link_dir=str(root / "links64"),
                           osType="Linux", user_mode="1")
                result = subprocess.run(["bash", "-c", script], env=env, capture_output=True, text=True)
                self.assertEqual(result.returncode == 0, not failed, result.stderr)
                self.assertEqual(old.read_text(), "existing core")

    @unittest.skipUnless(platform.system() == "Linux", "requires Linux executable locking and GNU cp")
    def test_payload_overlay_replaces_running_executable_and_mapped_library(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            package, target = root / "package", root / "installed"
            for directory in (package, target):
                (directory / "bin").mkdir(parents=True)
                (directory / "driver").mkdir()
            sleep = shutil.which("sleep")
            self.assertIsNotNone(sleep)
            for directory in (package, target):
                shutil.copy2(sleep, directory / "bin/daemon")
            library = target / "driver/libfixture.so"
            library.write_bytes(b"old library contents")
            (package / "driver/libfixture.so").write_bytes(b"new library contents")
            optional = target / "driver/optional.so"
            optional.write_bytes(b"retain extension")
            # The destination link must be replaced without modifying its referent.
            outside = root / "outside"
            outside.write_text("outside original")
            (target / "bin/alias").symlink_to(outside)
            (package / "bin/alias").write_text("incoming alias")
            old_inode = (target / "bin/daemon").stat().st_ino
            process = subprocess.Popen([str(target / "bin/daemon"), "60"])
            try:
                with library.open("rb") as handle, mmap.mmap(handle.fileno(), 0, access=mmap.ACCESS_READ) as mapped:
                    script = "set -e\n" + function(INSTALLER.read_text(), "copy_package_files") + '\ncopy_package_files -a "$1/." "$2/"\n'
                    subprocess.run(["bash", "-c", script, "overlay", str(package), str(target)], check=True)
                    self.assertEqual(mapped[:], b"old library contents")
                self.assertIsNone(process.poll())
                self.assertNotEqual((target / "bin/daemon").stat().st_ino, old_inode)
                self.assertEqual((target / "bin/daemon").read_bytes(), Path(sleep).read_bytes())
                self.assertEqual(library.read_bytes(), b"new library contents")
                self.assertEqual(optional.read_bytes(), b"retain extension")
                self.assertFalse((target / "bin/alias").is_symlink())
                self.assertEqual((target / "bin/alias").read_text(), "incoming alias")
                self.assertEqual(outside.read_text(), "outside original")
                (package / "bin/linked-daemon").symlink_to("daemon")
                subprocess.run(["bash", "-c", script, "overlay", str(package), str(target)], check=True)
                self.assertTrue((target / "bin/linked-daemon").is_symlink())
            finally:
                process.terminate()
                process.wait(timeout=5)

    def test_payload_copy_failure_is_not_reported_as_success(self):
        with tempfile.TemporaryDirectory() as tmp:
            script = "set -e\n" + function(INSTALLER.read_text(), "copy_package_files") + '\ncopy_package_files "$1/missing" "$1/target"\necho unexpected-success\n'
            result = subprocess.run(["bash", "-c", script, "overlay", tmp], text=True, capture_output=True)
            self.assertNotEqual(result.returncode, 0)
            self.assertNotIn("unexpected-success", result.stdout)

    def test_optional_payload_copy_handles_spaces_and_glob_characters(self):
        source = INSTALLER.read_text()
        for directory, installer in (("connector", "install_connector"),
                                     ("examples", "install_examples"),
                                     ("taosx/plugins", "install_plugins")):
            with self.subTest(directory=directory), tempfile.TemporaryDirectory() as tmp:
                package = Path(tmp) / "package space [x]"
                target = Path(tmp) / "target space [y]"
                payload = package / directory
                payload.mkdir(parents=True)
                (payload / "file.txt").write_text("new payload")
                installed = target / payload.name
                installed.mkdir(parents=True)
                (installed / "retained.txt").write_text("extension")
                script = ("set -e\n" + function(source, "copy_package_files") + "\n" +
                          function(source, installer) + "\n" + installer + "\n")
                subprocess.run(["bash", "-c", script], check=True,
                               env=dict(os.environ, script_dir=str(package),
                                        install_main_dir=str(target), xname="taosx"))
                self.assertEqual((installed / "file.txt").read_text(), "new payload")
                self.assertEqual((installed / "retained.txt").read_text(), "extension")

    def test_copy_failure_reports_paths_and_preserves_exit_status(self):
        source = INSTALLER.read_text()
        for os_name in ("Linux", "Darwin"):
            with self.subTest(os_name=os_name):
                script = ('cp() { echo "native copy error" >&2; return 23; }\n' +
                          function(source, "copy_package_files") +
                          '\ncopy_package_files -rf "package/driver/file" "installed/driver/"\n')
                result = subprocess.run(["bash", "-c", script], capture_output=True,
                                        text=True, env=dict(os.environ, ostype=os_name))
                self.assertEqual(result.returncode, 23)
                for text in ("native copy error", "Failed to copy package files (exit 23)",
                             "package/driver/file", "installed/driver/"):
                    self.assertIn(text, result.stderr)

    def test_darwin_copy_does_not_receive_gnu_option(self):
        script = 'cp() { printf "%s\\n" "$@"; }\n' + function(INSTALLER.read_text(), "copy_package_files") + '\ncopy_package_files -a source target\n'
        result = subprocess.run(["bash", "-c", script], env=dict(os.environ, ostype="Darwin"),
                                check=True, text=True, capture_output=True)
        self.assertEqual(result.stdout.splitlines(), ["-a", "source", "target"])


if __name__ == "__main__":
    unittest.main()
