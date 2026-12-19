#!/usr/bin/env python3
# Copyright (c) Huawei Technologies Co., Ltd. 2026. All rights reserved.
#
# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at
#
# http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.

import subprocess
import sys
import tempfile
import unittest
import zipfile
from pathlib import Path
from unittest.mock import patch

from scripts import package_pypi as release
from scripts import verify_wheel


class TestReleaseWheel(unittest.TestCase):
    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.output = Path(tmp.name)
        self.target = "manylinux_2_35_x86_64"
        self.abi = f"cp{sys.version_info.major}{sys.version_info.minor}"

    def wheel(self, platform, embedded=None):
        prefix = f"{self.abi}-{self.abi}-"
        wheel = self.output / f"openyuanrong_datasystem-0.10.1-{prefix}{platform}.whl"
        with zipfile.ZipFile(wheel, "w") as archive:
            archive.writestr("openyuanrong_datasystem-0.10.1.dist-info/WHEEL",
                             f"Tag: {prefix}{embedded or platform}\n")
        return wheel

    def test_matching_tags(self):
        release.check_tags(self.wheel("linux_x86_64"), self.wheel(self.target), self.target)

    def test_invalid_tags(self):
        for platform, embedded in [("linux_x86_64", None), (self.target, "linux_x86_64"),
                                   ("manylinux_2_35_aarch64", None)]:
            with self.subTest(platform=platform), self.assertRaises(ValueError):
                release.check_tags(self.wheel("linux_x86_64"), self.wheel(platform, embedded), self.target)

    def test_ambiguous_inputs(self):
        self.wheel("linux_x86_64")
        self.wheel(self.target)
        with self.assertRaisesRegex(ValueError, "found 2"):
            release.main_wheel(self.output)

    def test_bundled_driver_rejected(self):
        for name in ("libascend_hal.so", "libcann_hixl.so.1", "libcudart.so.12"):
            wheel = self.wheel("linux_x86_64")
            with zipfile.ZipFile(wheel, "a") as archive:
                archive.writestr(f"yr/datasystem/lib/{name}", b"stub")
            with self.subTest(name=name), self.assertRaisesRegex(ValueError, name):
                release.repair(wheel, self.output, self.target)

    def test_wrong_abi_rejected(self):
        source = self.wheel("linux_x86_64")
        expected = self.abi
        self.abi = "cp310" if self.abi != "cp310" else "cp311"
        with self.assertRaisesRegex(ValueError, f"Expected {expected}-{expected}"):
            release.check_tags(source, self.wheel(self.target), self.target)

    @patch.object(release.platform, "machine", return_value="aarch64")
    @patch.object(release.platform, "libc_ver", return_value=("glibc", "2.34"))
    def test_arm_platform(self, _libc, _arch):
        self.assertEqual(release.release_platform(), "manylinux_2_34_aarch64")

    @patch.object(release.platform, "libc_ver", return_value=("", ""))
    def test_unknown_libc_rejected(self, _libc):
        with self.assertRaisesRegex(ValueError, "Unsupported release host"):
            release.release_platform()

    @patch.object(release, "release_platform", return_value="manylinux_2_35_x86_64")
    @patch.object(release.subprocess, "run")
    def test_failed_repair_preserves_input(self, run, _platform):
        wheel = self.wheel("linux_x86_64")
        run.side_effect = subprocess.CalledProcessError(1, "auditwheel")
        with self.assertRaises(subprocess.CalledProcessError):
            release.stage(wheel, self.output / "output")
        self.assertTrue(wheel.is_file())
        self.assertEqual(list((self.output / "output").iterdir()), [])

    @patch.object(verify_wheel.subprocess, "run")
    def test_unresolved_library_even_if_ldd_returns_zero(self, run):
        run.return_value = subprocess.CompletedProcess("ldd", 0, "libmissing.so => not found")
        with self.assertRaisesRegex(RuntimeError, "libmissing.so"):
            verify_wheel.smoke_test(self.wheel(self.target), self.output)

    @patch.object(release, "release_platform", return_value="manylinux_2_35_x86_64")
    @patch.object(release.subprocess, "check_output", return_value="$ORIGIN")
    @patch.object(release, "repair")
    def test_only_repaired_wheel_installed(self, repair, _rpath, _platform):
        source = self.wheel("linux_x86_64")
        before = source.read_bytes()
        output = self.output / "output"

        def make_wheel(source, destination, target):
            repaired = self.wheel(target)
            with zipfile.ZipFile(repaired, "a") as archive:
                archive.writestr("yr/datasystem/lib/libds_client_py.so", b"client")
            return repaired.rename(destination / repaired.name)

        repair.side_effect = make_wheel
        release.stage(source, output)
        release.stage(source, output)
        (installed,) = output.iterdir()
        release.check_tags(source, installed, self.target)
        self.assertEqual(source.read_bytes(), before)

    @patch.object(release.subprocess, "check_output", return_value="$ORIGIN")
    def test_transfer_engine_missing_private_lib_rpath(self, _rpath):
        wheel = self.wheel(self.target)
        with zipfile.ZipFile(wheel, "a") as archive:
            archive.writestr("yr/datasystem/lib/libds_client_py.so", b"client")
            archive.writestr("yr/datasystem/_transfer_engine.so", b"extension")
        with self.assertRaisesRegex(ValueError, "_transfer_engine"):
            release.check_rpaths(wheel, self.output)

    @patch.object(release.subprocess, "run")
    def test_modified_plugin_rejected(self, run):
        source = self.wheel("linux_x86_64")
        with zipfile.ZipFile(source, "a") as archive:
            archive.writestr("yr/datasystem/lib/libds_hixl_plugin.so", b"original")

        def modify_plugin(*args, **kwargs):
            repaired = self.wheel(self.target)
            with zipfile.ZipFile(repaired, "a") as archive:
                archive.writestr("yr/datasystem/lib/libds_hixl_plugin.so", b"changed")
            repaired.rename(destination / repaired.name)

        destination = self.output / "repaired"
        destination.mkdir()
        run.side_effect = modify_plugin
        with self.assertRaisesRegex(ValueError, "modified a plugin"):
            release.repair(source, destination, self.target)
