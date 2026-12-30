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

import json
import os
import shutil
import subprocess
import sys
import tempfile
import unittest
import zipfile
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import patch

from wheel.wheelfile import WheelError

from scripts import package_pypi as release
from scripts import verify_wheel


class TestReleaseWheel(unittest.TestCase):
    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.output = Path(tmp.name)
        self.target = "manylinux_2_35_x86_64"
        self.abi = f"cp{sys.version_info.major}{sys.version_info.minor}"

    def stage(self, source, output):
        release.stage(SimpleNamespace(wheel=source, output=output, features="", build_type="Release",
                                      pipeline="off", jemalloc=None, jemalloc_version="5.3.0"))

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

    def test_preloaded_allocator_does_not_hide_worker_dependencies(self):
        package = self.output / "yr/datasystem"
        lib = package / "lib"
        lib.mkdir(parents=True)
        shutil.copyfile(Path(release.__file__).parents[1] / "setup.py", self.output / "setup.py")
        (package / "VERSION").write_text("0.10.1")
        (package / "README.md").write_text("# DataSystem\n")
        (package / "__init__.py").touch()
        dependencies = [lib / "libjemalloc.so.2", lib / "libworker_dep.so.1"]
        for path in dependencies:
            subprocess.run(["cc", "-shared", "-fPIC", f"-Wl,-soname,{path.name}", "-x", "c", "-", "-o", path],
                           input=b"void example(void) {}", check=True)
        worker = package / "datasystem_worker"
        subprocess.run(["cc", "-x", "c", "-", "-x", "none", "-Wl,--no-as-needed", *dependencies, "-o", worker],
                       input=b"int main(void) { return 0; }", check=True)
        shutil.copyfile(worker, package / "datasystem_coordinator")
        env = dict(os.environ, LD_PRELOAD=os.pathsep.join(map(str, dependencies)))
        result = subprocess.run([sys.executable, "setup.py", "bdist_wheel"], cwd=self.output, env=env,
                                stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True)
        self.assertEqual(result.returncode, 0, result.stdout)
        with release.WheelFile(release.main_wheel(self.output / "dist")) as archive:
            for path in dependencies:
                self.assertEqual(archive.read(f"yr/datasystem/lib/{path.name}"), path.read_bytes())

    @patch.object(release.subprocess, "run")
    @patch.object(release.subprocess, "check_output", return_value="5.3.0 65536")
    def test_allocator_probe_ignores_host_preload(self, probe, _compile):
        with patch.dict(os.environ, LD_PRELOAD="/host/libjemalloc.so.2"):
            result = release.allocator(self.output / "libjemalloc.so.2", self.output, False, "5.3.0")
        self.assertEqual(result["lg_page"], 16)
        self.assertNotIn("LD_PRELOAD", probe.call_args.kwargs["env"])
        self.assertEqual(probe.call_args.kwargs["env"]["LD_LIBRARY_PATH"], str(self.output))

    def test_missing_allocator_and_missing_record_hash_are_distinct(self):
        wheel = self.wheel(self.target)
        args = SimpleNamespace()
        name = "yr/datasystem/lib/libjemalloc.so.2"
        with release.WheelFile(wheel, "w") as archive:
            archive.writestr("openyuanrong_datasystem-0.10.1.dist-info/METADATA",
                             b"Name: openyuanrong-datasystem\nVersion: 0.10.1\n")
            archive.writestr("yr/datasystem/lib/libdatasystem.so", b"DS_BUILD_V1=cpu;compiler=GCC 12;")
        with release.WheelFile(wheel) as archive:
            with self.assertRaisesRegex(ValueError, "Missing package file.*libjemalloc"):
                release.build_manifest(archive, wheel, args, self.output)
        with zipfile.ZipFile(wheel, "a") as archive:
            archive.writestr(name, b"unrecorded")
        with release.WheelFile(wheel) as archive:
            with self.assertRaisesRegex(WheelError, "No hash found.*libjemalloc"):
                release.build_manifest(archive, wheel, args, self.output)

    def test_bundled_driver_rejected(self):
        for name in ("libascend_hal.so", "libcann_hixl.so.1", "libcudart.so.12", "liburma.so.0", "libtpsa.so"):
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
            self.stage(wheel, self.output / "output")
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
    @patch.object(release, "allocator", return_value={"version": "5.3.0", "lg_page": 12})
    @patch.object(release.platform, "machine", return_value="x86_64")
    def test_only_repaired_wheel_installed(self, _arch, _allocator, repair, _rpath, _platform):
        source = self.wheel("linux_x86_64")
        before = source.read_bytes()
        output = self.output / "output"

        def make_wheel(source, destination, target):
            repaired = self.wheel(target)
            with release.WheelFile(repaired, "w") as archive:
                archive.writestr("openyuanrong_datasystem-0.10.1.dist-info/WHEEL",
                                 f"Tag: {self.abi}-{self.abi}-{target}\n".encode("utf-8"))
                archive.writestr("openyuanrong_datasystem-0.10.1.dist-info/METADATA",
                                 b"Name: openyuanrong-datasystem\nVersion: 0.10.1\n")
                for name in (*release.build.CORE, "lib/libds_client_py.so", "datasystem_worker",
                             "datasystem_coordinator", "lib/libjemalloc.so.2", "cli/command.py",
                             "_build_features.py", "_build_info.py", "kv_client.py", ".commit_id"):
                    archive.writestr("yr/datasystem/" + name, b"DS_BUILD_V1=cpu;compiler=GCC 12;")
            return repaired.rename(destination / repaired.name)

        repair.side_effect = make_wheel
        self.stage(source, output)
        self.stage(source, output)
        (installed,) = output.iterdir()
        release.check_tags(source, installed, self.target)
        with release.WheelFile(installed) as archive:
            info = json.loads(archive.read("yr/datasystem/build_info.json"))
            self.assertEqual(info["platform"], self.target)
            self.assertEqual(info["built"], {"CPU": ["base"]})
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
