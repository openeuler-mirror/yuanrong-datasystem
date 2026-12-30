"""Packaging contract tests; no hardware, worker or installed package required."""

import contextlib
import hashlib
import io
import json
import os
import platform
import shutil
import subprocess
import sys
import tempfile
import unittest
import zipfile
from pathlib import Path
from unittest.mock import patch

from scripts.package_pypi import build


ROOT = Path(__file__).resolve().parents[2]


class FeatureTest(unittest.TestCase):
    def normalize(self, features="", arch="aarch64", mode="off", mock="off", system="cmake", url="", sha=""):
        script = """
            set -e
            source scripts/build_common.sh
            init_default_opts
            has_urma_runtime_lib() { return 1; }
            BUILD_FEATURES=$1; RUN_TESTS=$3; BUILD_WITH_URMA_MOCK=$4; BUILD_SYSTEM=$5
            uname() { echo "$test_arch"; }
            test_arch=$2
            normalize_build_options
            echo "$BUILD_WITH_URMA $BUILD_WITH_RDMA $BUILD_HETERO_NPU $BUILD_HETERO_GPU $BUILD_WITH_URMA_MOCK"
        """
        return subprocess.run(["bash", "-c", script, "test", features, arch, mode, mock, system],
                              cwd=ROOT, capture_output=True, text=True,
                              env=dict(os.environ, URMA_PKG_URL=url, URMA_PKG_SHA256=sha))

    def test_feature_union(self):
        for options, expected in [
            ("", "off off off off off"), ("cpu", "off off off off off"), ("gpu", "off off off on off"),
            ("npu,gpu", "off off on on off"), ("cpu:ub", "on off off off off"),
            ("cpu:ub,cpu:rdma,npu", "on on on off off"), ("npu,cpu:rdma,cpu,cpu:ub,npu", "on on on off off"),
        ]:
            with self.subTest(options=options):
                result = self.normalize(options)
                self.assertEqual(result.stdout.strip(), expected, result.stderr)
        self.assertEqual(self.normalize("npu", "x86_64").stdout.strip(), "off off on off off")

    def test_invalid_requests_fail_before_build(self):
        for options in ("cpu:ub", "npu:ub", "ub", "cpu,,npu", ",cpu", "cpu,", "cpu:unknown", "gpu\ncpu"):
            self.assertNotEqual(self.normalize(options, "x86_64").returncode, 0, options)
        self.assertNotEqual(self.normalize("cpu:ub", mock="on").returncode, 0)
        self.assertNotEqual(self.normalize("cpu:rdma", system="bazel").returncode, 0)
        for flag in ("-M", "-A", "-D"):
            result = subprocess.run(["bash", "build.sh", flag, "on", "-h"], cwd=ROOT, capture_output=True)
            self.assertNotEqual(result.returncode, 0)

    def test_mock_fallback_only_for_tests(self):
        self.assertEqual(self.normalize("cpu:ub", mode="build").stdout.splitlines()[-1], "off off off off on")
        download = self.normalize("cpu:ub", mode="build", url="file:///sdk.zip", sha="a" * 64)
        self.assertEqual(download.stdout.strip(), "on off off off off", download.stderr)
        self.assertEqual(self.normalize("cpu:ub").stdout.strip(), "on off off off off")
        self.assertEqual(self.normalize(mock="on", arch="x86_64").stdout.strip(), "off off off off on")


class JemallocConfigTest(unittest.TestCase):
    def test_default_and_overrides_in_same_build_tree(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        root = Path(tmp.name)
        (root / "CMakeLists.txt").write_text("""
cmake_minimum_required(VERSION 3.14.1...3.28)
project(jemalloc_test NONE)
list(APPEND CMAKE_MODULE_PATH "${DS_ROOT}/cmake/modules")
function(add_thirdparty_lib name)
    set(page "auto")
    if ("${ARGN}" MATCHES "--with-lg-page=([^;]*)")
        set(page "${CMAKE_MATCH_1}")
    endif()
    set(prefix "${CMAKE_BINARY_DIR}/${name}-${page}")
    file(MAKE_DIRECTORY "${prefix}/include/jemalloc" "${prefix}/lib")
    file(TOUCH "${prefix}/include/jemalloc/jemalloc.h" "${prefix}/lib/libjemalloc.a"
               "${prefix}/lib/libjemalloc_pic.a" "${prefix}/lib/libjemalloc.so")
    set(${name}_ROOT "${prefix}" PARENT_SCOPE)
endfunction()
include("${DS_ROOT}/cmake/external_libs/jemalloc.cmake")
file(WRITE "${CMAKE_BINARY_DIR}/selected"
    "${JEMALLOC_INCLUDE_DIR};${JEMALLOC_STATIC_LIBRARY};${JEMALLOC_PIC_LIBRARY};${JEMALLOC_SHARED_LIBRARY}")
""")
        for value, expected in ((None, "auto"), ("16", 16), ("", "auto"), ("12", 12), (None, "auto")):
            with self.subTest(value=value):
                env = os.environ.copy()
                env.pop("DS_JEMALLOC_LG_PAGE", None)
                if value is not None:
                    env["DS_JEMALLOC_LG_PAGE"] = value
                subprocess.run(["cmake", "-S", root, "-B", root / "build", f"-DDS_ROOT={ROOT}"],
                               env=env, check=True, stdout=subprocess.DEVNULL)
                paths = (root / "build/selected").read_text().split(";")
                for path, name in zip(paths, ("Jemalloc", "Jemalloc", "Jemalloc", "JemallocShared")):
                    self.assertIn(f"{name}-{expected}", Path(path).parts)


class UrmaPackageTest(unittest.TestCase):
    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.root = Path(tmp.name)
        self.build = self.root / "build"
        self.system = self.root / "system"
        header = self.system / "include/ub/umdk/urma/urma_api.h"
        header.parent.mkdir(parents=True)
        header.write_text("system")
        (self.root / "CMakeLists.txt").write_text("""
cmake_minimum_required(VERSION 3.14.1...3.28)
project(urma_test NONE)
list(APPEND CMAKE_MODULE_PATH "${DS_ROOT}/cmake/modules")
include("${DS_ROOT}/cmake/util.cmake")
include("${DS_ROOT}/cmake/external_libs/urma.cmake")
file(READ "${URMA_INCLUDE_DIR}/ub/umdk/urma/urma_api.h" header)
file(WRITE "${CMAKE_BINARY_DIR}/selected" "${header}")
configure_file("${DS_ROOT}/cmake/scripts/PackageDatasystem.cmake.in" PackageDatasystem.cmake @ONLY)
""")

    def archive(self, name):
        path = self.root / f"{name}.zip"
        with zipfile.ZipFile(path, "w") as z:
            z.writestr(f"{name}/include/urma_api.h", name)
        return path.as_uri(), hashlib.sha256(path.read_bytes()).hexdigest()

    def configure(self, url="", sha="", *options, error=None):
        result = subprocess.run(["cmake", "-S", self.root, "-B", self.build, f"-DDS_ROOT={ROOT}",
                                 f"-DCMAKE_PREFIX_PATH={self.system}", *options],
                                env=dict(os.environ, URMA_PKG_URL=url, URMA_PKG_SHA256=sha),
                                stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True)
        if error:
            self.assertNotEqual(result.returncode, 0, result.stdout)
            self.assertIn(error, result.stdout)
            return
        self.assertEqual(result.returncode, 0, result.stdout)
        return (self.build / "selected").read_text().splitlines()

    def test_environment_selects_sdk_on_each_configure(self):
        for name in ("system", "first", "second", "system"):
            with self.subTest(source=name):
                url, sha = ("", "") if name == "system" else self.archive(name)
                self.assertEqual(self.configure(url, sha), [name])
                script = (self.build / "PackageDatasystem.cmake").read_text()
                self.assertIn(f"--urma=downloaded ({name}.zip)" if url else "--urma=system", script)
                if url:
                    self.assertNotIn(url, script)
                    self.assertNotIn(url, (self.build / "CMakeCache.txt").read_text(errors="replace"))

    def test_package_script_omits_url_secrets(self):
        (self.root / "CMakeLists.txt").write_text("""
cmake_minimum_required(VERSION 3.14.1...3.28)
project(url_test NONE)
list(APPEND CMAKE_MODULE_PATH "${DS_ROOT}/cmake/modules")
function(download_lib_pkg name url sha)
    set(urma_pkg_SOURCE_DIR "${CMAKE_PREFIX_PATH}" PARENT_SCOPE)
endfunction()
include("${DS_ROOT}/cmake/external_libs/urma.cmake")
file(WRITE "${CMAKE_BINARY_DIR}/selected" "${DS_URMA_SOURCE}")
""")
        url = "https://user:secret@example.com/private/urma-1.tar.gz?token=secret#fragment"
        self.assertEqual(self.configure(url, "a" * 64), ["downloaded (urma-1.tar.gz)"])

    def test_core_rejects_direct_or_unresolved_urma_calls(self):
        library = self.root / "liburma.so.0"
        core = self.root / "core.so"
        cc = ["cc", "-shared", "-fPIC", "-x", "c", "-", "-x", "none"]
        subprocess.run([*cc, "-Wl,-soname,liburma.so.0", "-o", library],
                       input=b"int urma_init(void) { return 0; }", check=True)
        audit = ROOT / "cmake/tests/check_datasystem_cann_needed.cmake"
        caller = b"extern int urma_init(void); int call(void) { return urma_init(); }"
        for args, message in (([library], "directly depends"), ([], "undefined UMDK symbol"),
                              (["-Wl,--no-as-needed", library], "directly depends")):
            with self.subTest(message=message):
                subprocess.run([*cc, *args, "-o", core], check=True,
                               input=b"" if "-Wl,--no-as-needed" in args else caller)
                result = subprocess.run(["cmake", f"-DELF_FILE={core}", "-P", audit], text=True,
                                        stdout=subprocess.PIPE, stderr=subprocess.STDOUT)
                self.assertNotEqual(result.returncode, 0, result.stdout)
                self.assertIn(message, " ".join(result.stdout.split()))

    def test_explicit_cache_pair_overrides_environment(self):
        url, sha = self.archive("explicit")
        selected = self.configure(*self.archive("env"), f"-DURMA_PKG_URL={url}", f"-DURMA_PKG_SHA256={sha}")
        self.assertEqual(selected[0], "explicit")

    def test_invalid_download_never_falls_back_to_system(self):
        url, sha = self.archive("env")
        self.configure(url, error="URMA_PKG_SHA256")
        self.configure(sha=sha, error="URMA_PKG_URL")
        self.configure(url, "not-a-digest", error="URMA_PKG_SHA256")
        self.configure(url, "a" * 64, error="hash")


class AscendPackageTest(unittest.TestCase):
    def test_package_records_independent_toolkit_and_hixl_versions(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        root = Path(tmp.name)
        sdk = root / "ascend"
        for name in ("include/acl/acl.h", "include/acl/acl_rt.h", "lib64/libascendcl.so", "lib64/libhccl.so",
                     "include/version/hixl_version.h", "lib64/libcann_hixl.so"):
            path = sdk / name
            path.parent.mkdir(parents=True, exist_ok=True)
            path.touch()
        (root / "CMakeLists.txt").write_text("""
cmake_minimum_required(VERSION 3.14.1...3.28)
project(ascend_test NONE)
list(APPEND CMAKE_MODULE_PATH "${DS_ROOT}/cmake/modules")
include("${DS_ROOT}/cmake/external_libs/ascend.cmake")
configure_file("${DS_ROOT}/cmake/scripts/PackageDatasystem.cmake.in" package.cmake @ONLY)
""")
        for name, version in (("version.info", "Version=9.0.0"), ("ascend_toolkit_install.info", "version=8.5.RC1")):
            with self.subTest(name=name):
                sdk = shutil.copytree(root / "ascend", root / name.replace(".", "_"))
                hixl = "9.1.0" if name == "version.info" else "8.5.2"
                (sdk / "include/version/hixl_version.h").write_text(f'#define HIXL_VERSION_STR "{hixl}"\n')
                (sdk / name).write_text(version + "\n")
                subprocess.run(["cmake", "-S", root, "-B", root / "build", f"-DDS_ROOT={ROOT}"],
                               env=dict(os.environ, ASCEND_HOME_PATH=str(sdk)), check=True,
                               stdout=subprocess.DEVNULL)
                script = (root / "build/package.cmake").read_text()
                self.assertIn("--cann=" + version.split("=")[1], script)
                self.assertIn("--hixl=" + hixl, script)
                cache = (root / "build/CMakeCache.txt").read_text()
                for key in ("ASCEND_LIBRARY", "ASCEND_INCLUDE_DIR", "CANN_HIXL_LIBRARY"):
                    kind = "PATH" if key.endswith("DIR") else "FILEPATH"
                    self.assertIn(f"{key}:{kind}={sdk}/", cache)


class ManifestTest(unittest.TestCase):
    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.root = Path(tmp.name) / "yr/datasystem"
        self.path = self.root / build.MANIFEST
        self.info = {
            "schema": 1, "name": build.NAME, "version": "1.0", "format": "whl", "options": "",
            "arch": platform.machine(), "abi": f"cp3{sys.version_info.minor}",
            "platform": "manylinux_2_35_" + platform.machine(), "compiler": "GCC 12", "type": "Release",
            "commit": "1234567", "mock_urma": False, "pipeline": False, "built": {"CPU": ["base"]},
            "external": {}, "deps": {}, "files": {},
            "jemalloc": {"static": {"version": "5.3.0", "lg_page": 12}, "shared": {"version": "5.3.0", "lg_page": 16}},
        }
        for name in (*build.CORE, "lib/libds_client_py.so", "datasystem_worker", "datasystem_coordinator",
                     "kv_client.py", "_build_features.py", "_build_info.py", "cli/command.py", "lib/libjemalloc.so.2"):
            self.add(name)
        self.add(".commit_id", "1234567")

    def add(self, name, data="DS_BUILD_V1=cpu;compiler=GCC 12;"):
        path = self.root / name
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(data)
        self.info["files"][name] = build.digest(path)

    def installed(self):
        self.info["backend_files"] = build.backend_files(self.info["files"])
        self.path.write_text(json.dumps(self.info))
        return build.installed(self.root, "1.0")

    def test_default_and_split_allocators(self):
        output = io.StringIO()
        with contextlib.redirect_stdout(output):
            build.show(self.installed())
        for text in ("cpu (default)", "4 KiB", "64 KiB", "CPU", "base"):
            self.assertIn(text, output.getvalue())
        self.assertNotIn("NPU", output.getvalue())

    def test_worker_mismatch(self):
        self.add(build.CORE[1], "DS_BUILD_V1=cpu,npu;compiler=GCC 12;")
        with self.assertRaisesRegex(ValueError, "differ"):
            self.installed()

    def test_requested_but_not_compiled(self):
        self.info["options"] = "npu"
        with self.assertRaisesRegex(ValueError, "Feature mismatch"):
            self.installed()

    def test_mock_does_not_advertise_ub(self):
        for name in build.CORE:
            self.add(name, "DS_BUILD_V1=mock,cpu;compiler=GCC 12;")
        self.info["mock_urma"] = True
        info = self.installed()
        self.assertEqual(info["built"], {"CPU": ["base"]})
        self.assertTrue(info["mock_urma"])

    def test_full_features_and_system_urma(self):
        options = "cpu:ub,cpu:rdma,npu"
        self.info.update(arch="aarch64", options=options, platform="manylinux_2_35_aarch64")
        built = build.capabilities(options, "aarch64")
        self.assertEqual(built, {"CPU": ["base", "UB", "RDMA"], "NPU": ["RoCE", "HCCS"]})
        self.info.update(built=built, external=build.external(built),
                         deps={"CANN": "9.0.0", "HIXL": "9.1.0", "UCX": "1.18.0", "URMA": "system"})
        for name in build.CORE:
            self.add(name, f"DS_BUILD_V1=cpu,{options};compiler=GCC 12;")
        for lib in build.UCX:
            self.add(f"lib/{lib}.so.0")
        for plugin in build.PLUGINS["npu"]:
            self.add("lib/" + plugin)
        with patch.object(platform, "machine", return_value="aarch64"):
            with contextlib.redirect_stdout(io.StringIO()) as output:
                build.show(self.installed())
            self.assertIn("Build deps", output.getvalue())
            self.assertIn("CANN 9.0.0 / HIXL 9.1.0 / UCX 1.18.0 / URMA system", output.getvalue())
            self.assertNotIn("Host deps", output.getvalue())
            for dep in self.info["external"].values():
                self.assertNotIn(dep["requires"], output.getvalue())
            for lib in (*build.HOST_LIBS, "liburma-deadbeef.so"):
                with self.subTest(lib=lib):
                    path = f"lib/{lib}.0"
                    self.add(path)
                    with self.assertRaisesRegex(ValueError, "bundled host library"):
                        self.installed()
                    (self.root / path).unlink()
                    del self.info["files"][path]

    def test_auditwheel_libs(self):
        self.installed()
        lib = self.root.parents[1] / "openyuanrong_datasystem.libs/libextra.so"
        lib.parent.mkdir()
        lib.write_bytes(b"extra")
        record = self.root.parents[1] / "openyuanrong_datasystem-1.0.dist-info/RECORD"
        record.parent.mkdir()
        record.write_text("".join(f"{p.relative_to(self.root.parents[1])},sha256={build.record_hash(p)},\n"
                                  for p in (self.path, lib)))
        build.installed(self.root, "1.0")
        lib.write_bytes(b"corrupt")
        with self.assertRaisesRegex(ValueError, "libextra.so"):
            build.installed(self.root, "1.0")
        lib.unlink()
        with self.assertRaisesRegex(ValueError, "libextra.so"):
            build.installed(self.root, "1.0")

    def test_legacy_missing_corrupt_and_wrong_version(self):
        with self.assertRaisesRegex(ValueError, "unknown"):
            build.installed(self.root, "1.0")
        record = self.root.parents[1] / "openyuanrong_datasystem-1.0.dist-info/RECORD"
        record.parent.mkdir()
        record.write_text("yr/datasystem/build_info.json,sha256=fake,1")
        with self.assertRaisesRegex(ValueError, "Missing manifest"):
            build.installed(self.root, "1.0")
        record.unlink()
        self.info["version"] = "0.9"
        with self.assertRaisesRegex(ValueError, "mismatch"):
            self.installed()
        self.info["version"] = "1.0"
        (self.root / "kv_client.py").write_text("corrupt")
        with self.assertRaisesRegex(ValueError, "SHA-256 mismatch: kv_client.py"):
            self.installed()
        (self.root / "kv_client.py").unlink()
        with self.assertRaisesRegex(ValueError, "Missing package files"):
            self.installed()

    def test_build_info_is_offline_and_reports_corruption(self):
        self.installed()
        with patch.object(build, "__file__", str(self.root / "_build_info.py")), patch.object(subprocess, "run") as run:
            with contextlib.redirect_stdout(io.StringIO()) as output:
                self.assertEqual(build.show_installed("1.0"), 0)
            self.assertIn("cpu (default)", output.getvalue())
            (self.root / "kv_client.py").write_text("corrupt")
            with contextlib.redirect_stderr(io.StringIO()) as errors:
                self.assertNotEqual(build.show_installed("1.0"), 0)
            self.assertIn("SHA-256 mismatch: kv_client.py", errors.getvalue())
            run.assert_not_called()
