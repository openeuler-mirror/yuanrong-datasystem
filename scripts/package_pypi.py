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

"""Repair the main DataSystem wheel before installing it in the build output."""

import argparse
import hashlib
import platform
import re
import subprocess
import tempfile
import zipfile
from email.parser import BytesParser
from pathlib import Path

from packaging.tags import Tag
from packaging.utils import parse_wheel_filename

# Device plugins use the runtime installed on the host.
DEVICE_LIBS = {
    "libascend_hal.so", "libascendcl.so", "libcann_hixl.so", "libhccl.so", "libhccl_plf.so",
    "libllm_datadist.so", "libmetadef.so", "libra.so", "libruntime.so",
    "libcuda.so", "libcudart.so", "libnccl.so",
}
PACKAGE = Path("yr/datasystem")


def main_wheel(directory: Path) -> Path:
    wheels = list(directory.glob("openyuanrong_datasystem-*.whl"))
    if len(wheels) != 1:
        raise ValueError(f"Expected one main wheel in {directory}, found {len(wheels)}")
    return wheels[0]


def release_platform() -> str:
    libc, version = platform.libc_ver()
    arch = platform.machine()
    if libc != "glibc" or not re.fullmatch(r"2\.\d+", version) or arch not in ("x86_64", "aarch64"):
        raise ValueError(f"Unsupported release host: {libc} {version} {arch}")
    return f"manylinux_{version.replace('.', '_')}_{arch}"


def check_tags(source: Path, wheel: Path, target: str) -> None:
    *identity, source_tags = parse_wheel_filename(source.name)
    *repaired_identity, tags = parse_wheel_filename(wheel.name)
    (original,) = source_tags
    expected = Tag(original.interpreter, original.abi, target)
    if (identity != repaired_identity or not re.fullmatch(r"cp3[0-9]+", original.interpreter)
            or original.abi != original.interpreter):
        raise ValueError(f"Unexpected wheel identity or ABI: {source.name} -> {wheel.name}")
    with zipfile.ZipFile(wheel) as archive:
        (metadata,) = (name for name in archive.namelist() if name.endswith(".dist-info/WHEEL"))
        embedded = BytesParser().parsebytes(archive.read(metadata)).get_all("Tag")
    if tags != {expected} or embedded != [str(expected)]:
        raise ValueError(f"Expected {expected} in filename and WHEEL, got {wheel.name} and {embedded}")


def plugin_hashes(archive: zipfile.ZipFile) -> dict[str, bytes]:
    plugins = ("libacl_plugin.so", "libcuda_plugin.so", "libds_hixl_plugin.so")
    return {name: hashlib.sha256(archive.read(name)).digest()
            for name in archive.namelist() if Path(name).name in plugins}


def repair(wheel: Path, destination: Path, target: str) -> Path:
    with zipfile.ZipFile(wheel) as archive:
        paths = [Path(name) for name in archive.namelist()]
        original = plugin_hashes(archive)
    bundled = {p.name for p in paths if p.parent == PACKAGE / "lib" and ".so" in p.name}
    forbidden = {p.name for p in paths if re.sub(r"\.so\..*$", ".so", p.name) in DEVICE_LIBS}
    if forbidden:
        raise ValueError(f"Unexpected bundled device libraries: {sorted(forbidden)}")

    # dscli loads bundled libraries from the private lib directory.
    args = ["auditwheel", "repair", "--plat", target, "--only-plat", "-w", destination]
    for name in sorted(bundled | DEVICE_LIBS | {lib + ".*" for lib in DEVICE_LIBS}):
        args.extend(["--exclude", name])
    subprocess.run([*args, wheel], check=True)
    repaired = main_wheel(destination)
    with zipfile.ZipFile(repaired) as archive:
        if plugin_hashes(archive) != original:
            raise ValueError("auditwheel modified a plugin protected by a runtime hash")
    return repaired


def check_rpaths(wheel: Path, tmp: Path) -> None:
    client = PACKAGE / "lib/libds_client_py.so"
    with zipfile.ZipFile(wheel) as archive:
        extensions = {str(client): "$ORIGIN"}
        for name in archive.namelist():
            if Path(name).match("yr/datasystem/_transfer_engine*.so"):
                extensions[name] = "$ORIGIN/lib"
        binary = tmp / "extension.so"
        for name, required in extensions.items():
            binary.write_bytes(archive.read(name))
            paths = subprocess.check_output(["patchelf", "--print-rpath", binary], text=True).strip().split(":")
            if required not in paths:
                raise ValueError(f"Missing {required} in RPATH or RUNPATH of {name}")


def stage(source: Path, output: Path) -> None:
    target = release_platform()
    output.mkdir(parents=True, exist_ok=True)
    with tempfile.TemporaryDirectory(dir=output) as tmp:
        wheel = repair(source, Path(tmp), target)
        check_tags(source, wheel, target)
        check_rpaths(wheel, Path(tmp))
        final = output / wheel.name
        wheel.replace(final)
        print(f"Installed wheel: {final}")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("wheel", type=Path)
    parser.add_argument("output", type=Path)
    args = parser.parse_args()
    stage(args.wheel, args.output)
