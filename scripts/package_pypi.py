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
import json
import os
import platform
import re
import subprocess
import sys
import tempfile
import zipfile
from email.parser import BytesParser
from pathlib import Path

from packaging.tags import Tag
from packaging.utils import parse_wheel_filename
from wheel.wheelfile import WheelFile

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "python/yr/datasystem"))
import _build_info as build

# Device plugins use the runtime installed on the host.
DEVICE_LIBS = {
    *build.HOST_LIBS,
    "libcuda.so", "libcudart.so", "libnccl.so", "libibverbs.so", "librdmacm.so",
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


def allocator(library, tmp, static, source_version):
    program = tmp / "jemalloc_probe"
    flags = ["-Dmallctl=datasystem_mallctl"] if static else []
    env = dict(os.environ, LD_LIBRARY_PATH=str(library.parent))
    env.pop("LD_PRELOAD", None)
    try:
        subprocess.run(["cc", *flags, Path(__file__).with_name("jemalloc_probe.c"), library,
                        "-pthread", "-ldl", "-lm", "-o", program], check=True)
        version, size = subprocess.check_output([program], env=env, text=True, timeout=10).split()
        page = int(size)
        if page <= 0 or (page & (page - 1)):
            raise ValueError(f"Unexpected jemalloc page size: {page}")
        # Git-less source archives can report jemalloc's placeholder version.
        detected = version.split("-")[0]
        return {"version": detected if detected != "0.0.0" else source_version or "unknown",
                "lg_page": page.bit_length() - 1}
    except (OSError, subprocess.SubprocessError, ValueError) as exc:
        print(f"jemalloc probe failed: {exc}", file=sys.stderr)
        return {"version": "unknown", "lg_page": None}


def identity(archive, wheel):
    name, version, number, tags = parse_wheel_filename(wheel.name)
    (tag,) = tags
    (metadata,) = (name for name in archive.namelist() if name.endswith(".dist-info/METADATA"))
    fields = BytesParser().parsebytes(archive.read(metadata))
    if (name != build.NAME or number or fields["Name"].replace("_", "-") != name
            or fields["Version"] != str(version) or tag.interpreter != tag.abi):
        raise ValueError(f"Unexpected distribution identity: {wheel.name}")
    return str(version), tag


def build_manifest(archive, wheel, args, tmp):
    build.check_host_libraries(archive.namelist())
    version, tag = identity(archive, wheel)

    def read(path):
        name = str(PACKAGE / path)
        # WheelFile checks RECORD before checking whether the member exists.
        try:
            entry = archive.getinfo(name)
        except KeyError as exc:
            raise ValueError(f"Missing package file in {wheel.name}: {name}") from exc
        return archive.read(entry)

    features, compiler = build.compiled(read(build.CORE[0]))
    arch = platform.machine()
    built = build.compiled_capabilities(features, arch)
    deps = {}
    if "NPU" in built:
        deps.update(CANN=args.cann or "unknown", HIXL=args.hixl or "unknown")
    if "GPU" in built:
        deps.update(CUDA="system", NCCL="system")
    if "RDMA" in built["CPU"]:
        deps["UCX"] = args.ucx
    if "UB" in built["CPU"]:
        deps["URMA"] = args.urma
    mock_urma = "mock" in features.split(",")
    if mock_urma:
        deps["URMA"] = "mock (test only)"
    shared = tmp / "libjemalloc.so.2"
    shared.write_bytes(read("lib/libjemalloc.so.2"))
    info = {
        "schema": 1, "name": build.NAME, "version": version, "format": "whl",
        "platform": tag.platform, "abi": tag.abi, "arch": arch,
        "type": args.build_type, "compiler": compiler, "commit": build.commit_id(read(".commit_id")),
        "options": args.features, "mock_urma": mock_urma, "pipeline": args.pipeline.lower() == "on",
        "built": built, "deps": deps, "external": build.external(built),
        "jemalloc": {"static": allocator(args.jemalloc, tmp, True, args.jemalloc_version),
                     "shared": allocator(shared, tmp, False, args.jemalloc_version)},
        "files": {},
    }
    for path in archive.namelist():
        if path.startswith(str(PACKAGE) + "/") and not path.endswith("/"):
            relative = Path(path).relative_to(PACKAGE).as_posix()
            if build.payload(relative):
                info["files"][relative] = hashlib.sha256(read(relative)).hexdigest()
    info["backend_files"] = build.backend_files(info["files"])
    build.validate(info, version, info["files"], info["files"].__getitem__, read)
    for device, plugins in build.PLUGINS.items():
        if device.upper() not in built:
            continue
        for plugin in plugins:
            expected = info["files"]["lib/" + plugin].encode()
            if not any(expected in read(core) for core in build.CORE):
                raise ValueError(f"Packaged {plugin} does not match the compiled loader hash")
    return info


def stage(args) -> None:
    source, output = args.wheel, args.output
    target = release_platform()
    output.mkdir(parents=True, exist_ok=True)
    with tempfile.TemporaryDirectory(dir=output) as tmp:
        tmp = Path(tmp)
        wheel = repair(source, tmp, target)
        check_tags(source, wheel, target)
        check_rpaths(wheel, tmp)
        staged = tmp / "final" / wheel.name
        staged.parent.mkdir()
        with WheelFile(wheel) as archive, WheelFile(staged, "w") as result:
            info = build_manifest(archive, wheel, args, tmp)
            for entry in archive.infolist():
                if entry.filename != archive.record_path and not entry.is_dir():
                    result.writestr(entry, archive.read(entry.filename))
            result.writestr(str(PACKAGE / build.MANIFEST), (json.dumps(info, indent=2) + "\n").encode("utf-8"))
        final = staged.replace(output / wheel.name)
        print(f"Installed wheel: {final}")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("wheel", type=Path)
    parser.add_argument("output", type=Path)
    parser.add_argument("--features", default="")
    parser.add_argument("--build-type", required=True)
    parser.add_argument("--pipeline", default="off")
    parser.add_argument("--jemalloc", type=Path, required=True)
    parser.add_argument("--jemalloc-version")
    parser.add_argument("--hixl")
    parser.add_argument("--cann")
    parser.add_argument("--ucx")
    parser.add_argument("--urma", default="system")
    stage(parser.parse_args())
