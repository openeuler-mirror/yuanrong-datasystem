"""Offline package checks shared by dscli and the wheel builder (stdlib only)."""

import base64
import csv
import hashlib
import json
import platform
import re
import sys
from pathlib import Path


NAME = "openyuanrong-datasystem"
MANIFEST = "build_info.json"
CORE = ("lib/libdatasystem.so", "lib/libdatasystem_worker.so")
PLUGINS = {
    "npu": ("libacl_plugin.so", "libds_hixl_plugin.so"),
    "gpu": ("libcuda_plugin.so",),
}
URMA = ("liburma.so", "liburma_ubagg.so", "liburma-udma.so")
HOST_LIBS = {
    *URMA, "liburma_common.so", "libtpsa.so", "libummu.so",
    "libascend_hal.so", "libascendcl.so", "libcann_hixl.so", "libhccl.so", "libhccl_plf.so",
    "libllm_datadist.so", "libmetadef.so", "libra.so", "libruntime.so",
}
UCX = ("libucp", "libucs", "libuct", "libuct_ib", "libuct_rdmacm")
RUNTIME = {
    "ub": ("umdk-urma-lib matching the UB driver", list(URMA)),
    "rdma": ("rdma-core >= 35.1", ["libibverbs.so.1", "librdmacm.so.1"]),
    "npu": ("CANN/HIXL >= 8.5.2 and matching HDK", ["libascendcl.so", "libcann_hixl.so", "libmetadef.so"]),
    "gpu": ("CUDA driver, CUDA runtime and NCCL matching the build", ["libcuda.so.1"]),
}
CHUNK = 1024 * 1024
KIB = 1024


def digest(path):
    with path.open("rb") as stream:
        result = hashlib.sha256()
        for block in iter(lambda: stream.read(CHUNK), b""):
            result.update(block)
        return result.hexdigest()


def capabilities(options, arch):
    features = set((options or "cpu").split(","))
    unknown = features - {"cpu", "cpu:ub", "cpu:rdma", "npu", "gpu"}
    if unknown or arch not in ("aarch64", "x86_64") or ("cpu:ub" in features and arch != "aarch64"):
        raise ValueError(f"Unsupported -X {options} on {arch}")
    built = {"CPU": ["base"]}
    for channel in ("ub", "rdma"):
        if "cpu:" + channel in features:
            built["CPU"].append(channel.upper())
    if "npu" in features:
        built["NPU"] = ["RoCE", "HCCS"]
    if "gpu" in features:
        built["GPU"] = ["CUDA"]
    return built


def compiled_capabilities(features, arch):
    return capabilities(",".join(token for token in features.split(",") if token != "mock"), arch)


def compiled(data):
    match = re.search(rb"DS_BUILD_V1=([^;]+);compiler=([^;]+);", data)
    if not match:
        raise ValueError("Missing native build marker")
    return match[1].decode(), match[2].decode()


def commit_id(data):
    match = re.search(rb"\b[0-9a-f]{7,40}\b", data)
    return match[0].decode() if match else "unknown"


def external(built):
    result = {}
    for key, (requirement, libs) in RUNTIME.items():
        if key.upper() not in built and key.upper() not in built["CPU"]:
            continue
        result[key] = {"requires": requirement, "libraries": libs}
    return result


def libraries(paths, stem):
    return sorted(p for p in paths if p.startswith("lib/") and
                  re.fullmatch(re.escape(stem) + r"\.so(?:\.\d+)*", Path(p).name))


def backend_files(paths):
    groups = {}
    for path in sorted(paths):
        if path.startswith(("lib/libuc", "lib/ucx/")):
            groups.setdefault("rdma", []).append(path)
        elif path.startswith(("_transfer_engine", "lib/libacl_plugin.", "lib/libds_hixl_plugin.")):
            groups.setdefault("npu", []).append(path)
        elif path.startswith("lib/libcuda_plugin."):
            groups.setdefault("gpu", []).append(path)
    return groups


def check_contents(info, paths):
    built = info["built"]
    required = {*CORE, "lib/libds_client_py.so", "datasystem_worker", "datasystem_coordinator",
                "kv_client.py", "_build_features.py", "_build_info.py", ".commit_id", "cli/command.py",
                "lib/libjemalloc.so.2"}
    missing = required - set(paths)
    if missing:
        raise ValueError(f"Missing package files: {sorted(missing)}")
    for device, plugins in PLUGINS.items():
        for plugin in plugins:
            if ("lib/" + plugin in paths) != (device.upper() in built):
                raise ValueError(f"Unexpected or missing plugin: {plugin}")
    for stem in UCX:
        if bool(libraries(paths, stem)) != ("RDMA" in built["CPU"]):
            raise ValueError(f"Unexpected or missing library: {stem}")
    check_host_libraries(paths)


def check_host_libraries(paths):
    for path in paths:
        name = Path(path).name
        # auditwheel may insert a hash before the .so suffix.
        if re.sub(r"(?:-[0-9a-f]+)?\.so(?:\..*)?$", ".so", name) in HOST_LIBS:
            raise ValueError(f"Unexpected bundled host library: {path}")


def validate(info, version, paths, checksum, read):
    check_contents(info, paths)
    if info["schema"] != 1 or info["name"] != NAME or info["version"] != version:
        raise ValueError(f"Package/schema mismatch: expected {NAME} {version}")
    if info["commit"] != commit_id(read(".commit_id")):
        raise ValueError("Source commit mismatch")
    if info["format"] != "whl" or not re.fullmatch(r"cp3\d+", info["abi"]):
        raise ValueError("Invalid package format or Python ABI")
    if not info["platform"].endswith("_" + info["arch"]):
        raise ValueError("Wheel platform mismatch")
    features, compiler = compiled(read(CORE[0]))
    if compiled(read(CORE[1])) != (features, compiler):
        raise ValueError("Client and worker builds differ")
    if info["compiler"] != compiler or info["mock_urma"] != ("mock" in features.split(",")):
        raise ValueError("Compiler or mock URMA mismatch")
    actual = compiled_capabilities(features, info["arch"])
    expected = capabilities(info["options"], info["arch"])
    if info["pipeline"] and not info["mock_urma"] and "UB" not in expected["CPU"]:
        expected["CPU"].insert(1, "UB")
    if info["mock_urma"] and "UB" in expected["CPU"]:
        expected["CPU"].remove("UB")
    if actual != info["built"] or actual != expected:
        raise ValueError(f"Feature mismatch: requested {expected}, compiled {actual}, manifest {info['built']}")
    if info["external"] != external(actual):
        raise ValueError("External dependencies differ from compiled backends")
    if info["backend_files"] != backend_files(info["files"]) or set(info["backend_files"]) - set(info["external"]):
        raise ValueError("Backend file list differs from compiled backends")
    for path in paths:
        if path not in info["files"]:
            raise ValueError(f"Unrecorded file: {path}")
    for path, sha in info["files"].items():
        if path not in paths:
            raise ValueError(f"Missing file: {path}")
        if sha != checksum(path):
            raise ValueError(f"SHA-256 mismatch: {path}")


def payload(path):
    path = Path(path)
    return path.name != MANIFEST and "__pycache__" not in path.parts and path.suffix != ".pyc"


def record_hash(path):
    return base64.urlsafe_b64encode(bytes.fromhex(digest(path))).decode().rstrip("=")


def installed(root, version):
    path = root / MANIFEST
    record = root.parents[1] / f"openyuanrong_datasystem-{version}.dist-info/RECORD"
    if not path.is_file():
        features = root / "_build_features.py"
        if ((features.is_file() and "BUILD_INFO_SCHEMA" in features.read_text())
                or (record.exists() and MANIFEST in record.read_text())):
            raise ValueError(f"Missing manifest: {path}")
        raise ValueError("Build information unknown (legacy package without build_info.json)")
    info = json.loads(path.read_text())
    if record.is_file():
        with record.open(newline="") as stream:
            hashes = {row[0]: row[1] for row in csv.reader(stream) if len(row) == 3}
        if hashes.get(f"yr/datasystem/{MANIFEST}") != f"sha256={record_hash(path)}":
            raise ValueError(f"RECORD checksum mismatch: {MANIFEST}")
        for name, checksum in hashes.items():
            if re.fullmatch(r"openyuanrong_datasystem[.]libs/[^/]+", name):
                lib = root.parents[1] / name
                if not lib.is_file() or checksum != f"sha256={record_hash(lib)}":
                    raise ValueError(f"Missing or corrupt library: {name}")
    paths = {p.relative_to(root).as_posix() for p in root.rglob("*") if p.is_file() and payload(p)}
    validate(info, version, paths, lambda p: digest(root / p), lambda p: (root / p).read_bytes())
    if info["arch"] != platform.machine() or info["abi"] != f"cp{sys.version_info.major}{sys.version_info.minor}":
        raise ValueError("Installed target does not match this architecture or Python ABI")
    return info


def show(info):
    def line(label, value):
        print(f"{label:15}{value}")

    line("Package", f"{NAME} {info['version']}")
    line("Format", info["format"])
    abi = info["abi"]
    line("Target", f"{info['arch']} / CPython 3.{abi[3:]} ({abi}) {info['platform']}")
    line("Build", f"{info['type']} / {info['compiler']} / commit {info['commit']}")
    allocators = info["jemalloc"]
    same = allocators["static"] == allocators["shared"]
    for kind in (["shared"] if same else ["static", "shared"]):
        allocator = allocators[kind]
        lg = allocator["lg_page"]
        page = "unknown" if lg is None else f"{(1 << lg) // KIB} KiB (lg_page={lg})"
        line("jemalloc" if same else f"jemalloc {kind}", f"{allocator['version']} / page {page}")
    line("Build options", "-X " + (info["options"] or "cpu (default)") + (" -T on" if info["pipeline"] else ""))
    print("Built")
    for device, channels in info["built"].items():
        line("  " + device, ", ".join(channels))
    if info["deps"]:
        line("Build deps", " / ".join(f"{k} {v}" for k, v in info["deps"].items()))


def show_installed(version):
    root = Path(__file__).resolve().parent
    try:
        show(installed(root, version))
        return 0
    except (ValueError, KeyError, TypeError, OSError, AttributeError) as exc:
        print(f"dscli: {exc}", file=sys.stderr)
        return 1
