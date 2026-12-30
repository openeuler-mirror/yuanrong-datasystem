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

"""Check a finished wheel without importing from the build tree."""

import argparse
import os
import subprocess
import sys
import tempfile
from pathlib import Path


def smoke_test(wheel: Path, dest: Path) -> None:
    subprocess.run([sys.executable, "-I", "-m", "pip", "--isolated", "install", "--no-index", "--no-deps",
                    "--target", dest, wheel], check=True)
    package = dest / "yr/datasystem"
    subprocess.run([sys.executable, "-I", "-S", "-c",
                    "import sys; sys.path.insert(0, sys.argv[1]); sys.argv=['dscli','--build-info']; "
                    "from yr.datasystem.cli.command import main; main()", dest], check=True)
    env = dict(os.environ, LC_ALL="C")
    env["LD_LIBRARY_PATH"] = os.pathsep.join(filter(None, [str(package / "lib"), env.get("LD_LIBRARY_PATH")]))
    binaries = [package / "datasystem_worker", package / "datasystem_coordinator", package / "dsbench_cpp"]
    for binary in [*binaries, *package.rglob("*.so*")]:
        result = subprocess.run(["ldd", binary], env=env, text=True, stdout=subprocess.PIPE,
                                stderr=subprocess.STDOUT)
        if result.returncode or "not found" in result.stdout:
            raise RuntimeError(f"Unresolved dependencies for {binary}: {result.stdout}")

    imports = "from yr.datasystem import KVClient"
    if any(package.glob("_transfer_engine*.so")):
        imports += ", TransferEngine"
    subprocess.run([sys.executable, "-I", "-S", "-c",
                    "import sys; sys.path.insert(0, sys.argv[1]); " + imports, dest], check=True)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("wheel", type=Path)
    args = parser.parse_args()
    subprocess.run(["twine", "check", "--strict", args.wheel], check=True)
    with tempfile.TemporaryDirectory() as tmp:
        smoke_test(args.wheel.resolve(), Path(tmp))
