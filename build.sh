#!/bin/bash
# Copyright (c) Huawei Technologies Co., Ltd. 2022. All rights reserved.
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

set -e
source /etc/profile.d/*.sh

readonly USAGE="
Usage: bash build.sh [-h] [-r] [-d] [-b cmake|bazel] [-c off/on/html] [-t off|build|run] [-s on|off] [-j <thread_num>]
                     [-p on|off] [-S address|thread|undefined|address_undefined|off] [-o <install dir>] [-u <thread_num>]
                     [-B <build_dir>] [-J on|off] [-P on/off] [-G on/off] [-v <version>] [-X <features>]
                     [-T on/off] [-U on/off] [-l <llt_label>] [-i on/off] [-n on/off] [-x on/off] [--stream-cache on/off]

Options:
    -h Output this help and exit.
    -r Release mode, default mode.
    -d Debug mode.
    -b Select build system: cmake or bazel, default: cmake.
    -B Specifies the directory where the compilation process content is stored. If this parameter is specified,
       an empty directory is recommended to prevent other files from being deleted, default is './build'.
    -o Set the output path of the compilation result. If this parameter is specified, an empty directory
       is recommended to prevent other files from being deleted, default is './output'.
    -j Set the number of threads for compiling source code and compiling open source software, default is 8.
    -i Incremental compilation, choose from: on/off, default: off. (cmake only)
    -n Use Ninja to speed up compilation, the default is to compile using Unix Makefiles, choose from: on/off, default: off. (cmake only)
    --stream-cache on/off Build StreamCache, default: off.

    For multiple programming languages:
    -J Build Java api client, choose from: on/off, default: off.
    -P Build Python sdk, choose from: on/off/<python_root_dir>, default: on. Accepts on (default) to auto-detect a Python
       version from the system environment, off to disable the build, or a <python_root_dir> path to prioritize the Python
       at that specified location for search.
    -G Build Go sdk, choose from: on/off, default: off.
    -v Specified version.The default value is using 'cat ./VERSION'.
    -X Comma-separated features, e.g. cpu:ub,cpu:rdma,npu. CPU base is always included.
       cpu      = CPU base (default)
       cpu:ub   = host URMA (aarch64 only)
       cpu:rdma = host UCX (CMake only)
       npu      = Ascend RoCE and HCCS (CMake only, CANN/HIXL required)
       gpu      = CUDA (CMake only; use gpu,npu for both devices)
    -T Compiles the code for os pipeline h2d feature in kvclient. The options are on and off. The default value is 'off'.

    For communication layer
    cpu:ub uses the system URMA SDK by default. See URMA_PKG_URL and URMA_PKG_SHA256 below.
    cpu:rdma
       Notes for compiling and running with RDMA support:
       1. An RDMA-capable NIC and its driver must be installed and properly configured.
       2. The RDMA userspace libraries (libibverbs, librdmacm) from rdma-core must be installed.
    -U Build with a local shm+UDS mock URMA backend (no SDK / hardware needed, for dev/CI/coverage).
       Mutually exclusive with cpu:ub. Default: off. Adds the USE_URMA_MOCK compile definition.

    For debug code:
    -p Generate perf point logs, choose from: on/off, default: off.
    -s Use strip tool to export the symbol table as sym and erase symbols based on it, choose from: on/off,
       default: on.
    -S Use Google Sanitizers tools to detect bugs. Choose from off/address/thread/undefined/address_undefined,
       if set the value to 'address' enable AddressSanitizer,
       if set the value to 'thread' enable ThreadSanitizer,
       if set the value to 'undefined' enable UndefinedBehaviorSanitizer,
       if set the value to 'address_undefined' enable both AddressSanitizer and UndefinedBehaviorSanitizer
           (the two runtimes share libasan/libubsan and are designed by GCC/Clang to coexist; TSan is mutually
           exclusive with both and cannot be combined),
       default off.
    -x Support jemalloc memory profiling.

    For testcase:
    -c Build coverage, choose from: off/on/html, default: off.
    -u CTest run the testcases in parallel using the given number of jobs, default is 8.
    -t Compiling or running testcases, default off. Choose from: off/build/run/run_except_cpp/run_cases/run_cpp/run_java/run_python/run_example.
       Field 'off' indicates that testcases are not compiled and executed.
       Field 'build' indicates that testcases are compiled but not run.
       Field 'run' indicates that testcases are compiled and run.
       Field 'run_except_cpp' indicates that testcases are run, except cpp ut.
       Field 'run_cases' indicates that only testcases are run.
       Field 'run_cpp' indicates that only cpp testcases are run.
       Field 'run_java' indicates that only java testcases are run.
       Field 'run_python' indicates that only python testcases are run.
       Field 'run_example' indicates that only example testcases are run.
    -l The label of testcases, effective when '-t run/run_cases/run_cpp', default: level*.
       Regular expression: object*/ut*/st*/level*, example: object/ut/st/level0/level1.
    -m The timeout period of testcases, the unit is second, default: 40.

Environment:
1) DS_JEMALLOC_LG_PAGE: Explicitly sets the page size used by jemalloc. Page size = 2^\${DS_JEMALLOC_LG_PAGE} bytes.
    When unset or empty, jemalloc detects the page size on the build host.
    For official packages, set DS_JEMALLOC_LG_PAGE=16 (64 KiB) for both static and shared libraries.
2) DS_OPENSOURCE_DIR: Specifies a directory to cache the opensource compilation result.
    Cache the compilation result to speed up the compilation. Default: /tmp/{sha256(pwd)}/
3) DS_VERSION: Customize a version number during compilation.
4) DS_PACKAGE: If specified, third-party libs for the path provided by this variable will be compiled, for
    version build only.
5) CTEST_OUTPUT_ON_FAILURE: Boolean environment variable that controls if the sdk output should be logged for
    failed tests. Set the value to 1, True, or ON to enable output on failure.
6) URMA_PKG_URL and URMA_PKG_SHA256: Set both to use a verified URMA SDK archive with -X cpu:ub.
    CMake test builds with an explicit archive do not fall back to mock URMA.

Example:
1) Compile a release version and export compilation result to the output directory.
  $ bash build.sh
2) Compile using bazel build system.
  $ bash build.sh -b bazel
3) Compile a debug version with bazel.
  $ bash build.sh -b bazel -d
"

readonly BASE_DIR=$(dirname "$(readlink -f "$0")")
readonly DATASYSTEM_DIR="${BASE_DIR}"

export PATH=$PATH:${BASE_DIR}/scripts/modules

# Source common functions
source "${DATASYSTEM_DIR}/scripts/build_common.sh"

# Source llt_util.sh for test utilities (start_all, stop_all, etc.)
. llt_util.sh

function main() {
  if [[ x"$1" == "xclean" ]]; then
    clean_dirs
    exit 0
  fi
  init_default_opts
  TRANSFER_ENGINE_ENABLE_HIXL="off"
  set_datasystem_version
  local logical_cpu_cout
  logical_cpu_cout=$(cat /proc/cpuinfo | grep "processor" | wc -l)
  if [[ "${logical_cpu_cout}" == "0" ]]; then
    echo "Can't get logical cpu count, set to default 16"
    logical_cpu_cout=16
  fi
  while getopts 'hdro:j:t:u:c:e:p:s:l:i:n:B:F:S:J:G:P:v:X:R:C:U:x:m:T:b:-:' OPT; do
    case "${OPT}" in
    -)
      case "${OPTARG}" in
      stream-cache)
        if [[ "${OPTIND}" -gt "$#" ]]; then
          echo -e "Option --stream-cache requires on or off."
          echo -e "${USAGE}"
          exit 1
        fi
        BUILD_STREAM_CACHE="${!OPTIND}"
        check_on_off "${BUILD_STREAM_CACHE}" "-stream-cache"
        OPTIND=$((OPTIND + 1))
        ;;
      *)
        echo -e "Invalid option --${OPTARG}"
        echo -e "${USAGE}"
        exit 1
        ;;
      esac
      ;;
    d)
      BUILD_TYPE="Debug"
      ;;
    r)
      BUILD_TYPE="Release"
      ;;
    b)
      if [[ "${OPTARG}" != "cmake" && "${OPTARG}" != "bazel" ]]; then
        echo -e "Invalid value ${OPTARG} for option -b, choose from cmake or bazel"
        echo -e "${USAGE}"
        exit 1
      fi
      BUILD_SYSTEM="${OPTARG}"
      ;;
    o)
      INSTALL_DIR=$(realpath -m "${OPTARG}")
      ;;
    B)
      BUILD_DIR=$(realpath -m "${OPTARG}")
      ;;
    t)
      if [[ "X${OPTARG}" != "Xoff" && "X${OPTARG}" != "Xbuild" && "X${OPTARG}" != "Xrun" && "X${OPTARG}" != "Xrun_except_cpp" &&
        "X${OPTARG}" != "Xrun_cases" && "X${OPTARG}" != "Xrun_cpp" && "X${OPTARG}" != "Xrun_java" && "X${OPTARG}" != "Xrun_python" &&
        "X${OPTARG}" != "Xrun_example" ]]; then
        echo -e "Invalid value ${OPTARG} for option -t"
        echo -e "${USAGE}"
        exit 1
      fi
      RUN_TESTS="${OPTARG}"
      ;;
    j)
      check_number "${OPTARG}" j
      BUILD_THREAD_NUM="${OPTARG}"
      TRANSFER_ENGINE_BUILD_THREAD_NUM="${OPTARG}"
      if [ ${OPTARG} -gt $logical_cpu_cout ]; then
        echo -e "-- [Warning] The -j $BUILD_THREAD_NUM is over the max logical cpu count($logical_cpu_cout), set BUILD_THREAD_NUM & TRANSFER_ENGINE_BUILD_THREAD_NUM to ($logical_cpu_cout)."
        BUILD_THREAD_NUM="$logical_cpu_cout"
        TRANSFER_ENGINE_BUILD_THREAD_NUM="$logical_cpu_cout"
      fi
      ;;
    u)
      check_number "${OPTARG}" u
      TEST_PARALLEL_JOBS="${OPTARG}"
      if [ ${OPTARG} -gt $logical_cpu_cout ]; then
        echo -e "-- [Warning] The -u $TEST_PARALLEL_JOBS is over the max logical cpu count($logical_cpu_cout), set TEST_PARALLEL_JOBS to ($logical_cpu_cout)."
        TEST_PARALLEL_JOBS="$logical_cpu_cout"
      fi
      ;;
    c)
      if [ "${OPTARG}" == "off" ]; then
        echo -e "Do not compile coverage reports."
      elif [ "${OPTARG}" == "on" ]; then
        BUILD_COVERAGE="on"
      elif [ "${OPTARG}" == "html" ]; then
        BUILD_COVERAGE="on"
        GEN_HTML_COVERAGE="on"
      else
        echo -e "Invalid value ${OPTARG} for option -c, choose from off/on/html"
        echo -e "${USAGE}"
        exit 1
      fi
      ;;
    s)
      check_on_off "${OPTARG}" s
      ENABLE_STRIP=${OPTARG}
      ;;
    F)
      echo "Should not set -F on"
      ;;
    S)
      check_sanitizers "${OPTARG}" S
      USE_SANITIZER="${OPTARG}"
      ;;
    P)
      if [ "${OPTARG}" == "off" ] || [ "${OPTARG}" == "on" ]; then
        PACKAGE_PYTHON="${OPTARG}"
        PYTHON_ROOT_DIR=""
      elif [[ -d "${OPTARG}" ]]; then
        PACKAGE_PYTHON="on"
        PYTHON_ROOT_DIR="${OPTARG}"
      else
        echo -e "Invalid value ${OPTARG} for option -P, choose from off, on or <python_root_dir>. If specifying <python_root_dir>, ensure the path exists."
        echo -e "${USAGE}"
        exit 1
      fi
      ;;
    G)
      check_on_off "${OPTARG}" G
      PACKAGE_GO=${OPTARG}
      ;;
    p)
      check_on_off "${OPTARG}" p
      ENABLE_PERF="${OPTARG}"
      ;;
    J)
      check_on_off "${OPTARG}" J
      PACKAGE_JAVA="${OPTARG}"
      ;;
    U)
      check_on_off "${OPTARG}" U
      BUILD_WITH_URMA_MOCK="${OPTARG}"
      ;;
    h)
      echo -e "${USAGE}"
      exit 0
      ;;
    v)
      echo "${OPTARG}" > "${BASE_DIR}/VERSION"
      ;;
    X)
      [[ -z "$BUILD_FEATURES" && -n "$OPTARG" ]] || go_die "Specify one non-empty -X list"
      BUILD_FEATURES="${OPTARG}"
      ;;
    T)
      check_on_off "${OPTARG}" T
      BUILD_PIPLN_H2D="${OPTARG}"
      ;;
    l)
      check_labels "${OPTARG}" l
      LLT_LABELS=${OPTARG}
      ;;
    i)
      check_on_off "${OPTARG}" i
      BUILD_INCREMENT=${OPTARG}
      ;;
    n)
      check_on_off "${OPTARG}" n
      BUILD_WITH_NINJA=${OPTARG}
      ;;
    x)
      check_on_off "${OPTARG}" x
      SUPPORT_JEPROF=${OPTARG}
      ;;
    m)
      check_number "${OPTARG}" m
      LLT_TIMEOUT_S=${OPTARG}
      ;;
    ?)
      echo -e "${USAGE}"
      exit 1
      ;;
    esac
  done

  shift $(($OPTIND - 1))
  if [[ -n "$1" ]]; then
    echo -e "Invalid parameter $1"
    echo -e "${USAGE}"
    exit 1
  fi

  local start_time_s
  local end_time_s
  local sumTime
  start_time_s=$(date +%s)
  normalize_build_options
  if is_on "${BUILD_HETERO_NPU}" && ! check_ascend_env; then
    go_die "NPU requested but CANN toolkit not found. Set ASCEND_HOME_PATH or omit npu."
  fi
  if [[ "${BUILD_SYSTEM}" == "cmake" ]] && is_on "${BUILD_HETERO}" && is_on "${BUILD_HETERO_NPU}"; then
    TRANSFER_ENGINE_ENABLE_HIXL="on"
  fi
  echo -e "-- Build system: ${BUILD_SYSTEM}"

  if is_on "${PACKAGE_PYTHON}" && [[ "${RUN_TESTS}" =~ ^(off|build|run)$ ]]; then
    local tool
    if [[ -n "${PYTHON_ROOT_DIR}" ]]; then
      export PATH="$PATH:$(readlink -f "${PYTHON_ROOT_DIR}")/bin"
    fi
    for tool in auditwheel patchelf; do
      command -v "${tool}" >/dev/null || go_die "Missing ${tool}. Run python3 -m pip install -r scripts/requirements-wheel.txt"
    done
  fi

  # Dispatch to build system
  if [[ "${BUILD_SYSTEM}" == "cmake" ]]; then
    source "${DATASYSTEM_DIR}/scripts/build_cmake.sh"
    if [[ "${RUN_TESTS}" == "off" || "${RUN_TESTS}" == "build" || "${RUN_TESTS}" == "run" ]]; then
      build_datasystem_cmake
    fi
    run_cmake_testcases
  else
    source "${DATASYSTEM_DIR}/scripts/build_bazel.sh"
    if [[ "${RUN_TESTS}" == "off" || "${RUN_TESTS}" == "build" || "${RUN_TESTS}" == "run" ]]; then
      build_datasystem_bazel
    fi
    run_bazel_testcases
  fi

  end_time_s=$(date +%s)
  sumTime=$(($end_time_s - $start_time_s))
  echo -e "---- [TIMER] Total use time: $sumTime seconds"

  exit 0
}

main "$@"
