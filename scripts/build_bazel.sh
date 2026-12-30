#!/bin/bash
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

# Description: Bazel build functions for datasystem.

# Map sanitizer name from build.sh value to bazel config name.
function _sanitizer_to_bazel_config() {
  case "$1" in
    address)  echo "asan" ;;
    thread)   echo "tsan" ;;
    undefined) echo "ubsan" ;;
    address_undefined) echo "asan_ubsan" ;;
    *)        echo "$1" ;;
  esac
}

# Map sanitizer name from build.sh value to the bazel test-tag used by the
# `bazel query` filter in `_bazel_test_query_expr`. The test-tag must be a
# tag actually placed on cc_test targets (see tests/**/BUILD.bazel); the
# repo only uses `asan` and `tsan` tags today.
#
# IMPORTANT: this function is ONLY reached from the filtered-test branch of
# `run_bazel_testcases`, which is gated by `sanitizer_config in {asan, tsan,
# asan_ubsan}`. UBSan-only builds (`-S undefined` -> config `ubsan`) take
# the unfiltered branch and run ALL tests (no tag filter), because UBSan
# has no ASan/TSan-style runtime-environment constraints (ASLR, shadow
# memory, leak detection) that would require narrowing the test set. So
# `undefined` is intentionally absent from this case list; the `*)` echo
# fallback would return the raw value if it were ever reached, which is
# safe but unused.
function _sanitizer_to_bazel_test_tag() {
  case "$1" in
    address)          echo "asan" ;;
    thread)           echo "tsan" ;;
    address_undefined) echo "asan" ;;
    *)                echo "$1" ;;
  esac
}

# Build bazel config flags from build.sh parameters.
# Outputs one config per line to avoid eval issues.
function _bazel_build_configs() {
  local test_included="$1"

  # Build type
  if [[ "${BUILD_TYPE}" = "Debug" ]]; then
    echo "--config=debug"
  else
    echo "--config=release"
  fi

  if is_on "${BUILD_STREAM_CACHE}"; then
    echo "--define=enable_stream_cache=true"
  else
    echo "--define=enable_stream_cache=false"
  fi

  # Sanitizers
  local sanitizer_lower
  sanitizer_lower=$(echo "${USE_SANITIZER}" | tr '[:upper:]' '[:lower:]')
  if [[ "${sanitizer_lower}" != "off" ]]; then
    echo "--config=$(_sanitizer_to_bazel_config "${sanitizer_lower}")"
  fi

  # Coverage
  if is_on "${BUILD_COVERAGE}"; then
    echo "--config=coverage"
  fi

  # A CPU build must not pick up the optional HIXL plugin from the host.
  echo "--repo_env=DS_DISABLE_ASCEND=1"

  # Pipeline H2D
  if is_on "${BUILD_PIPLN_H2D}"; then
    if is_on "${BUILD_WITH_URMA_MOCK}"; then
      echo "--config=pipeline_h2d_mock"
    else
      echo "--config=pipeline_h2d"
    fi
  fi

  # Perf
  if is_on "${ENABLE_PERF}"; then
    echo "--config=perf"
  fi

  # Jemalloc process profiling
  if is_on "${SUPPORT_JEPROF}"; then
    echo "--config=jeprof"
  fi

  # Packaging keeps debug symbols instead of the stripped artifacts
  if ! is_on "${ENABLE_STRIP}"; then
    echo "--config=retain_symbols"
  fi

  # URMA
  if is_on "${BUILD_WITH_URMA}"; then
    echo "--config=urma"
  fi

  # URMA mock backend (mutually exclusive with BUILD_WITH_URMA, enforced in cmake path)
  if is_on "${BUILD_WITH_URMA_MOCK}" && ! is_on "${BUILD_PIPLN_H2D}"; then
    echo "--config=urma_mock"
  fi

  # Test config
  if [[ "${test_included}" != "no" && "${RUN_TESTS}" != "off" ]]; then
    echo "--config=test"
  fi
}

function _bazel_test_query_expr() {
  local base_expr="tests(//tests/...)"
  local -a include_exprs=()
  local label
  local sanitizer_lower
  sanitizer_lower=$(echo "${USE_SANITIZER}" | tr '[:upper:]' '[:lower:]')
  local sanitizer_tag
  sanitizer_tag=$(_sanitizer_to_bazel_test_tag "${sanitizer_lower}")
  local expr="attr(tags, '${sanitizer_tag}', ${base_expr})"
  if [[ "${sanitizer_tag}" != "sanitizer" ]]; then
    expr="(${expr}) union attr(tags, 'sanitizer', ${base_expr})"
  fi

  for label in ${LLT_LABELS}; do
    case "${label}" in
      level0|level1|ut|st)
        include_exprs+=("attr(tags, '${label}', ${base_expr})")
        ;;
      level\*|object\*)
        ;;
      ut\*)
        include_exprs+=("attr(tags, 'ut', ${base_expr})")
        ;;
      st\*)
        include_exprs+=("attr(tags, 'st', ${base_expr})")
        ;;
      *)
        echo -e "-- [INFO] bazel mode: ignoring unsupported test label '${label}'." >&2
        ;;
    esac
  done

  if [[ "${#include_exprs[@]}" -gt 0 ]]; then
    local label_expr="${include_exprs[0]}"
    local i
    for ((i = 1; i < ${#include_exprs[@]}; i++)); do
      label_expr="(${label_expr}) union (${include_exprs[i]})"
    done
    expr="(${expr}) intersect (${label_expr})"
  fi

  echo "(${expr}) except attr(tags, 'manual', ${base_expr})"
}

function _bazel_select_test_targets() {
  local query_expr
  query_expr=$(_bazel_test_query_expr)
  local candidates_file compatible_file
  candidates_file=$(mktemp) || go_die "-- cannot create test target list!"
  compatible_file=$(mktemp) || { rm -f "${candidates_file}"; go_die "-- cannot create compatible target list!"; }
  if ! bazel query "${query_expr}" --output=label > "${candidates_file}"; then
    rm -f "${candidates_file}" "${compatible_file}"
    go_die "-- bazel test query failed!"
  fi
  if ! bazel cquery "//tests/..." "$@" --output=starlark \
    --starlark:expr='str(target.label) if "IncompatiblePlatformProvider" not in providers(target) else ""' \
    > "${compatible_file}"; then
    rm -f "${candidates_file}" "${compatible_file}"
    go_die "-- bazel compatible test query failed!"
  fi
  BAZEL_TEST_TARGETS=()
  # cquery can prefix main-repository labels with @, unlike query.
  while IFS= read -r target; do
    [[ -n "${target}" ]] && BAZEL_TEST_TARGETS+=("${target}")
  done < <(comm -12 <(sort -u "${candidates_file}") <(sed 's|^@@*//|//|' "${compatible_file}" | sort -u))
  rm -f "${candidates_file}" "${compatible_file}"
  [[ "${#BAZEL_TEST_TARGETS[@]}" -gt 0 ]] || go_die "-- bazel test query returned no compatible targets!"
}

# Build and install using bazel.
function build_datasystem_bazel() {
  echo -e "-- building datasystem (bazel)..."

  # Warn about unsupported options
  if is_on "${BUILD_WITH_NINJA}"; then
    echo -e "-- [INFO] bazel mode: ignoring -n (Ninja) option, bazel has its own build scheduler."
  fi
  if is_on "${BUILD_INCREMENT}"; then
    echo -e "-- [INFO] bazel mode: ignoring -i (incremental) option, bazel is incremental by default."
  fi
  if is_on "${PACKAGE_JAVA}"; then
    echo -e "-- [INFO] bazel mode: -J (Java API) not yet supported."
  fi
  if is_on "${PACKAGE_GO}"; then
    echo -e "-- [INFO] bazel mode: -G (Go SDK) not yet supported."
  fi

  # Check bazel is available
  if ! command -v bazel &>/dev/null; then
    go_die "ERROR: bazel not found in PATH. Please install bazel first."
  fi

  # Build configs as array (avoid eval)
  local -a configs
  while IFS= read -r cfg; do
    configs+=("${cfg}")
  done < <(_bazel_build_configs "yes")

  # Build targets
  local -a targets=(
    "//bazel:datasystem_sdk"                           # SDK tar (headers + cmake + stripped lib)
    "//src/datasystem/worker:datasystem_worker_shared"  # worker shared library
    "//:libjemalloc_shared_file"                       # worker global allocator runtime
  )
  if is_on "${PACKAGE_PYTHON}"; then
    targets+=("//bazel:datasystem_wheel")
  fi
  # Strip/sym artifacts (only for non-debug builds)
  if [[ "${BUILD_TYPE}" != "Debug" ]] && is_on "${ENABLE_STRIP}"; then
    targets+=(
      "//:libdatasystem_sym"
      "//:datasystem_worker_stripped"
      "//:datasystem_worker_sym"
      "//:datasystem_coordinator_stripped"
      "//:datasystem_coordinator_sym"
    )
  else
    targets+=(
      "//src/datasystem/worker:datasystem_worker"
      "//src/datasystem/coordinator:datasystem_coordinator"
    )
  fi

  local baseTime_s
  baseTime_s=$(date +%s)

  echo -e "-- bazel command: bazel build ${configs[@]} --jobs=${BUILD_THREAD_NUM} ${targets[@]}"
  cd "${DATASYSTEM_DIR}"
  bazel build "${configs[@]}" --jobs="${BUILD_THREAD_NUM}" "${targets[@]}" || go_die "-- bazel build failed!"
  echo -e "---- [TIMER] Build source: $(($(date +%s)-$baseTime_s)) seconds"

  # Install outputs
  _bazel_install_outputs "${configs[@]}"
}

# Copy bazel build outputs to INSTALL_DIR, matching CMake output structure.
function _bazel_install_outputs() {
  echo -e "-- installing bazel outputs to ${INSTALL_DIR}..."

  local bazel_bin="${DATASYSTEM_DIR}/bazel-bin"

  # Clean and create output dir
  if [[ "${BUILD_INCREMENT}" == "off" && -d "${INSTALL_DIR}" ]]; then
    rm -rf "${INSTALL_DIR}"
    echo -e "-- [Warning] Removed output folder ${INSTALL_DIR}"
  fi
  mkdir -p "${INSTALL_DIR}"

  local DS_DIR="${INSTALL_DIR}/datasystem"

  # --- 1. SDK from datasystem_sdk tar ---
  local sdk_tar="${bazel_bin}/bazel/datasystem_sdk.tar"
  if [[ -f "${sdk_tar}" ]]; then
    local sdk_tmp
    sdk_tmp=$(mktemp -d)
    tar -xf "${sdk_tar}" -C "${sdk_tmp}" || go_die "-- failed to extract SDK tar"

    # Verify expected structure
    if [[ ! -d "${sdk_tmp}/datasystem_sdk/cpp" ]]; then
      rm -rf "${sdk_tmp}"
      go_die "-- SDK tar did not contain expected datasystem_sdk/cpp directory"
    fi

    rm -rf "${DS_DIR}/sdk/cpp" "${INSTALL_DIR}/cpp"

    # Copy to output/datasystem/sdk/cpp/ (for deployment)
    mkdir -p "${DS_DIR}/sdk"
    cp -rL "${sdk_tmp}/datasystem_sdk/cpp" "${DS_DIR}/sdk/cpp"

    # Copy to output/cpp/ (external SDK for find_package)
    cp -rL "${sdk_tmp}/datasystem_sdk/cpp" "${INSTALL_DIR}/cpp"

    rm -rf "${sdk_tmp}"
  else
    echo -e "-- [WARN] SDK tar not found: ${sdk_tar}"
  fi

  # --- 2. Symbol files for libdatasystem ---
  if [[ -f "${bazel_bin}/libdatasystem.so.sym" ]]; then
    # SDK syms at sdk/DATASYSTEM_SYM (sibling of cpp/), matching CMake strip_symbols layout
    mkdir -p "${DS_DIR}/sdk/DATASYSTEM_SYM"
    cp -f "${bazel_bin}/libdatasystem.so.sym" "${DS_DIR}/sdk/DATASYSTEM_SYM/"
    # External SDK syms at cpp/DATASYSTEM_SYM (sibling of lib/)
    mkdir -p "${INSTALL_DIR}/cpp/DATASYSTEM_SYM"
    cp -f "${bazel_bin}/libdatasystem.so.sym" "${INSTALL_DIR}/cpp/DATASYSTEM_SYM/"
  fi

  # --- 3. Service ---
  mkdir -p "${DS_DIR}/service/lib"
  mkdir -p "${DS_DIR}/service/DATASYSTEM_SYM"

  # Worker binary (stripped if available)
  if [[ -f "${bazel_bin}/datasystem_worker.stripped" ]]; then
    cp -f "${bazel_bin}/datasystem_worker.stripped" "${DS_DIR}/service/datasystem_worker"
  elif [[ -f "${bazel_bin}/src/datasystem/worker/datasystem_worker" ]]; then
    cp -f "${bazel_bin}/src/datasystem/worker/datasystem_worker" "${DS_DIR}/service/datasystem_worker"
  fi

  # Worker symbol file
  if [[ -f "${bazel_bin}/datasystem_worker.sym" ]]; then
    cp -f "${bazel_bin}/datasystem_worker.sym" "${DS_DIR}/service/DATASYSTEM_SYM/"
  fi

  # Worker shared library (rename to match CMake output name)
  if [[ -f "${bazel_bin}/src/datasystem/worker/libdatasystem_worker_shared.so" ]]; then
    cp -f "${bazel_bin}/src/datasystem/worker/libdatasystem_worker_shared.so" "${DS_DIR}/service/lib/libdatasystem_worker.so"
  fi

  local hixl_plugin="${bazel_bin}/src/datasystem/common/rdma/npu/plugin/libds_hixl_plugin.so"
  if [[ -f "${hixl_plugin}" ]]; then
    cp -f "${hixl_plugin}" "${DS_DIR}/service/lib/libds_hixl_plugin.so"
  fi

  # The worker uses the selected unprefixed shared jemalloc as its process-wide allocator.
  local jemalloc_shared_lib="${bazel_bin}/yr/datasystem/lib/libjemalloc.so.2"
  if [[ ! -f "${jemalloc_shared_lib}" ]]; then
    go_die "-- Bazel worker jemalloc runtime is missing: ${jemalloc_shared_lib}"
  fi
  cp -f "${jemalloc_shared_lib}" "${DS_DIR}/service/lib/"
  if ! readelf -d "${DS_DIR}/service/datasystem_worker" | grep 'libjemalloc.so.2' >/dev/null; then
    go_die "-- Bazel worker is not linked to the jemalloc runtime"
  fi

  # Coordinator binary (stripped if available)
  if [[ -f "${bazel_bin}/datasystem_coordinator.stripped" ]]; then
    cp -f "${bazel_bin}/datasystem_coordinator.stripped" "${DS_DIR}/service/datasystem_coordinator"
  elif [[ -f "${bazel_bin}/src/datasystem/coordinator/datasystem_coordinator" ]]; then
    cp -f "${bazel_bin}/src/datasystem/coordinator/datasystem_coordinator" "${DS_DIR}/service/datasystem_coordinator"
  fi

  # Coordinator symbol file
  if [[ -f "${bazel_bin}/datasystem_coordinator.sym" ]]; then
    cp -f "${bazel_bin}/datasystem_coordinator.sym" "${DS_DIR}/service/DATASYSTEM_SYM/"
  fi

  # Coordinator shared library (rename to match CMake output name)
  if [[ -f "${bazel_bin}/src/datasystem/coordinator/libdatasystem_coordinator_shared.so" ]]; then
    cp -f "${bazel_bin}/src/datasystem/coordinator/libdatasystem_coordinator_shared.so" \
      "${DS_DIR}/service/lib/libdatasystem_coordinator.so"
  fi

  # --- 4. Config files ---
  cp -f "${DATASYSTEM_DIR}/cli/deploy/conf/worker_config.json" "${DS_DIR}/service/"
  cp -f "${DATASYSTEM_DIR}/cli/deploy/conf/coordinator_config.json" "${DS_DIR}/service/"
  cp -f "${DATASYSTEM_DIR}/cli/deploy/conf/cluster_config.json" "${DS_DIR}/service/"

  # --- 5. Tools (only when tests enabled, matching CMake behavior) ---
  if [[ "${RUN_TESTS}" != "off" ]]; then
    mkdir -p "${DS_DIR}/tools"
    if [[ -f "${bazel_bin}/yr/datasystem/tools/hashring_parser" ]]; then
      cp -f "${bazel_bin}/yr/datasystem/tools/hashring_parser" "${DS_DIR}/tools/"
    fi
  fi

  # --- 6. CLI ---
  mkdir -p "${DS_DIR}/cli"
  if [[ -d "${DATASYSTEM_DIR}/cli" ]]; then
    cp -rL "${DATASYSTEM_DIR}/cli/." "${DS_DIR}/cli/"
  fi

  # --- 7. Misc ---
  cp -f "${DATASYSTEM_DIR}/VERSION" "${DS_DIR}/VERSION"
  cp -f "${DATASYSTEM_DIR}/README.md" "${DS_DIR}/README.md"

  # Commit ID
  local git_hash
  git_hash=$(cd "${DATASYSTEM_DIR}" && git rev-parse --short HEAD 2>/dev/null || echo "unknown")
  echo "${git_hash}" > "${DS_DIR}/.commit_id"

  # --- 8. Python wheel ---
  if is_on "${PACKAGE_PYTHON}"; then
    local wheel_file
    local execution_root
    wheel_file=$(bazel cquery "//bazel:datasystem_wheel" "$@" --output=files) \
      || go_die "-- failed to query wheel output!"
    execution_root=$(bazel info "$@" execution_root) \
      || go_die "-- failed to query Bazel execution root!"
    if [[ "${wheel_file}" != *.whl || "${wheel_file}" == *$'\n'* \
          || ! -f "${execution_root}/${wheel_file}" ]]; then
      go_die "-- expected one existing wheel output!"
    fi
    local urma_source=system
    if is_on "${BUILD_WITH_URMA}"; then
      local output_base
      output_base=$(bazel info "$@" output_base) || go_die "-- failed to locate Bazel output base!"
      urma_source=$(cat "${output_base}/external/local_urma/source") || go_die "-- failed to read URMA header source!"
    fi
    python3 "${DATASYSTEM_DIR}/scripts/package_pypi.py" "${execution_root}/${wheel_file}" "${INSTALL_DIR}" \
      --urma="${urma_source}" --features="${BUILD_FEATURES}" --build-type="${BUILD_TYPE}" --pipeline="${BUILD_PIPLN_H2D}" \
      --jemalloc="${bazel_bin}/external/jemalloc_kvc/libjemalloc.a" \
      || go_die "-- failed to repair Bazel wheel!"
  fi

  # --- 9. Create tarball ---
  local version
  version=$(cat "${DATASYSTEM_DIR}/VERSION")
  if [[ -d "${DS_DIR}" ]]; then
    cd "${INSTALL_DIR}"
    tar --remove-files -zcf "yr-datasystem-v${version}.tar.gz" datasystem || go_die "-- failed to create deployment tarball"
    cd "${DATASYSTEM_DIR}"
  fi

  echo -e "-- bazel install done."
  echo -e "-- build datasystem (bazel) success!"
}

# Run tests using bazel test.
function run_bazel_testcases() {
  if [[ "${RUN_TESTS}" = "off" ]]; then
    return 0
  fi

  if [[ "${RUN_TESTS}" = "build" ]]; then
    echo -e "-- bazel mode: test build already done in build step."
    return 0
  fi

  echo -e "-- running datasystem testcases (bazel)..."

  # Build configs without test (will add separately to avoid double)
  local -a configs
  while IFS= read -r cfg; do
    configs+=("${cfg}")
  done < <(_bazel_build_configs "no")
  configs+=("--config=test")

  local baseTime_s
  baseTime_s=$(date +%s)
  local sanitizer_lower
  sanitizer_lower=$(echo "${USE_SANITIZER}" | tr '[:upper:]' '[:lower:]')
  local sanitizer_config
  sanitizer_config=$(_sanitizer_to_bazel_config "${sanitizer_lower}")

  cd "${DATASYSTEM_DIR}"
  if [[ "${sanitizer_config}" != "asan" && "${sanitizer_config}" != "tsan" \
        && "${sanitizer_config}" != "asan_ubsan" ]]; then
    echo -e "-- bazel test command: bazel test ${configs[*]} --jobs=${TEST_PARALLEL_JOBS} " \
      "--test_timeout=${LLT_TIMEOUT_S} //..."
    bazel test "${configs[@]}" --jobs="${TEST_PARALLEL_JOBS}" --test_timeout="${LLT_TIMEOUT_S}" //... \
      || go_die "-- bazel test failed!"
    echo -e "---- run datasystem testcases success!"
    echo -e "---- [TIMER] Run bazel test: $(($(date +%s)-$baseTime_s)) seconds"
    return 0
  fi

  _bazel_select_test_targets "${configs[@]}"

  echo -e "-- bazel test targets: ${#BAZEL_TEST_TARGETS[@]}"
  echo -e "-- bazel test command: bazel test ${configs[*]} --build_tag_filters=-manual --jobs=${TEST_PARALLEL_JOBS} " \
    "--test_timeout=${LLT_TIMEOUT_S} <${#BAZEL_TEST_TARGETS[@]} targets>"
  bazel test "${configs[@]}" --build_tag_filters=-manual \
    --jobs="${TEST_PARALLEL_JOBS}" --test_timeout="${LLT_TIMEOUT_S}" "${BAZEL_TEST_TARGETS[@]}" \
    || go_die "-- bazel test failed!"
  echo -e "---- run datasystem testcases success!"
  echo -e "---- [TIMER] Run bazel test: $(($(date +%s)-$baseTime_s)) seconds"
}
