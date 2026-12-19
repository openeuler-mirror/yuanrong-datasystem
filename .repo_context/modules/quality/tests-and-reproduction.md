# Tests And Reproduction

## Scope

- Status:
  - `active`
- Last verified against source:
  - `2026-09-04`
- Canonical source roots:
  - `tests`
  - `tests/README.md`
  - `tests/CMakeLists.txt`
  - `tests/ut/CMakeLists.txt`
  - `tests/st/CMakeLists.txt`
  - `tests/perf/CMakeLists.txt`
  - `tests/common/CMakeLists.txt`
  - `cmake/util.cmake`
  - `cmake/scripts/GoogleTestToCTest.cmake`
  - `build.sh`
  - `scripts/build_cmake.sh`
  - `scripts/build_bazel.sh`
- Why this module exists:
  - record the real test entrypoints already used by the repository;
  - help bugfix and review work jump to the right binary, label, and scenario class quickly;
  - preserve reproduction conventions in one stable place.

## Module Boundary Assessment

- Canonical boundary:
  - `quality.tests-and-reproduction` owns repository-wide test selection, test registration, and reproduction guidance.
- Sibling split assessment:
  - no new sibling module is required for `tests` as a whole today because the top-level test tree is a validation
    layer, not a production runtime module with its own persisted format or service lifecycle.
  - module-specific test families should still be referenced from their owning module docs when they are part of that
    module's design or recovery story, such as l2 cache tests.
- Design/playbook assessment:
  - the CMake/gtest/CTest registration rules are stable enough to need a design note:
    `test-suite-design.md`.
  - adding or selecting tests is a recurring feature/review workflow, so use
    `../../playbooks/features/quality/test-implementation.md`.

## Test Layout

- Worker 故障注入通过 `ExternalClusterTest::WaitForWorkerInjectHit` 核对执行次数。
  需要模拟续租中断并恢复时，用短超时夹具调用 `ExpireAndRecoverWorkerMembership`，
  观察 Coordinator 中目标成员从 READY 到过期再到 READY，随后保留业务侧断言。

- Trace 离线分析工具的 Python 回归位于 `tests/scripts/ds_trace_analysis/`，按
  `ingest/`、`evidence/`、`analysis/`、`pipeline/`、`rendering/`、`delivery/` 分组；
  `browser/` 放离线页面检查脚本，`fixtures/` 与 `support/` 放共享输入和路径装载。
  全量入口为 `python3 -m pytest -q tests/scripts/ds_trace_analysis`。不要使用
  `tests/scripts/test_ds_trace_*.py`，该旧 glob 不会收集子目录。无关的
  `tests/scripts/test_ds_pr_review_helper.py` 保留原位。

- `tests/kvtest/deploy_client.py collect --sdk-only` skips summary, case configs and kvtest outputs.
  Repeatable `--log-pattern` aliases the shared `--file-pattern` filter; use both switches to
  collect only matching SDK logs through the existing archive transport. Patterns are OR-combined
  and recursive under `--sdk-log-dir`. Coverage: `tests/kvtest/tests/python/test_deploy_client.py`.

- Verified current top-level structure:

| Path | Role | Source-backed notes |
| --- | --- | --- |
| `tests/ut` | C++ unit and component tests | `tests/ut/CMakeLists.txt` builds the main UT binaries and filters stream/object/flags tests into separate targets. |
| `tests/st` | C++ system tests | `tests/st/CMakeLists.txt` builds cache-specific ST binaries, device LLT, cluster helpers, the standalone braft election test, and post-build runtime assets. |
| `tests/perf` | Performance helper binaries | `tests/perf/CMakeLists.txt` adds `client`; `tests/perf/client/CMakeLists.txt` builds `peer_ub_admission_timeout_bench`. |
| `tests/common` | Shared test support | `tests/common/CMakeLists.txt` adds `binmock`; `tests/common/binmock` provides function-stub/binmock support and has its own spec test. |
| `tests/python` | Python unittest suites | `scripts/build_cmake.sh` runs `python3 -m unittest` from this directory after packaging and starting services. |
| `tests/benchmark` | Python benchmark script area | Contains standalone benchmark scripts, not part of CTest registration. |
| `tests/kvconnector` | External connector patch/test material | Contains versioned patch/deploy/benchmark material, not part of the main CMake gtest tree. |
| `tests/ut/common/rpc/brpc_auth_test.cpp` | Raw-byte authentication and generic RPC admission | CMake `ds_ut`, CTest `BrpcAuthTest.*`; Bazel `//tests/ut/common/rpc:brpc_auth_test`. One component case covers cross-schema bytes, one encoding with NONE/GZIP, bad MAC and unsigned rejection through both service names; separate existing Worker ST verifies production adapters. |

- Verified current C++ source scale:
  - `tests/ut`: 197 `.cpp` files, grouped under `client`, `common`, `master`, and `worker`.
  - `tests/st`: 179 `.cpp` files, grouped under `client`, `cluster`, `common`, `device`, `master`, and `worker`.

## CTest Registration Model

- `tests/kvtest` pipeline CUDA support is test-tool-only: optional runtime `dlopen`, default Pin on
  when CUDA is available, and opt-in explicit `d2h/h2d/mD2h/mH2d` stages. Benchmark/cache paths are unchanged.
  See `tests/kvtest/docs/cuda-pipeline-guide.md` for flags, resource ownership, metrics and GPU validation.
  `cuda.client_init_wait_seconds` optionally delays pipeline metrics/control server/workload startup after Client Init;
  it defaults to zero, is signal-interruptible, and does not assert Pin completion. The deploy launcher adds this
  delay to its readiness timeout budget.
- `tests/kvtest/tests/cxx` registers `kvtest_cuda_tests` against a fake CUDA runtime in CTest so these
  tests build without CUDA headers/hardware. They do not verify real GPU performance or SDK failover.
  The thread-pool test also covers `StopNow -> Stop` joining in-flight tasks.

- `tests/CMakeLists.txt` adds `ut`, `st`, `perf`, and `common`.
- `cmake/util.cmake` defines `ADD_DATASYSTEM_TEST`.
- Each registered gtest binary runs `--gtest_list_tests` at build time through
  `cmake/scripts/GoogleTestToCTest.cmake`.
- The generated CTest names strip leading `DISABLED_`, `EXCLUSIVE_`, `LEVEL1_`, and `LEVEL2_` prefixes from the
  displayed suite/test name while preserving the original gtest filter for execution.
- Label derivation is based on executable path/name and prefixes:
  - executables with `object` or `kv` in the path/name receive the `object` label;
  - executables with `stream` in the path/name receive the `stream` label;
  - executables under `tests/ut` receive `ut`;
  - executables under `tests/st` receive `st`;
  - tests with `LEVEL1_` receive `level1*`; tests with `LEVEL2_` receive `level2*`; other enabled tests receive
    `level0*`.
- Disabled tests are marked `DISABLED TRUE`.
- Exclusive tests are marked `RUN_SERIAL TRUE`.

## Naming And Labeling Rules

- Verified from `tests/README.md`:
  - `DISABLED_`: disabled test
  - `EXCLUSIVE_`: test should not run concurrently with others
  - `LEVEL1_`: tagged as `level1`
- Verified from `cmake/scripts/GoogleTestToCTest.cmake`:
  - `LEVEL2_` is also parsed and labeled as `level2*`, even though `tests/README.md` only documents `LEVEL1_`.
  - `DISABLED_` must be the leading prefix to trigger the disabled property.
  - `EXCLUSIVE_`, `LEVEL1_`, and `LEVEL2_` can appear in the suite or test name.
- Common labels and filters:
  - `ut`
  - `st`
  - `object`
  - `stream`
  - `level0`
  - `level1`
  - `level2`
  - `level*`
  - combined forms such as `st level0`

## Main Commands

- Build tests:

```bash
bash build.sh -t build
```

- Build and run all tests:

```bash
bash build.sh -t run
```

- Build and run with parallel jobs:

```bash
bash build.sh -t run -u 8
```

- Build and run a label:

```bash
bash build.sh -t run -l level0
```

- Run already-built labeled tests:

```bash
bash build.sh -t run_cases -l ut
bash build.sh -t run_cases -l st
bash build.sh -t run_cases -l "st level0"
```

- Run C++ tests only:

```bash
bash build.sh -t run_cpp -l "object level0"
```

- Run Python tests only:

```bash
bash build.sh -t run_python
```

- Run example smoke tests only:

```bash
bash build.sh -t run_example
```

- To qualify ordinary Worker-style host memory for direct RoCE, run the two-process memfd test on an Ascend host
  with CANN/HIXL. Set `HIXL_SERVER_ENGINE` and `HIXL_CLIENT_ENGINE` to reachable engine endpoints and
  `HIXL_SERVER_DEVICE_ID` / `HIXL_CLIENT_DEVICE_ID` to the logical devices. It checks WRITE at the mapped host
  address and READ back into cleared HBM, without a relay pool. This is a same-host check, not cross-node or
  failure-quiescence coverage.

```bash
bazel test //tests/ut/device/ascend:hixl_rh2d_smoke_test \
  --test_env=HIXL_SERVER_ENGINE --test_env=HIXL_CLIENT_ENGINE \
  --test_env=HIXL_SERVER_DEVICE_ID --test_env=HIXL_CLIENT_DEVICE_ID \
  --test_arg=--gtest_also_run_disabled_tests \
  --test_filter=HixlRh2dSmokeTest.DISABLED_RoceWriteReadSharedMemfd --test_output=errors
```

- On an Ascend test cluster, run `DevObjectHeteroRH2DTwoSetWorkersTest.DISABLED_RoceDirectRoutedRoundTrip` in
  `//tests/st/device:dev_object_hetero_rh2d_test` with disabled tests enabled and `DS_TEST_ASCEND_TRANSFER_TYPE=ROCE`.
  The fixture uses worker devices 7, 5 and 3. Configure the SDK and workers for the same CS or non-CS RoCE
  path. For both sync and async calls it verifies `[3,5]` to `[4,4]` data, one publish and Get per target,
  and no publish or Get at the bound worker when both targets are remote. A second writer binds to a data worker
  and mixes SHM and HiXL in one batch, checking the round trip, NX acknowledgements and original `[3,5]` blob metadata.

- Run the transfer_engine same-node HIXL D2D smoke suite after building with `-X on` in an Ascend/HIXL environment
  where `build.sh` auto-enabled HIXL:

```bash
export YR_TE_HIXL_CS_MODE=auto
export YR_TE_HIXL_ROUTE=hccs
export YR_TE_HIXL_BASE_PORT=22000
transfer_engine/scripts/run_hixl_d2d_smoke_suite.sh
```

For the compatibility-only HIXL 8.5.2 through 9.0.x path, disable CS and AutoConnect explicitly. Use vendor route
matching by default; legacy RoCE instead requires `YR_TE_HIXL_ROUTE=roce` together with
`HCCL_INTRA_ROCE_ENABLE=1` on both peers:

```bash
export YR_TE_HIXL_CS_MODE=off
export YR_TE_HIXL_AUTO_CONNECT=off
export YR_TE_HIXL_ROUTE=auto
unset HCCL_INTRA_ROCE_ENABLE
```

Override `OWNER_DEVICE`, `REQUESTER_DEVICE`, and `REQUESTER_DEVICE_STEP` when the smoke should select devices
explicitly, for example on validation hosts that need zero-based device selection:

```bash
export YR_TE_HIXL_CS_MODE=auto
export YR_TE_HIXL_ROUTE=hccs
export YR_TE_HIXL_BASE_PORT=22000
OWNER_DEVICE=0 REQUESTER_DEVICE=1 REQUESTER_DEVICE_STEP=1 \
  transfer_engine/scripts/run_hixl_d2d_smoke_suite.sh
```

Use the same suite for A3-oriented runs by passing `OWNER_DEVICE`, `REQUESTER_DEVICE`, and
`REQUESTER_DEVICE_STEP` explicitly when a specific device pair is required.
For the CANN/HIXL 9.1+ A3 Device RoCE gate, require CS on both peers and leave the legacy HCCL selector unset:

```bash
export YR_TE_HIXL_CS_MODE=on
export YR_TE_HIXL_ROUTE=roce
export YR_TE_HIXL_AUTO_CONNECT=auto
unset HCCL_INTRA_ROCE_ENABLE
OWNER_DEVICE=0 REQUESTER_DEVICE=1 REQUESTER_DEVICE_STEP=1 \
  transfer_engine/scripts/run_hixl_d2d_smoke_suite.sh
```

The suite rejects a run that transfers data without logging effective `hixl_engine_mode=cs` when CS is required.
Set `YR_TE_HIXL_AUTO_CONNECT=off` to validate the explicit-Connect rollback path. Deployments that cannot
derive the correct device endpoint may set `YR_TE_HIXL_LOCAL_COMM_RES` to a version 1.3 JSON object containing
the real `net_instance_id` and endpoint list; do not store real topology values in repository scripts or docs.
The HIXL suite defaults `YR_TE_ACL_MALLOC_POLICY=huge_only` so smoke-owned HBM allocations satisfy HIXL
HCCS D2D registration requirements; set it to `huge_first` to reproduce the older allocation behavior.
The smoke requester explicitly registers its HIXL read-destination buffers before `BatchTransferSyncRead`; this mirrors
the production TransferEngine contract that receiver-driven read destinations are registered by the caller.

- Run a single generated CTest case from the build directory:

```bash
ctest -R test_suite.test_name
```

- Run Python unittest directly after services are available:

```bash
cd tests/python
python3 -m unittest
```

## Test Binaries Worth Knowing

- Bazel tests needing only the assertions in `tests/ut/common.h` should depend on `//tests/ut:ut_common_headers`.
  Keep `//tests/ut:ut_common` for tests using the `CommonTest` fixture or functions implemented in `common.cpp`;
  its fixture initialization pulls in transport and shared-memory dependencies that isolated policy tests do not need.
- Verified from `tests/ut/CMakeLists.txt`:
  - `ds_ut`: default UT bucket after excluding device, binmock, flags, stream cache, and object cache files.
    URMA-specific client UTs such as `tests/ut/client/urma_send_lane_test.cpp` are excluded when `BUILD_WITH_URMA` is
    off because their headers require the URMA SDK path.
  - `ds_ut_stream`: UT files under `**/stream_cache`.
  - `ds_ut_object`: UT files under `**/object_cache`.
  - `flags_ut`: `tests/ut/common/flags/flags_test.cpp`.
- Verified from `tests/st/CMakeLists.txt`:
  - `ds_st`: default ST bucket after excluding cluster, stream, object, KV, device, and helper files.
  - `ds_st_stream_cache`: ST files under `**/stream_cache`.
  - `ds_st_object_cache`: default CTest-registered ST files under `**/object_cache`, excluding the manual Coordinator backend cluster suite; topology STs use Coordinator.
  - `ds_st_urma_numa_inflight_balance` and `ds_st_urma_numa_inflight_balance_round_robin`: separate URMA-Mock-only
    object-cache ST processes for round-robin-with-affinity and pure round-robin source-chip policies with inflight
    feedback. Process isolation is required because the first registered Worker freezes the Client policy. Each target
    starts three Workers and eight logical Clients with 16 threads each, performs concurrent 8 MiB Set plus ten
    same-key Gets, and checks the selected policy on the Client and every Worker, override observations, both selected
    chips, and full
    payload equality. Because Mock remaps anonymous registered memory onto memfd-backed VMAs, the ST uses test-only
    affinity and atomic decision injection for deterministic hard-depth and free-affinity decisions; NUMA range
    construction and two-arena allocation are verified separately by focused UTs.
  - `ds_st_coordinator_backend_manual`: manually executed CMake target for `coordinator_backend_cluster_test.cpp`; it covers Coordinator-backed cross-worker access, scale-out, graceful/passive scale-in, Worker restart topology propagation, Coordinator lease-path isolation, all-Worker shutdown and restart with the Coordinator continuously running followed by topology and fresh business-operation recovery, single- and multi-target Witness protection, and protected-then-real-failure removal closure, but is intentionally not registered with default CTest. Bazel exposes the matching `coordinator_backend_cluster_test` target with the `manual` tag.
  - `ds_st_kv_cache`: ST files under `**/kv_cache`.
  - `ds_device_llt`: device tests; generic hetero ST sources prefer a real runtime backend when
    `DeviceManagerFactory::ProbeBackend()` finds GPU or NPU, and fall back to `AclDeviceManagerMock` only when no
    accelerator backend is detected. Ascend manager self-tests still force the Ascend/mock path when no usable Ascend
    environment is present. Real hetero GPU/NPU builds still copy the matching plugin libraries when enabled.
  - `braft_cluster_test`: standalone three-node braft election coverage. It reuses the ST `CommonTest` path fixture and
    port allocator without linking the full worker/master ST graph.
  - helper tool: `curve_keygen`.
- Run the braft election case after building the matching backend:

```bash
# CMake build directory
ctest -R 'BraftClusterTest\.ThreeNodesElectOneLeader' --output-on-failure

# Repository root
bazel test --config=release --config=test \
  //tests/st/common/raft:braft_cluster_test \
  --test_output=all \
  '--test_filter=*.ThreeNodesElectOneLeader'
```

## Recommendation workload trace replay

- `tests/st/client/kv_cache/kv_client_eviction_rebalance_telemetry_test.cpp` remains self-contained and deterministic by
  default. When `DS_TLM_KUAIRAND_TRACE` names a normalized KuaiRand trace, its eviction/rebalance recall and fine-rank
  cases replay real exposure order/popularity while retaining the fixed key placement and object-size distribution.
- Create the bounded trace with `tests/st/client/kv_cache/tools/prepare_kuairand_trace.py`; usage, source checksum,
  engagement definition, format, and dataset-license notes are in `tests/st/client/kv_cache/tools/README.md`.
- The external dataset and generated trace are intentionally not repository or CI inputs. Recall uses all exposures;
  fine-rank uses engaged events as a proxy because KuaiRand-Pure has no complete candidate slate.
- This manual LEVEL1 workload overrides `ClusterTest::GetTestCaseTimeoutSecs()` with
  `max(80, DS_TLM_MEASURE_SEC + 60)` so a 60-second measurement is not aborted by the normal 80-second end-to-end
  ST guard after cluster startup, warm-up, and pressure setup. Other ST fixtures retain the 80-second default.
- The same source also provides `EXCLUSIVE_LEVEL1_KVClientCombinedWorkloadTelemetryTest`, a three-Worker manual
  topology that enables spill eviction, distributed master, data replication, keep-local-copy, and rebalance at the
  same time. It writes 400 resident objects per Worker, applies the remaining pressure only through worker0, and maps
  KuaiRand popularity ranks round-robin onto keys owned by all three Workers. The older eviction-only and
  rebalance-only fixtures retain contiguous popularity mapping for historical reproducibility.
- The ARM-calibrated combined default uses 48 MiB of physical shared memory per Worker and test-local 75%/65%
  eviction watermarks. The split keeps copy-on-Get/migration headroom while holding the Clock/Memory recall resident
  set near a 70% request-weighted memory-hit rate. `DS_TLM_COMBINED_MEMORY_MB` remains a calibration-only override.
- Heat workload fixtures use test-only 15s/15s primary/local half-lives so strategy comparisons share the same decay
  horizon. Production defaults and public configuration are unchanged.
- The allocator-size-normalized Heat validation keeps that topology, trace, capacity, watermarks, and decay horizon
  fixed. On ARM, `HeatEvictionListTest.*:HeatEvictionTest.*` covers the 4 KiB access-credit unit and exact-ranking
  boundary; the final 60-second x3 combined Recall run reached 89.990%, 90.300%, and 90.047% request-weighted memory
  hit rate with zero Get errors/wrong values and both mechanisms observed. Raw per-second CSV is archived under the
  sibling `zcode/eviction-rebalance-telemetry/csv/heat-size-credit-final-20260806/` directory.
- Set `DS_TLM_OUTPUT_DIR` to a persistent directory when per-round CSV artifacts must survive fixture teardown. If it
  is unset, the CSV remains under the cluster root and follows the existing temporary-lifecycle behavior.
- `EXCLUSIVE_LEVEL1_KVClientBlockRecallWorkloadTelemetryTest.RecallBlockWorkload` is an additional, independent
  three-Worker recall workload; the existing eviction-only, rebalance-only, and combined cases are unchanged. One
  logical request issues a single vector Get for 16 Block keys. Defaults are 64 tokens per Block and 12 KiB per token,
  hence 768 KiB per Block and exactly 12 MiB per logical KVC request. The geometry is test-configurable through
  `DS_TLM_BLOCKS_PER_REQUEST`, `DS_TLM_TOKENS_PER_BLOCK`, and `DS_TLM_BYTES_PER_TOKEN`.
- The Block recall case is disabled in routine CTest/CI discovery because its 10,000-request calibration warm-up and
  pressure setup exceed the normal 80-second ST budget and require an isolated performance runner. Invoke the
  `DISABLED_RecallBlockWorkload` GoogleTest case explicitly with `--gtest_also_run_disabled_tests` for manual runs.
- The Block workload applies a default 1:64 resource scale to both object payload and Worker memory: 12 KiB/token
  becomes 192 B/token and 70 GiB/node becomes 1,120 MiB/Worker. Three simulated nodes therefore offer 211 logical
  requests/s (`ceil(4500 * 3 / 64)`), preserving about 253 MiB/s of modeled 30%-miss traffic per node. Overrides are
  `DS_TLM_BLOCK_RESOURCE_SCALE`, `DS_TLM_BLOCK_MEMORY_MB`, `DS_TLM_TARGET_REQUEST_QPS`, and
  `DS_TLM_BLOCK_REQUEST_THREADS`.
- The KuaiRand mapping covers all 7,552 unique videos using 7,680 logical KVCs instead of truncating and renormalizing
  the top 32. A deterministic 10,000-request full-trace warm-up and 800-KVC low-frequency scan are excluded from
  measured deltas. During measurement, 64 entirely new KVCs/s model the 30% miss/refill stream; cold-write attempts,
  successes, and errors are reported separately and do not enter the Get hit-rate denominator.
  `DS_TLM_BLOCK_OWNER_AFFINITY=true`
  is a diagnostic mode that routes each KVC to its owning POD, matching per-node spill discoverability; the default
  distributed-copy mode retains the cross-Worker requester-local hit-rate comparison. The two modes must not be
  combined into one result: owner affinity removes the metadata-discovery failure mode but changes the capacity
  oracle and hit-rate distribution.
- The separate `block_summary_*.csv` preserves the old columns and appends payload-scale, modeled miss-bandwidth,
  warm-up, and cold-write fields. With 60-second measurement at the default 1:64 geometry, ARM measured Clock/Memory
  at 71.4557% and Heat/Heat at 79.4866%, both at the full 211 request/s with zero Get/value/cold-write errors and both
  eviction and rebalance observed. After the migration target-recycle fix, a 2026-08-10 formal rerun measured
  71.6393% / 79.1920% under the same geometry and correctness conditions; Heat remained +7.5527pp over Clock and both
  contracts passed. Subsequent requested experiments measured 71.0638% at 120s/80s and 72.9836% at 120s/120s; both
  intentionally failed the unchanged >=79% contract, while QPS, correctness, eviction, and rebalance remained healthy.
  The Block fixture therefore uses the previously validated 600s/300s window again. The product defaults were then
  aligned to 600s/300s; deployments that explicitly pass either flag remain unchanged.
  A 2026-08-12 current-worktree rebuild and single formal rerun measured Clock/Memory at 71.4701% and Heat/Heat at
  79.2024%, both at 211 requests/s and 3,376 Block Gets/s with zero errors and both mechanisms observed. The sanitized
  CSV is under the sibling `zcode/eviction-rebalance-telemetry/csv/block-current-code-retest-20260812/` directory.
  This is a one-run confirmation, not a variance-qualified three-round matrix. Do not weaken correctness checks or
  reinterpret mem+remote as a memory hit. The 68%-72% Clock and >=79% Heat contracts are enabled only for the calibrated 60-second,
  10,000-warm-up, 800-scan, 64-cold-write/s geometry; diagnostic overrides, including explicit zero scan/write, retain
  correctness and mechanism checks without applying the calibrated hit-rate contract.
  A test-only 2026-08-13 extension appends cold/warm Primary bytes and within-Primary ratios to a read-only snapshot
  refreshed before periodic Worker-to-Master resource reporting. Clock classifies counter 0/1/>=2 as cold/warm/hot;
  Heat retains the current
  `<eviction threshold` / inclusive middle / `>rebalance hot threshold` definitions. The Block comparison and sanitized
  CSV are under the sibling `zcode/eviction-rebalance-telemetry/block-cold-warm-hot-comparison-20260813.md` record.

- Verified from `tests/perf/client/CMakeLists.txt`:
  - `peer_ub_admission_timeout_bench`
- Verified from `tests/common/binmock/CMakeLists.txt`:
  - `binmock`
  - `binmock_spec`
- Transfer Engine HIXL smoke helpers:
  - `transfer_engine_orchestration_llt` covers local backing pins, shared-backing/error-path release, rollback
    degradation with a remote reader, admission closure, reinitialization, and local-generation cache invalidation.
  - `transfer_engine_ascend_connections_llt` compiles the production Ascend connection lifecycle against a test-only
    HIXL header and config stub. It needs no CANN and covers alias isolation, endpoint failure cleanup, reconnect
    fencing, and capacity for explicit and automatic connection modes. It does not validate vendor DMA semantics.
  - `transfer_engine_python_cleanup_llt` checks the test-process cleanup policy without NPU. Python ST/smoke register
    destination tensors and synchronize device work; unrecoverable cleanup exits the isolated process without Python
    tensor destruction. ST owner/requester finalization runs even when queue flushing raises or is interrupted;
    hardware-independent mocks cover thread-start failure and interrupted join after registration.
    C++ smoke only frees owned HBM after successful finalization.
  - `transfer_engine/scripts/run_cross_node_smoke_cases.sh`: manual owner/requester wrapper around
    `transfer_engine_cross_node_smoke`.
  - `transfer_engine/scripts/run_hixl_d2d_smoke_suite.sh`: same-node HIXL D2D suite covering batch reads, reverse
    direction, concurrent requesters, unregistered-address rejection, a 4 x 16 MiB transfer, and effective CS-mode
    log verification for required CS/Device-RoCE runs.
- URMA send-lane state-machine coverage:
  - `//tests/ut/client:urma_send_lane_test` is hardware-independent and covers lane settlement, force-release
    preconditions and idempotency, retirement precedence, request-generation ownership, and first-timeout context
    publication. It needs no configured URMA device:

```bash
bazel test //tests/ut/client:urma_send_lane_test --config=test --test_output=streamed
```

- URMA per-peer in-flight and circuit-breaker coverage:
  - `ds_ut_urma_connection_inflight` is a hardware-independent CMake target available with either real URMA or the
    URMA mock build. It covers the per-peer slot cap, peer isolation, breaker state retained across replacements,
    cooldown and single-probe admission over repeated failed generations, successful-probe/instance-change recovery,
    stale-generation completion fencing, and held-connection lifetime across removal. Scoped map entries are cleaned
    by RAII; a narrow friend helper replaces the private/public preprocessor override.
  - `ds_ut_urma_send_jetty_fault` also covers persistent synthetic status-9 CQEs through the production completion
    handler and real local Jetty pool (or URMA mock): eight initial retirements, then one failed probe per recovery
    generation, with healthy-peer lane availability checked during cooldown. It does not replace network-handshake ST.

```bash
cmake --build build --target ds_ut_urma_connection_inflight -j
build/tests/ut/ds_ut_urma_connection_inflight
```

- `urma_log_test` is a targeted CMake test for `BUILD_WITH_URMA_MOCK=ON`, also available as
  `//tests/ut/common/rdma:urma_log_test` with Bazel's mock configuration. The shared test-support mock provider exercises
  the real `ds_urma_*` dispatch and `RegisterUrmaLog` callback. Its single case verifies ordinary ERROR/WARNING logs
  bypass sampling and count throttling on every callback, with unchanged VLOG/perf-slot handling and no high-bit encoding.
  Run `cmake --build build --target urma_log_test -j`, then
  `ctest --test-dir build -R '^UrmaLogTest[.]' --output-on-failure` with `DS_OPENSOURCE_DIR` set.
  `urma_log_e2e` is a separate manual SDK driver: `urma_log_e2e <host> <writer-port> <reader-port> <sdk-log-dir>`.
  With two externally started mock workers it performs three 1 MiB Set/remote Get/Delete cycles, verifies payloads,
  and activates `UrmaMock.ProviderLog` so real provider send calls emit ordinary ERROR/WARNING/INFO levels through the
  registered
  callback. Request/diagnostic rates are zero; access retention remains full for transport evidence. Retain worker,
  SDK, and driver logs. This driver is not registered as a default CTest case and needs no real URMA hardware.
  Set `URMA_LOG_E2E_SAMPLE_RATE=0.1` and `URMA_LOG_E2E_REQUEST_COUNT=300` for a partial-sampling comparison: every
  provider send emits ordinary ERROR/WARNING/INFO through the same callback. SDK and worker ERROR/WARNING
  must survive for both admitted and rejected trace groups; INFO retains request sampling.

- Manual URMA remote-Jetty reuse coverage:
  - `//tests/ut/client:urma_remote_jetty_reuse_test` is a Bazel `manual` target, deliberately separate from the
    header-only `urma_send_lane_test`.
  - It contains separate peer-backed cases: one performs the peer handshake twice through `ExchangeJfr` and verifies
    that both responses publish the same shared receive Jetty; the other validates multi-chunk `UrmaWriteImpl` lease
    reuse, completion-before-seal behavior, one release, and one retirement on injected failure.
  - Run it only on a host with the URMA SDK/runtime and a configured device, for example:

```bash
DS_URMA_DEV_NAME=<device> \
  bazel test //tests/ut/client:urma_remote_jetty_reuse_test --config=test --config=urma \
  --test_env=DS_URMA_DEV_NAME --test_output=streamed
```

- Manual URMA local send-Jetty lifecycle coverage:
  - `//tests/ut/client:urma_send_jetty_lifecycle_test` is a separate Bazel `manual` target. It verifies real
    send-Jetty pre-fill, acquire/release reuse and pool exhaustion, then triggers `RetireJetty` and observes a
    replacement Jetty created by the background refill thread.
  - It needs the same URMA SDK/runtime and configured device:

```bash
DS_URMA_DEV_NAME=<device> \
  bazel test //tests/ut/client:urma_send_jetty_lifecycle_test --config=test --config=urma \
  --test_env=DS_URMA_DEV_NAME --test_output=streamed
```

- URMA Jetty admission-gate coverage:
  - `//tests/ut/client:urma_jetty_gate_test` is a deterministic state-machine unit target. It uses no provider
    handle and checks the shared close/admission linearization point, concurrent permits, exactly-once finalizer
    scheduling, early/late `FLUSH_ERR_DONE`, and fail-closed quarantine.
  - It uses the real URMA build configuration but does not access a provider handle or require a configured device:

```bash
bazel test //tests/ut/client:urma_jetty_gate_test --config=test --config=urma --test_output=streamed
```

- URMA request-ID generation coverage:
  - `//tests/ut/client:urma_req_id_test` verifies contiguous low-40-bit request IDs, continuity across the 20-bit
    boundary, wraparound at the 40-bit boundary, and truncation of the unused high 24 input bits.
  - It uses the URMA build configuration but does not access a provider handle or require a configured device:

```bash
bazel test //tests/ut/client:urma_req_id_test --config=test --config=urma --test_output=streamed
```

- Manual URMA local send-Jetty fault coverage:
  - `//tests/ut/client:urma_send_jetty_fault_test` is a separate Bazel `manual` target. It covers manager-level
    pool exhaustion, repeated recoverable status-9 CQEs, non-recoverable CQE no-rebuild/no-leak behavior, and async
    `JETTY_ERR`. It also verifies that a timed-out write retains its Event for a late status-4 CQE while releasing the
    foreground waiter, drives a real business Event timeout, verifies immediate force release once timeout and seal are
    both observed, covers both timeout-before-seal and seal-before-timeout ordering, reuses the same local Jetty for a
    replacement request generation, and proves the old CQE does not consume the replacement lane's WR count.
    Orphan-pressure cases verify that 17 outstanding orphan WRs keep the Jetty reusable while emitting pressure DFX,
    and that the fixed threshold of 32 triggers asynchronous retirement plus pool refill. Refill/capacity assertions
    use unique registry Jetty identities; retirement installs one pending record synchronously rather than maintaining
    overlapping counters. The non-recoverable case drives the production CQE path, transport-owned lane completion,
    and business Event notify/wait-delete before reacquiring the same Jetty.
  - It needs the same URMA SDK/runtime and configured device:

```bash
DS_URMA_DEV_NAME=<device> \
  bazel test //tests/ut/client:urma_send_jetty_fault_test --config=test --config=urma \
  --test_env=DS_URMA_DEV_NAME --test_output=streamed
```

- URMA client failover ST setup:
  - `KVClientUrmaFailoverTest` uses `ExternalCluster::KillWorker()` when removing workers to construct remote discovery
    and failover scenarios. These cases validate service-discovery and URMA data-plane recovery rather than graceful
    worker shutdown, so their setup must not enter or depend on the URMA provider destruction path.

- Manual URMA send-Jetty pool system coverage:
  - `//tests/st/client/object_cache:urma_send_jetty_pool_test` starts real workers and clients with URMA enabled.
    Its admission-gate regression forces multi-chunk writes, pauses the second chunk after permit acquisition, injects
    the real ABI status-9 ACK timeout for the first CQE, and verifies `modify` cannot start until the paused permit
    is released.
    It verifies sequential small-pool reuse, one-lane ownership across overlapping ordinary-write and GatherWrite
    objects in a Batch Get with pool size 1, shared-lane cleanup after an injected GatherWrite failure, TCP-only
    fallback for ordinary and aggregate Batch Get when the sole lane is held, rejection when that TCP fallback payload
    reaches the limiter's 1 MiB exclusive upper bound, and fallback-disabled repeated pool backpressure without object
    WR post or TCP success. The fallback-disabled KVClient assertion expects an eventual `K_URMA_TRY_AGAIN` error rather
    than TCP success; the dedicated status prevents replaying exhausted URMA lanes as generic application
    `K_TRY_AGAIN`, while the manager fault UT checks the exact acquire error.
    `CircuitBrokenPeerReconnectsBeforeLargeTcpFallback` forces the provider connection into the same breaker state at
    lane acquisition, verifies that a payload above the TCP fallback limit first surfaces the breaker and limiter
    rejection, then observes eventual recovery after cooldown, renewed URMA lane acquisition and the original value.
    It does not directly observe map replacement or physically exhaust the pool; those are separate test contracts.
    Provider-side admission coverage injects
    CQE status 9 on a real remote GET writeback, keeps the requester quarantined during the assertion window, and
    verifies that subsequent ordinary and aggregate Batch Gets either carry the complete payload over TCP or return
    `K_URMA_WORKER_UNAVAILABLE` when fallback is disabled, without acquiring an URMA send lane. The target also covers
    configured-capacity concurrent remote Get, a manual `LEVEL1_` 64 concurrently started Batch Get × 101 ordinary
    sub-object scenario with exactly 64 lane releases and zero
    observed pool exhaustion (without claiming all lanes were simultaneously held), recovery after an injected
    recoverable CQE retires a send Jetty, and `LEVEL1_ConcurrentBatchGetsRecoverFromInFlightTimeoutStorm`: timeout
    releases each sealed lane while retaining observer-backed write Events. The timeout-storm case pauses production
    CQE classification, verifies timed-out Events are not deleted before polling resumes, then observes their cleanup
    after the late CQEs and verifies the same lanes remain usable.
  - `//tests/ut/worker:worker_oc_service_impl_test` drives the real single-object `GetObjectRemote(serverApi)` entry with
    a non-writable requester summary. It verifies that admission bypasses the unstable-connection check, pins the
    request to a complete TCP payload when fallback is enabled, and returns `K_URMA_WORKER_UNAVAILABLE` without an URMA
    post when fallback is disabled.
  - `UrmaClientSenderRecoveryTest.LateCqe4AfterSetTimeoutQuarantinesSender` pauses a real client-side Set CQE, forces
    the foreground wait to time out, rewrites that same delayed CQE to status 4, and verifies the next Set fast-fails
    with `K_URMA_WORKER_UNAVAILABLE` without reaching another URMA write.
  - It needs the same URMA SDK/runtime and configured device:

```bash
DS_URMA_DEV_NAME=<device> \
  bazel test //tests/st/client/object_cache:urma_send_jetty_pool_test --config=test --config=urma \
  --test_env=DS_URMA_DEV_NAME --test_output=streamed
```

## Python And Example Tests

- Python tests live under `tests/python`:
  - `test_oc_client.py`
  - `test_kv_cache_client.py`
  - `test_sc_client.py`
  - `test_device_oc_client.py`
  - `test_ds_tensor_client.py`: NPU-only tensor paths require `BUILD_HETERO_NPU=on` with ACL/torch_npu or MindSpore
    dependencies; GPU tensor coverage requires `BUILD_HETERO_GPU=on`, PyTorch, and a usable CUDA device, then runs real
    CUDA tensors through DsTensorClient D2H/H2D paths.
  - `prefetch_tests/test_multi_key_prefetch.py`
- `scripts/build_cmake.sh` runs Python tests by:
  - extracting the packaged tarball under `output`;
  - optionally installing the wheel for `run_python`;
  - starting services through `start_all`;
  - running `python3 -m unittest` in `tests/python`;
  - stopping services through `stop_all`.
- `scripts/modules/llt_util.sh` now reserves service ports through the shared ST port lease directory rather than
  random `netstat` probing; shell cleanup traps release held `flock` file descriptors on normal exit or interruption.
- `tests/python/prefetch_tests/README.md` documents a manual prefetch path:

```bash
cd PATH_TO_ROOT
bash tests/python/prefetch_tests/start_worker.sh
cd tests/python
python -m unittest test_multi_key_prefetch.TestDeviceOcClientMethods.test_device_put_and_get
```

- Example smoke tests are launched by `scripts/build_cmake.sh::run_example`, which extracts the package, sanitizes
  `LD_LIBRARY_PATH`, and runs `example/run-example.sh`.

## Reproduction Guidance

- For ST failures that mention bind/listen/readiness issues, inspect allocator diagnostics under
  `/tmp/datasystem-st-ports-${UID}`:
  - `events.log` records reserve, release, stale cleanup, skipped candidate, and quarantine events.
  - `leases/*.json` records role, test name, owner pid, root dir, and child pids for currently leased ports.
- Public client API behavior:
  - start with `tests/ut/client` or the relevant common/client UT when the behavior is local and isolated.
  - move to `tests/st/client/*_cache` when behavior depends on client-worker-master interaction.
- Object cache behavior:
  - check `ds_ut_object`, `ds_st_object_cache`, and ST paths under `tests/st/client/object_cache` or
    `tests/st/worker/object_cache`.
  - `MasterClientRecoveryDfxTest.TestGetAfterMasterRestartReRegistersClient` covers the old Object client Get
    request racing a restarted master Worker before its in-memory client registration is restored; run it with the
    existing `MasterDfxTest.TestMasterCrashAndGet` when changing client-worker recovery or Get retry behavior.
- KV cache behavior:
  - check `ds_st_kv_cache` and ST paths under `tests/st/client/kv_cache`.
  - `kv_client_heat_functional_workload_test.cpp` contains Heat-only 8-Worker/4-Client functional workloads. The
    bursty-QPS case uses a fixed seed, defaults to 10,000 QPS for 15 seconds, exports per-client QPS and scheduler task
    directions, and treats reverse directions only as ping-pong candidates because task logs do not expose object
    IDs. `IdleTargetsEvictColdPrimariesAndContinueReceiving` is enabled: clients write only to workers 0--3 and the
    test requires workers 4--7 to receive migrated primaries, spill cold data, and complete another active-to-idle
    migration after spill begins. It uses `NONE_L2_CACHE_EVICT`, so each Set is immediately read/value-checked but
    historical keys are not required to remain readable after intentional end-life eviction.
  - `KVCacheClientExistTest.TestBatchSizeLimit` verifies the 100,000-key `Exist` boundary while other batch APIs
    remain capped at 10,000; `KVCacheClientExistTest.TestConcurrentLargeBatch` runs three clients concurrently with
    32,768 missing keys each and logs the aggregate wall-clock latency.
- Stream behavior:
  - check `ds_ut_stream`, `ds_st_stream_cache`, and ST paths under `tests/st/client/stream_cache`.
- Topology, scale, failover, or Coordinator behavior:
  - start with `tests/ut/cluster`, `tests/st/client/*_scale*`, `tests/st/client/kv_cache/kv_client_coordinator_dfx_test.cpp`,
    `tests/st/cluster`, and `.repo_context/modules/runtime/topology/README.md`.
  - cluster-backed ST fixtures use an 80-second watchdog by default. Hardware-bound fixtures can override
    `ClusterTest::GetTestCaseTimeoutSecs()` locally when their startup, shutdown, or recovery lifecycle requires a
    longer bound; keep the shared default unchanged.
- Device or hetero behavior:
  - start with `ds_device_llt`, `tests/st/device`, and Python device tests under `tests/python`.
- Transport or RPC behavior:
  - start with `tests/ut/common/rpc` and `tests/st/common/rpc` for RPC-specific checks.
  - `//tests/ut/common/rpc:fanout_collector_test` covers the deadline-bound fanout collector used by brpc
    `AsyncRead(DONTWAIT)` migrations: partial completion, first-error aggregation, timeout cleanup, cleanup retry, late
    completion, and concurrent completion.

## Build-System Facts That Affect Reproduction

- `build.sh -t run` builds and runs C++ CTest tests, Python tests, and example smoke tests when the matching packages
  are enabled.
- `build.sh -t run_cases` runs existing CTest/Python/example paths without treating the action as a pure build.
- `build.sh -t run_cpp` runs CTest and excludes Java labels.
- `build.sh -t run_python` runs the Python unittest path.
- `build.sh -t run_example` runs example smoke tests.
- `scripts/build_cmake.sh::run_ut` invokes `ctest --schedule-random --parallel ${TEST_PARALLEL_JOBS}` and retries
  failed tests with lower parallelism before failing.
- `scripts/build_bazel.sh::run_bazel_testcases` runs `bazel test ... //...` whenever Bazel mode and tests are enabled.
- Coverage is available through `-c on|html`.
- Sanitizer modes are available through `-S address|thread|undefined`.
- `tests/ut` and `tests/st` link against main client, worker, master, common, and persistence libraries, so regressions
  often cross module boundaries.

## Review Notes

- Common risks:
  - adding tests to the wrong binary can hide required runtime dependencies;
  - label mistakes change CI/runtime behavior because labels are derived from naming conventions;
  - disabled and exclusive prefixes affect generated CTest properties, not just names;
  - some ST binaries generate runtime assets and helper tools as post-build steps;
  - Python tests need packaged artifacts plus running services, not only importable source files.
- Useful places to inspect when a test "should exist" but is hard to find:
  - `tests/ut/CMakeLists.txt`
  - `tests/st/CMakeLists.txt`
  - `cmake/scripts/GoogleTestToCTest.cmake`
  - `scripts/build_cmake.sh`
  - `build.sh`

## Pending Verification

- The most representative smoke-test subsets for quick local iteration are not yet curated per production module.
- The Bazel test target taxonomy under nested `BUILD.bazel` files should be deepened in a later pass.

## KVTest BRPC runtime capture

- With BRPC builtin services enabled, the same HTTP sample also captures keytable count/bytes, live bthreads,
  actual worker count/usage, local runqueue lengths, and per-method RPC concurrency (JSON detail and sum for the
  selected numeric server port). These do not depend on jemalloc statistics/profiling. Server-level concurrency
  is not used because BRPC may not increment it with unlimited concurrency. Local runqueues exclude remote/priority
  queues and suspended tasks; no global pending/suspended count is inferred. Missing metrics stay empty. The
  configuration flag `bthread_concurrency` is not collected. Existing output headers must match before appending;
  archive old CSVs on collector upgrade/downgrade. `parse_resource.py` charts the numeric runtime columns with synchronized time ranges and gaps for missing
  samples. Per-method JSON omits zero values and strips the server prefix/concurrency suffix, preserving service identity.
  Group details use sparse JSON from zero-based group index to nonzero queue length. Both details use `{}` for an
  observed all-zero sample and empty cells for unavailable data; totals still cover all entries. Start a fresh CSV
  when upgrading from the older dense detail encoding. Details remain CSV inputs.


### kvtest selective log collection

Worker collect accepts `--log-dir` to override the remote log directory in both ordinary and filtered collection. Omission preserves config-based resolution; configuration archival and standalone stdout selection remain unchanged. Coverage: `test_worker_collect_log_dir.py`.

`tests/kvtest/deploy_worker.py collect` and `deploy_client.py collect` support filename globs, literal keyword lines, and uncompressed-only collection. Worker reuses its existing repeatable `-p/--prefix` selection; Client uses the same repeatable `-p/--prefix` semantics within deploy.json and supports exact `--instance-ids` selection; neither collect CLI exposes `--pods`. `tests/kvtest/log_collect.py` owns shared argument semantics, remote filtering, disk-spooled archive transfer, and safe extraction. No separate collector CLI is required. Keyword filtering requires Python 3 and defaults to remote `grep -F`; `--keyword-engine rg` selects `rg -F` when ripgrep is installed. Plain logs are read directly by the matcher, while gzip/bzip2/xz content is streamed from Python decompression to the matcher. No-filter calls retain the legacy full collection path. Opt-in `--pod-info` names Pod directories with Pod name, current Pod IP, and Host IP; Client adds its instance ID. With no new options, collection scope, directory layout, concurrency defaults, and Client summary behavior remain unchanged. A 512-node collection can start with `--max-workers 64` and reduce it when API Server, network, or local resource pressure appears. See `tests/kvtest/README.md` for options, layout, limitations, and examples.

Regression entrypoints: `python3 -m unittest discover -s tests/kvtest/tests/python -p test_log_collect.py` plus `test_deploy_worker.py`, `test_deploy_client.py`, and `test_deploy_common.py`. These checks exercise temporary log archives and mocked transport orchestration; they do not substitute for a real large-cluster load test. Collection is an operator tool, outside the request hot path, with no service persistence or recovery format changes.

### kvtest mounted filesystem visibility

`tests/kvtest/deploy_client.py fs-check` uses the existing SSH/kubectl inventory and executes a 4 KiB fsync-and-reopen digest check on two existing Linux FUSE mounts. The controller is `tests/kvtest/fs_check.py`, and the remote POSIX probe is `tests/kvtest/tools/fs_mount_probe.py`. See `tests/kvtest/docs/agent-filesystem-benchmark.md` for example inventories, identity checks, timing boundaries and recovery scope. Run `python3 -m unittest discover -s tests/kvtest/tests/python -p test_fs_check.py` for simulated placement, transport and protocol tests. Real multi-host/kernel mount validation is separate.

The opt-in `--same-node` check requires independent mount IDs on one Linux kernel. `deploy_client.py fs-bench` selects nodes from the same inventory, runs a JSON suite on existing mounts, and writes raw case records and stderr. `fs_report.py` renders those records as HTML. The benchmark scripts are included in the existing kvtest packaging recipe.

### kvtest synchronized single-interface benchmark

`set_local`, `set_remote`, `get_local`, and `get_remote_direct` use `num_clients` measured processes with
`num_threads` threads sharing each process-local KVClient. Get preloads once and then runs a synchronized Get-only
window; failed preload Set operations are not retried, and warmup, measurement, and cleanup use only successfully
preloaded keys. A fully failed preload stops the run; partial success continues with lower effective concurrency and
is recorded as a `setup` CSV row. Set normally alternates synchronized Set and cleanup phases. For `set_local` and
`set_remote`, `cleanup_method=none` first fills the fixed round-0 data set and then continuously overwrites the same keys
without issuing Delete during measurement. A partially successful setup is
recorded and measurement continues across the complete key set, so later passes retry keys that failed during setup;
only a fully failed setup stops the run. The measured Clients delete the fixed data set after the measurement window.
`benchmark_phases.csv` is the
aggregate source of truth, while `benchmark_clients.csv` diagnoses Client start or throughput skew. Regression coverage
starts with
`tests/kvtest/tests/cxx/test_benchmark.cpp`, `test_config.cpp`, and `tests/python/test_deploy_client.py`; runtime transport
and synchronization claims still require the focused benchmark integration script. The global data set is partitioned,
not multiplied by Client count, and must contain at least one key per measured thread.
Buffer Set output preserves Set-only metrics that exclude the intervening Create calls. Set operation and cleanup
business failures are accumulated without shortening the configured rounds or duration;
execution and synchronization failures remain terminal, and any accumulated failure keeps the final exit status nonzero.
For `cleanup_method=none`, a partially successful fill is recorded as a `setup` row and keeps the final exit status
nonzero, while measurement still continues on the complete key set. Each Get warmup thread probes its retained-key
partition until its first successful read or partition exhaustion, so an unreadable first key does not discard other
preloaded candidates. Get warmup business failures are warnings and do not prevent measurement, while a warmup that
succeeds for no key across all partitions stops the run; warmup execution or synchronization failures remain terminal.


Each collect additionally archives reproduction configuration: Client copies only its input deploy/config files into the output, retaining their parent directory names (for example `aaa/deploy.json` and `aaa/config.json`), without copying other directory contents; Worker normally saves each selected Pod's remote config as `worker_config.json` in that Pod's log directory. For Worker keyword filtering, a Pod with zero matching log lines skips both its local directory and `worker_config.json`; a Pod with matches keeps the configuration beside its logs. Other log filters do not filter this configuration archive. Existing default log selection, concurrency, and summary behavior remain unchanged.


Collection CLIs no longer expose compression or extraction switches. Ordinary Kubernetes collection retains uncompressed tar transfer and local extraction; ordinary SSH Client collection retains gzip/SCP and local extraction; ordinary localhost Client collection copies files. Filename/keyword/uncompressed-only filtering retains gzip transfer and local extraction. Matching compressed source logs remain included unless `--uncompressed-only` is set. Internal archive helpers and their tests retain support for explicit archive options. Validate CLI rejection and archive behavior with `tests/kvtest/tests/python/test_collect_compression.py` plus the existing collect/deploy suites. No service hot path, concurrency policy, or persisted service format is changed. Rollback restores the CLI argument definitions and documentation; callers using removed flags must omit them.

Host selection is opt-in through `--host-filter` JSON (`include`/`exclude` arrays) only, with exclusion priority; selection precedes prefixes and batching. Kubernetes Client selection reads live HostIP once per namespace; excluded targets receive no remote collection calls. Invalid selectors fail closed. Targets with unavailable host IP are skipped with a diagnostic warning; no stale Kubernetes host IP fallback is used. Empty selection fails and API query errors still abort collection. Defaults remain unchanged. See `config/collect_hosts.json.example` under kvtest and regression suite `test_collect_targets.py` (synthetic 500-target coverage and mocked Worker/Client ordering).




- `ClientRpcCredentialOwnershipTest.FixedModeRejectsFirstEnableAndCloneKeepsRotationOwner` 检查固定模式、空 key 错误优先级与 Clone 后的 provider 配对。冷注册回归 `BrpcColdInitializationTest.PlainChannelRegistersCaptureBeforeAuthenticatedUse` 应通过精确 filter 的独立测试进程执行；混跑时其他认证测试可能已先注册，不能据此声称验证了首次初始化时机。这些用例应针对待交付的精简实现执行；旧大实现 `5b2a0d1c9` 的结果只属历史证据，不能代替当前实现回归。性能与旧二进制混部未实测。

- `OcRpcAuthIntegrationTest.*` / `OcRpcAuthOffIntegrationTest.*` replace the obsolete skipped PB-signature compatibility
  suite in `tests/st/client/object_cache/oc_auth_compatibility_test.cpp`. CMake uses `ds_st_object_cache`; rebuild
  `datasystem_worker_bin` with it. Bazel has the explicit manual `oc_auth_compatibility_test` target. Tests cover
  cross-worker writes/reads and invalid/valid key rotation on ON, plus ordinary operation after rejected first enable
  on OFF. Existing system/tenant credentials and `authorization_enable` select the startup path; the OFF fixture clears
  its keys. No additional worker flag or test-only mode setting is required.

- RPC auth reduction regression: `AuthenticateTest.RpcEntryKeepsBodyCredentialsUntrustedAndPreservesHeartbeatException`
  reuses the existing tenant test target to reject forged wire identity and missing capture at the RPC entry, preserving
  restart heartbeat exemption while denying its marker if the session reappears. The same case also exercises real loopback
  capture/Channel/production tenant admission with mocked IAM/session boundaries, checking session tenant selection,
  tenant mismatch, bad MAC rejection without a token, and token priority. This is not an external IAM-service integration
  test. Per-method facade-only tests and the
  standalone manual feasibility probe were removed together with those implementations. Historical probe results
  are not evidence for the current reduced implementation.

- Existing RPC auth regression fixtures must pass shared credential providers to remote client APIs. Initialize signed
  mesh stub caches with their provider before Coordinator topology helpers can select ordinary creators; preserve
  the same provider owner across repeated fixture setup in a process. WorkerRpcClient DoInvoke mocks capture business
  PB before Channel serialization, so their assertions cover body fields, dispatch and timeouts without expecting
  PB signatures. Embedded OFF fixtures must also use ordinary cross-process clients. Regression coverage reuses the
  existing ListenWorker, Master/KV metadata, Hetero, RemotePush, DeadPeer and embedded cases; no new cases are needed.

## Consecutive Voluntary Scale-In Primary Handoff

- `tests/st/client/object_cache/oc_client_scale_down_migrate_target_test.cpp` covers two normal voluntary scale-ins in
  three-worker clusters over URMA mock and TCP. It verifies every original value after the second normal exit; the
  concurrent variants also run Set/Delete/Get during the first migration and release the client before the second exit.
  The second leaving worker is selected from live ownership, rather than assuming a fixed worker.
- The leaving worker uses versioned, batched `GIVEUP_PRIMARY` through the existing topology-operation channel. Master
  promotion accepts acknowledged `ACTIVE` copies, persists the primary change, then removes the source location.
  Missing payloads, no eligible target, confirmation failures, or synchronous persistence failures retry the handoff.
  No PB field or front-path Set/Get RPC is added. Async RocksDB retains its existing queue-submission acknowledgement
  contract; background IO failures are logged by storage rather than returned through this callback.
- `oc_metadata_manager_topology_test.cpp` covers candidate eligibility, source version fencing, ordinary GIVEUP
  compatibility, partial batch ACK/retry, per-key locking, persisted-stage recovery, membership failure,
  and storage failure/retry. `worker_oc_service_impl_test.cpp`
  covers 300/300/1 batching plus redirect versions, version snapshot cancellation/deadline/lock handling, and drain
  retry retaining versioned handoff. These are unit tests, not real network, power-loss, or background-IO fault tests.
- The worker-side metadata redirect chain is covered by `worker_oc_service_impl_test.cpp`
  (`RedirectChainFollowsEveryHopKeepingRedirectIntent`, `RedirectChainStopsAtHopBudgetWithoutReturningSuccess`,
  `RedirectChainRevisitsStaleOwnerThenSettlesAfterViewRefresh`): a redirect response is followed hop by hop with the
  redirect intent kept so every hop re-evaluates against its own topology view, a stale responder that bounces back to
  the exiting owner converges once its view refreshes, and an unreachable chain ends in `K_TRY_AGAIN` instead of a
  false success. The batch-final redirect target and the LEAVING-owner cases are covered by
  `placement_facade_test.cpp`. The graceful-exit async L2 drain can still drop unconfirmed tasks on a
  partial-failure round — a known open defect scheduled for a follow-up PR.
- The MSET (`CreateMultiMeta`) dispatch chain is covered by `worker_oc_service_impl_test.cpp`
  (`MultiPublishCreateMultiMetaPartitionsLocalAndMultipleRedirectTargets`,
  `MultiPublishCreateMultiMetaReDispatchesUnexecutedSubRequestOnNestedRedirect`: same-node partitions re-dispatch with
  `redirect=true` so ownership is re-evaluated; `MultiPublishCreateMultiMetaPreservesConfirmedKeysWhenHopsExhausted`:
  driven through the attempt-level hook `CreateMultiMetaToDistributedMasterNtxForTest`, one partition's sub-request
  commits first and the other exhausts the redirect hop budget — the confirmed key executes exactly once with its
  version kept and only the unconfirmed key is replayed, so an NX replay can never answer existing and roll back a
  committed payload; the two keys carry distinct device blob sizes and every built request keeps its own key's sizes
  (the pending position maps back to the original publish index)). The master-side batch contract (info aborts the
  whole sub-request, all-local-final keys served
  locally) is covered by the real-manager tests in `oc_metadata_manager_topology_test.cpp`
  (`CreateMultiMetaServesAllLocalFinalKeysWhenRedirectSetEmpty`, `CreateMultiMetaNestedRedirectLeavesSubRequestUnexecuted`);
  its Bazel target depends on the shared `//tests/ut/worker:test_placement_facade` header library.
- `LEVEL1_OCL2ScaleDownTest.WriteBackScaleDownPreservesSingleAndReplicatedPayloads` (same ST file) races concurrent
  writeback L2 creates against an in-flight voluntary scale-in: it pauses the drain's data-migration transport
  (`TcpMigrateTransport.MigrateDataToRemote.delay`; the fixture pins the runtime transport to TCP with
  `-enable_urma=false` so the inject point matches the runtime selection instead of the compile macro) so the leaving
  worker stays alive during the race, verifies owner keys and concurrent keys survive the scale-in, and the first GET
  after the scale-down verifies the migrated payload. The fixture sets `-enable_l2_cache_fallback=false` so the first
  GET reads memory instead of an L2 recovery. The obs variant needs the mock OBS service script from the CI checkout
  layout and is environment-gated.
- `LEVEL1_OCScaleDownPrimaryHandoffTest.OverwriteBeforeTakeoverHandoffInvalidatesStaleReplica` (same ST file) covers
  the overwrite-vs-handoff case at the pre-takeover window: it seeds an old value with a live replica on a surviving
  worker, pauses the source's metadata-batch migration (`BatchMigrateMetadata.delay`, ahead of the handover RPC — the
  source still holds the record marked migrating and the takeover owner has received nothing yet), launches the
  overwrite from a copy-less worker asynchronously, proves the request is still pending under the pause (with the
  record migrating it can only block in the source's meta-moving retry loop), then releases the batch and asserts the
  replica holder reads the new value — i.e. the overwrite followed the authoritative holder through the migration
  instead of shortcutting to the takeover side. Pausing at the data-drain transport instead is too late: metadata has
  already been handed over by then, so a buggy direct-to-takeover route would also invalidate the old replica there.
- The upstream regression case `CoordinatorJoiningWindowTest.RoutedSetSucceedsWhileTargetStillSeesJoining` is kept by
  this PR: it pins worker2's JOINING view with an inject, and the create chain terminates on the master-side
  batch-final-owner acceptance (a genuinely-new key whose final-ring home is the receiving member is created locally
  instead of bouncing between the old owner's new-key redirect and the committed-owner fallback), so the pinned JOINING
  shape passes without trusted-final-hop acceptance.
- Use the current UB mock where UB hardware is unavailable. A skipped case is not validation.
