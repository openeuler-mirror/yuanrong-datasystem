# Worker Runtime

## URMA polling log configuration

- `urma_log_threshold_us` is a startup-only positive uint32 flag, default 500 microseconds.
  It gates only the polling gap, poll-call, and sleep INFO logs in
  `UrmaManager::PollJfcWait`; elapsed time must be strictly greater. It does not change timeouts,
  polling cadence, event mode, or `enable_urma_perf`. Worker changes require restart.
- dscli and both Helm configuration paths expose the same default; the values-based chart uses
  `global.performance.urmaLogThresholdUs`, rendered through `int64` to preserve decimal uint32 values.
  Setting 250 restores the previous diagnostic sensitivity.
  Remove the new Worker option before downgrading to a version that does not recognize it.
- Sources: common flag definitions/validators, `src/datasystem/common/rdma/urma_manager.cpp`,
  `cli/deploy/conf/worker_config.json`, and the Worker configuration under both Helm chart trees.

## Scope

- Paths:
  - `src/datasystem/worker`
  - closely related neighbors: `src/datasystem/master`, `src/datasystem/server`, `src/datasystem/protos`
- Why this module exists:
  - host the datasystem worker process and its in-process services;
  - expose common worker services, object-cache services, stream-cache services, and cluster participation behavior;
  - manage client registration, shared-memory/RPC data exchange, health, and lifecycle.
- Primary source files to verify against:
  - `src/datasystem/worker/CMakeLists.txt`
  - `src/datasystem/worker/worker_main.cpp`
  - `src/datasystem/worker/data_worker.cpp`
  - `src/datasystem/worker/worker_service_impl.cpp`
  - `src/datasystem/worker/worker_oc_server.cpp`
  - `src/datasystem/worker/worker_stream_services.h`
  - `src/datasystem/worker/worker_stream_services.cpp`
  - `src/datasystem/cluster/runtime/topology_engine.cpp`
  - `docs/source_zh_cn/design_document/cluster_management.md`

## Responsibilities

- Verified:
  - `datasystem_worker_bin` builds the `datasystem_worker` executable from `worker_main.cpp`.
  - worker runtime also builds shared and static worker libraries used by the worker executable and tests.
  - worker module owns several subareas:
    - `client_manager`
    - `object_cache`
    - `stream_cache`
    - integration with `src/datasystem/cluster`
    - `perf_service` when enabled
  - `worker_main.cpp` initializes the singleton worker, runs a signal-driven loop, performs periodic perf ticking and config monitoring, then runs `PreShutDown` and `ShutDown`.
  - `data_worker.cpp` owns top-level startup/shutdown orchestration, log initialization, THP handling, and RocksDB pre-init.
  - Parameterized `DataWorker::InitAndRun` requires a non-null `ICoordinatorDiscovery`; that overload always selects the Coordinator backend and passes the injected Discovery to `WorkerOCServer`, while paired `onStart`/`onStop` callbacks remain optional. Command-line startup instead uses `coordinator_address` to construct a static Coordinator discovery provider. Coordinator proxy initialization calls its provider once, validates and caches only the first returned address, and keeps all later RPCs fixed to it. Provider updates require rebuilding the runtime object or restarting the Worker.
  - `worker_service_impl.cpp` implements common worker service behavior such as client registration, client disconnect, shared-memory FD transfer, version checks, and auth-related request handling.
  - `authenticate.*` supplies the original method-policy table and cold-built callbacks for generic RPC entry
    authentication. ON clears untrusted PB access_key/signature, verifies the captured MAC, then publishes validated
    identity through those existing server-owned fields. Original native handlers retain token, tenant/session and
    resource permissions; IRPC signatures remain unchanged. OFF registers native adapters directly. No auth TLS,
    per-service dispatch facade, WithRpcAuth/WithTenantResolver entry, or body include template is used.
  - `request_authenticator.h` owns the immutable business-request authentication policy and its fast-path templates.
  - object-cache Create, MultiCreate, Publish, and MultiPublish handlers select authentication by request origin:
    routed requests with `is_routed=true` call `worker::AuthenticateRequest` using the signed request tenant, while
    legacy gateway requests retain the registered-client authentication path. Deploy workers with this routed-request
    branch before enabling routed Set or MSet in newer clients during rolling upgrades.
  - new object metadata and worker object-entry construction admit only `BINARY` and `HETERO` formats. The legacy
    `HASH_MAP` numeric value remains reserved for decoding historical metadata, while an unset/unknown format maps to
    `DataFormat::UNKNOWN` instead of being interpreted as `HASH_MAP`.
  - `OCMetadataManager::InitMetadataCapacity` reserves charged shared memory, 400 MiB base overhead and
    128 MiB safety margin from the finite cgroup limit, then divides the remaining bytes by 2560 per object.
    A 16 GiB limit with 14 GiB charged shared memory admits 622592 entries; less than one entry's budget
    fails startup. The capacity is fixed at initialization and counts Master metadata entries, including recovered
    entries. Source: `oc_metadata_manager.cpp`; regression suite: `OCMetadataCapacityTest` in `ds_ut_object`.
  - `CreateMultiMeta` reports capacity rejection through `failed_object_keys` and `last_rc`, with a successful RPC
    status. Redirect aggregation preserves successful keys and versions from other owners, and a later successful
    subresponse keeps any earlier error. Admission still counts the full request; this does not restore old values
    of rejected overwrites. Sources: `oc_metadata_manager.cpp`, `worker_oc_service_multi_publish_impl.cpp`.
    Regression tests: `OCMetadataCapacityTest.RejectsBatchExceedingRemainingCapacityAndAdmitsExactFit` and
    `WorkerOcServiceImplTest.MultiPublishCreateMultiMetaPreservesSuccessAcrossCapacityRejection` in `ds_ut_object`.
  - `OCMetadataManager::SaveMigrationMetadata` checks batch capacity once. When admission fails, `only_ref` records
    still transfer control state; ordinary records require existing metadata with the same version and report
    per-item failures otherwise. This fallback holds the existing entry through persistence and preserves its
    current metadata. Capacity-admitted batches retain the original save path without an extra lookup per key.
    Sources: `oc_metadata_manager.cpp`, `master_oc_service_impl.cpp`; regression tests: the migration cases in
    `OCMetadataCapacityTest` (`ds_ut_object`).
  - Single `CreateMeta` checks capacity before NX existence handling; a request reaching this path at capacity
    returns `K_OUT_OF_MEMORY`, including NX requests for existing keys. Worker single-publish preserves this error
    code. Regression test: `WorkerOcServiceImplTest.CreateMetadataPreservesCapacityRejection` in `ds_ut_object`.
  - deprecated `Hget/Hset/Hdel/Hgetall` RPC declarations remain in `WorkerOCService` to preserve generated method
    indexes, but their handlers return `K_INVALID`. `UpdateObjectInfoPb.secondary_keys` is removed with field 5
    reserved, and worker cache-invalidation notifications no longer carry a field-level hash erase path.
  - global-reference decrease treats a missing worker-to-master API after a successful owner lookup as
    `K_RPC_UNAVAILABLE`; affected ids enter the existing RPC-failure path instead of being silently skipped during a
    connection rebuild window.
  - object-cache `Exist` uses `MasterOCService.BatchExists` for keys not resolved by the unchanged local-check budget.
    Worker uses `MetadataRouteResolver::GroupOwners` on the actual business keys, querying each owner directly rather
    than routing through `P2P_DEFAULT_MASTER`. Multiple groups use background bthreads with the last group executed
    inline; joins yield rather than blocking BRPC scheduler pthreads on `std::future`. Each task has its own request
    context and result set, inherits trace context, and deducts dispatch/queue delay from the shared deadline.
    All tasks finish before results are merged or an error returns; each may still redirect during topology changes.
    Route or RPC failure leaves the caller's existing results unchanged. Single-group requests do not start a bthread.
    `BatchExistsRspPb.not_exist_indices` contains sorted, unique, zero-based indices in that RPC request;
    redirected keys remain unresolved and `meta_is_moving` invalidates the whole response until deadline-bounded retry.
    Master requires non-PENDING metadata and a readable ACK location or requester-only ACK primary, without copying
    metadata or selecting/shuffling concrete locations. `PureQueryMeta` remains for other callers and retains its
    missing/PENDING-key warning. Sources: `worker_oc_service_get_impl.cpp`, `oc_metadata_manager.cpp`, `master_object.proto`.
    `ObjectMeta::IsPrimaryWithoutCopy` ignores UNACK locations and requires an ACK at the supplied primary address.
    A primary ACK plus remote UNACK locations therefore remains readable from the primary; an all-UNACK map does not.
    The new RPC is appended to the service to preserve existing method indices. New workers require masters supporting
    `BatchExists`; there is no old-master fallback. Deploy/roll back worker and master roles as a coordinated version
    set (including co-located roles), rather than assuming arbitrary mixed-version rolling upgrades are supported.
    Focused tests: `OCMetadataManagerTopologyTest.BatchExists*`, `WorkerOcServiceImplTest.BatchExists*`;
    Bazel targets are `//tests/ut/master/object_cache:oc_metadata_manager_topology_test` and
    `//tests/ut/worker:worker_oc_service_impl_test`; CMake discovers the same existing test source files.
    `MASTER_BATCH_EXISTS`, `MASTER_BATCH_EXISTS_REDIRECT`, and `MASTER_BATCH_EXISTS_LOOKUP` measure total,
    routing, and the lookup/readability/result loop respectively; enable Bazel `--config=perf` or CMake `ENABLE_PERF`.
    `WORKER_EXIST_GROUP_OWNERS` measures only owner grouping, excluding group dispatch and RPC execution.
    Manual `OCMetadataManagerTopologyTest.DISABLED_BatchExistsHandlerBenchmark` compares handler plus serialization
    using 960 synthetic 155-byte keys, 10 warmup pairs and 100 measured pairs with alternating API order.
    It excludes routing and transport; the `PureQueryMeta` baseline retains missing-key warnings.
    Run the master target with `--test_filter='*DISABLED_BatchExistsHandlerBenchmark'`
    and `--test_arg=--gtest_also_run_disabled_tests`; do not interpret fastbuild measurements as production RPC latency.
  - `QueryMetaReqPb.skip_add_location` controls whether a query skips requester location registration, independently of
    transport type. RH2D Get sets it when the requesting Worker enables RH2D and the client request carries a nonempty
    communication ID. The flag is copied through owner fanout and redirects and only suppresses requester UNACK
    registration in memory and persistence. Metadata lookup and opportunistic local payload retrieval share the normal
    accessor path. Existing locations remain unchanged. Ordinary Get and migration keep their registration behavior.
    The no-SHM result still skips copy confirmation and retains deferred local-entry cleanup; a transport fallback
    that materializes SHM uses the existing version-checked copy-confirmation path.
    Deploy/roll back Worker and Master together: the additive field defaults to false, and an old Master does not
    implement the opt-out (signed protobuf requests also require compatible serialization). This change does not repair
    historical persisted locations or change the ordinary-Get location encoding.
    Regression entrypoints: `OCMetadataManagerTopologyTest.PrimaryWithoutCopyCountsOnlyAcknowledgedLocations`,
    `QueryMetaCanSkipRequesterLocationRegistration`, and
    `WorkerOcServiceImplTest.QueryMetaPreservesSkipAddLocationThroughFanoutAndRedirect`, in the targets above.
  - restart global-reference reconciliation is disabled by default in the Worker flag and dscli configuration because
    pure KVClient deployments do not maintain global references. ObjectClient deployments that use global references
    must explicitly enable `enable_reconciliation`; the Kubernetes Helm defaults continue to enable it for backward
    compatibility.
  - `worker_oc_server.cpp` assembles object-cache services and delegates StreamCache service assembly to
    `WorkerStreamServices`.
  - every Worker creates and initializes its local Object Cache metadata service at `worker_address`, and its local
    Stream Cache metadata service when StreamCache is enabled; metadata ownership and redirects always come from the
    immutable topology placement snapshot.
  - `worker_stream_services.cpp` provides the always-compiled definitions of 11 StreamCache Worker flags and
    `master_sc_thread_num`, preserving their original defaults and six validators independently of StreamCache feature
    compilation. `WorkerOCServer` directly constructs and calls `WorkerStreamServices`, retaining its flag registration
    object file in static Worker links. The component also owns StreamCache
    service assembly, lifecycle, metadata callbacks and resource metrics. Its OFF implementations keep those operations
    empty and report `Enabled() == false`. Bazel owns this source in the existing `worker_oc_server` target; final
    Worker/test assembly supplies the definitions without a reverse dependency from StreamCache leaf libraries.
  - topology Snapshot handling retains FAILED addresses for RPC-stub cleanup. When the same address later appears as
    ACTIVE, `WorkerOCServer` publishes the existing `RemoveDeadWorkerEvent` so the local metadata service removes the
    stale fault-worker entry.
  - async Worker notification cleanup commits RocksDB removal or update before applying the matching in-memory
    epoch mutation. A persistence failure keeps the in-memory entry so the caller can retry without losing recovery state.
  - topology member ids remain binary, topology-internal identities. Worker business UUIDs and public object-location
    ids remain printable and must not expose the topology id bytes.
  - the topology controller preserves each distinct `RESTARTING` membership generation before generic watch
    doorbell coalescing and forwards it to the Worker host on the Controller state thread. Surviving Workers then restore
    locally held metadata to the restarted current owner. Fast-restart recovery is independent of confirmed-Failure
    cleanup, which does not restore Object Cache metadata. Owner selection must use the business metadata-route helper
    so recovery follows the same topology placement as ordinary requests. The restarted Worker independently schedules
    bounded reconciliation requests to every committed metadata owner, so readiness stays closed until the existing
    completion path succeeds or reaches its bounded give-up policy.
    If a restart push times out acquiring `reconFlag_` while another source waits for clients to reconnect,
    `LockReconciliationIfWorkerUnhealthy` returns `K_TRY_AGAIN` before changing the event timestamp or source set.
    `OCNotifyWorkerManager::PushMetaToWorkerWithPeerDeadRetry` retries that same push within its existing budget.
    Ordinary notifications still return `K_NOT_READY` on lock timeout.
  - if Failure final already removed the old member, the later process is a fresh `INITIAL` admission and must not
    restore the removed identity's remote references as if it were the same restart generation.
- Pending verification:
  - complete startup sequence inside `Worker::InitWorker()` after the early initialization path already inspected;
  - all interactions between `WorkerOCServer` and replica/data-migration components.

## Build Artifacts

- Verified from `src/datasystem/worker/CMakeLists.txt`:
  - `datasystem_worker_static`
  - `datasystem_worker_shared`
  - `datasystem_worker_bin` with output name `datasystem_worker`
- Important linked neighbors:
  - `ds_master`
  - `ds_server`
  - `worker_object_cache`
  - `worker_stream_cache`
  - `worker_client_manager`
  - `topology`
- Both CMake and Bazel link the Worker executable to an unprefixed shared jemalloc, so ordinary process-heap
  `malloc`/`free` and C++ allocation use jemalloc by default. DataSystem shared-memory arenas separately retain the
  `datasystem_`-prefixed static jemalloc. The shared runtime is packaged beside the Worker under `service/lib`.
  Profiling remains opt-in: CMake and Bazel `-x on` build the process allocator with jemalloc profiling support while
  preserving the same Worker link and package layout.
- `dscli start --jemalloc_prof_conf` configures profiling only in the Worker child environment. A build-generated Python
  marker rejects this option before launch when the package was not built with `-x on`. Missing `prof:true` and
  `prof_prefix` entries are derived by dscli; the default prefix is under the resolved Worker `log_dir` at
  `jemalloc/datasystem_worker`. `dscli up` forwards the option and each remote package checks its own marker.
- `brpc_enable_builtin_services=true` also registers cached process-allocator bvars from
  `common/memory/jemalloc_stats_bvar`; disabling builtin services skips registration. Registration failure is logged
  and does not prevent Worker startup. BRPC `/vars` reads allocated, active, resident, metadata, mapped, retained,
  dirty, and muzzy values without a file exporter. The removed `jemalloc_stats` key is rejected as an unknown flag and
  must be removed from Worker configuration before upgrade.

## Runtime Entry Points

- Process entry:
  - `src/datasystem/worker/worker_main.cpp`
- Singleton orchestrator:
  - `DataWorker::GetInstance()`
- Common service implementation:
  - `WorkerServiceImpl`
- Object/stream service assembly:
  - `WorkerOCServer`

## Key Runtime Behaviors

- Startup:
  - parse and validate worker/bind addresses; the local metadata endpoint is the advertised `worker_address`
  - `WorkerServiceImpl::PopulateRegisterClientResponse` advertises the effective Ascend type. Both HIXL modes
    include `hixl_cs_enable` alongside `RegisterClientRspPb.hixl_config` (BufferPool specification or FabricMem
    AICPU unfold). Workers without configured Ascend devices advertise none of these fields.
  - for HCCS device access, parse Worker startup flags before creating the allocator. FabricMem initializes an engine
    per configured device and pre-registers default arenas before serving objects. Bound and routed HiXL writes pin each target before
    returning its address. MultiPublish claims the pending allocation IDs and releases the pins after publication.
    On an uncertain write or detected SDK disconnect the Worker holds the abandoned targets in the same 128 ms
    delayed-release queue used by UB. For a writer without a registered session the SHM reference scanner claims
    outstanding targets after the write request budget expires, then starts the same grace period. The grace is an
    operational assumption awaiting device validation. Registered writers use the existing SHM reconciliation to recover a lost create or release reply; only a writer-confirmed unused allocation enters the grace period.
    Routed HIXL Gets use request authentication at non-bound metadata owners and only return DMA descriptors
    or misses there. Ordinary and bound Gets retain session authentication. Local and forwarded HIXL ranges
    use counted SHM references on the data Worker.
    `common/object_cache/hixl_source_table.h` indexes source endpoints per Get response. A forwarded location is
    stored on the Worker's locked `ObjCacheShmUnit` only until the Get takes its snapshot via
    `GetObjEntryParams::Create`; it cannot be broadcast to another reader. On late publication a host waiter requires
    a shared refill; if all waiters need remote ranges, the bound Worker fetches one reference per waiting Get instead.
  - initialize logs and worker flags; the Git commit/branch and non-default flag snapshot are emitted immediately after
    `Logging::Start()` and before `WorkerOCServer` construction
  - node-timeout flags are strictly validated after CLI/config parsing (`ValidateNodeTimeoutFlags` in
    `common_flags_validate.cpp`): `node_timeout_s >= 3`, `node_dead_timeout_s >= 3` and `node_dead_timeout_s >
    node_timeout_s`; violations fail startup — there is no auto-adjust/clamp path anymore (the former
    `AdjustNodeTimeoutFlags` was removed). Dynamic update of `node_dead_timeout_s` is reject-only via
    `WorkerFlagValidateSpecial` (no clamping)
  - pre-initialize RocksDB storage
  - set up runtime services and signal handling
  - `DataWorker` passes injected Coordinator discovery or constructs discovery from the configured address.
  - Coordinator routing preserves the last application-level status from a valid Coordinator response when the shared
    routing budget or discovery refresh later expires. Transport/deadline status remains authoritative only when no
    Coordinator response was observed, so a recovering control plane is not misreported as network unreachability.
  - in `FLAGS_use_brpc` mode, `WorkerOCServer::InitRpcAndMemoryRuntime` calls
    `BrpcChannelFactory::EnsureGlobalInitialized()` immediately after configuring the brpc
    listen address and before any allocator/topology work. brpc::Channel::Init runs
    brpc::GlobalInitializeOrDie (pthread_once-guarded) on the first call; without pre-warm
    that first call happens inside `ConstructTopologyRuntime` via
    `CoordinatorServiceProxyBase::Range -> RpcStubCacheMgr::GetStub -> CreateBrpcChannel`,
    which would spawn the bthread worker pool inside a multi-threaded context. Pre-warming
    isolates brpc's once-init to a quiet single-threaded point. The same init path is also
    triggered idempotently at the top of `BrpcChannelFactory::Create` so client-SDK, test,
    and dsbench entrypoints also benefit. Under TSAN the brpc-internal init race in
    `bthread::TaskGroup::ready_to_run_remote` is additionally silenced by
    `//tools/tsan:default_suppressions`; see `modules/quality/build-test-debug.md`.
    `brpc_event_dispatcher_num` (or
    `DATASYSTEM_BRPC_EVENT_DISPATCHER_NUM`) can override brpc's global
    `event_dispatcher_num` before this one-shot initialization; zero preserves the upstream
    default and a positive value hashes socket I/O processing by fd across dispatchers; it does
    not parallelize accept on a single listening fd. The worker
    setting is exposed by `cli/deploy/conf/worker_config.json`, the DaemonSet Helm value
    `global.rpc.brpc.eventDispatcherNum`, and the Deployment image's `worker.config`; changing
    it requires a worker restart because brpc consumes it during process-wide one-shot init.
  - `WorkerOCServer::Init()` initializes the Coordinator proxy and builds the Worker topology engine. Callback targets are initialized before
    `TopologyEngine::Start()`, so callbacks cannot run against partially constructed services. A missing initial topology
    keeps Engine `NOT_READY` while the Coordinator establishes authority. The Worker publishes READY only after
    the first membership lease succeeds. Object-cache health remains closed until both startup reconciliation and
    committed topology placement are ready. `TopologyEngine::CheckLocalServingReady` checks availability, committed
    local membership, and placement against one immutable Snapshot, then rechecks availability; `ROLE_ISOLATED` and
    stopping states therefore cannot publish or retain startup health from a last-good Snapshot. Serving availability
    is publicly committed before its admission callback, while non-serving callbacks retain fail-close ordering. The
    Engine availability callback closes admission only for non-serving states and posts a no-I/O request to a Worker-owned
    coordinator. A serving notification does not transiently revoke an already healthy process; when recovering from
    isolation, the previously closed admission stays closed until the coordinator serializes in-process health changes
    and performs a fresh validation. The coordinator continues low-frequency single-Snapshot validation after startup,
    so local membership or placement loss closes in-process health even without another availability-level transition.
    The startup poll has no fixed topology deadline, so a slow ScaleOut keeps the joining process alive and externally
    unready instead of failing startup. Before each health refresh, that poll also reevaluates the restart-reconciliation
    give-up deadline; expiry can therefore open only the reconciliation gate even when no new topology snapshot arrives,
    while committed membership and placement checks still control health. `ReadinessProbe` owns the single
    service-health wait; brpc mode skips only the loopback RPC after health opens. SIGTERM ends that wait successfully
    so shutdown does not turn an in-progress startup into a process failure. When `health_check_path` is configured,
    `ReadinessProbe` atomically publishes one empty 0600 file only after committed membership, a placement probe, and
    Worker RPC health all succeed. The liveness thread starts afterward and only renews the existing file's mtime after
    successful checks. A confirmed liveness failure ages the mtime beyond `liveness_probe_timeout_s` so the next
    external probe observes failure without consuming a second timeout window; a later successful check can renew the
    same file before restart. Topology isolation changes in-process health and admission but never mutates this file.
    No Worker-local topology authority is persisted.
  - Worker service construction always creates the co-located metadata services before Worker services, initializes
    metadata services first, and enables local bypass only after both sides exist. Shutdown still drains topology and
    business callbacks before releasing the borrowed placement, membership, and metadata-manager dependencies.
  - Coordinator-mode witness probing uses three fixed Worker-owned loops, a bounded FIFO event queue, and an in-flight
    count. Every watch PUT contributes one independent single-target request; later target events do not cancel earlier
    work. Shutdown first rejects new probe events and clears pending work, then closes Engine watch ingress, waits for
    in-flight probe/report work to drain, and finally destroys the joined probe pool. A finite-deadline failure retains
    the Engine, pool, proxy, and callback dependencies so the same shutdown sequence can be retried safely.
  - Object-cache topology migration feeds the result of each actual remote `MigrateMetadata` RPC into the existing
    Coordinator peer-failure summary observer. Local preflight, cancellation, signing, and metadata-application errors
    are not transport observations. The first voluntary-exit request clears serving-phase peer-failure evidence; normal
    business observers remain closed after exit intent, while topology-owned outgoing migration may build fresh
    evidence as an `EXITING`/`LEAVING` reporter. The migration observer is cleared and drained before the master service
    can outlive the borrowed `TopologyEngine`.
  - when `enable_urma=true`, URMA connection warmup runs after object-cache startup/restart handling and before
    `ReadinessProbe()`: it synchronously prepares the local warmup object, then starts best-effort async peer warmup
    without delaying readiness
  - URMA warmup treats `K_WORKER_PULL_OBJECT_NOT_FOUND` for internal `_urma_` URMA warmup requests as a silent
    best-effort miss because ready-state discovery can race peer warmup-object creation; ordinary RemoteGet failures
    still use normal error logs
  - Worker Get and worker-to-worker RemoteGet URMA writeback failures return `ProviderUbFailureDetailPb` containing the
    provider Worker identity, failed write endpoint, and available raw provider/CQE status. Consumers only apply hard
    isolation when the detail identifies the actual responding Worker; RPC deadline/unavailable outcomes remain
    `SUSPECT` and do not close read-source admission, including while their active verification probe is in flight.
    A verification failure without authoritative CQE status `4` or `9` remains `SUSPECT` under bounded backoff; hard
    failure recovery stays fail-closed. Batch and oversized Get paths preserve the matching structured detail,
    including a failed object in an otherwise partially successful NotifyRemoteGet migration batch.
    Worker-to-Client and Worker-to-Worker writeback Events also carry a weak `PeerUbAdmission` owner and an operation
    token. A retained Event receiving a late status-4 CQE updates the writing Worker's self state; successful self
    recovery advances a separate generation so an older Event cannot quarantine the recovered sender. Regular and
    aggregate RemoteGet writes use the same ownership path without retaining their request payloads.
  - Foreground Worker-to-master `QueryMeta` retries transient retry-policy statuses within the caller deadline but
    treats `K_RPC_PEER_DEAD` as terminal. A cross-Worker Get therefore returns the dead metadata owner's status
    immediately instead of rebuilding the same dead peer's RPC stub until the configured request timeout expires.
    Background reconciliation and metadata push paths retain their bounded stub-rebuild retry because those operations
    are idempotent and must tolerate a restarting metadata owner.
  - `TryGetObjectFromRemote` retries after releasing object locks. When the pending key count stays unchanged,
    consecutive retries wait 0, 1, 2, 4, then at most 5 ms. A smaller pending set resets the delay. Each wait
    preserves the 100 ms cleanup budget and the Worker checks the remaining time again before retrying.
  - For ordinary non-subscribing Get, `ProcessObjectsNotExistInLocal` stops retrying a failed version when a fresh
    query still yields a sole primary absent from local membership and the object has no L2 backing. The key completes
    as `K_NOT_FOUND` and remains eligible for versioned requester rollback. A known but unreachable endpoint keeps its
    existing error handling. See `KVClientTimeoutTest.GetReturnsPromptlyWhenOnlyPrimaryHasLeft` in `ds_st_kv_cache`.
  - `DeleteObjectsMetaUnacked`, used by remote-Get failure paths that retained an exact `QueryMeta` version, sends
    `RemoveMetaReqPb::ROLLBACK_UNACK`. The metadata owner removes the requester location only when that version still
    matches and the location remains `UNACK`; an `ACK`, a newer version, or a missing location is an idempotent no-op,
    while a future version is rejected. Persistent location deletion commits before the in-memory erase; deleting the
    final `NONE_L2_CACHE_EVICT` location removes the location and metadata column-family keys in one ordered RocksDB
    batch, so a storage failure keeps both memory and persistence available for retry. When acknowledged copies remain,
    rollback waits for the ordered location-only delete to complete before erasing memory for the same reason. Worker
    cleanup requires an
    explicit per-key response and never falls back to `NORMAL`; only an RPC-successful, completely empty response from
    an older owner stops that cleanup batch with a rate-limited compatibility warning. RPC errors, including an explicit
    `K_NOT_SUPPORTED`, remain retryable. Deploy metadata owners before Workers when rolling out this cause, because an
    older proto3 owner safely no-ops the unknown enum but cannot acknowledge it.
  - Object-cache request retry backoff and contended SHM read-latch retry use cooperative bthread sleep; an interrupted
    pthread fallback resumes the remaining backoff instead of shortening it. LocalMaster delete fanout initiates each
    eligible asynchronous Worker notification before collecting responses, without a pthread-pool `future.get()` join.
    Publish requests that reach the pre-Master deadline gate coalesce one pending 200 ms metadata-owner probe per owner
    in FIFO order behind a single fixed executor. Per-owner 100 ms throttling remains in force without advancing on
    coalesced triggers, so concurrent owners keep producing topology failure-observer samples without blocking Publish.
  - Worker heartbeat and the UB-health membership sidecar publish exactly one self record. The service overwrites both
    Worker identity and incarnation at the publication boundary, so peer observations cannot leak into a self summary.
    Consumers reject stale epochs, retired incarnations, and summaries whose incarnation does not match the registered
    Worker. Accepting a trusted new incarnation clears process-local evidence for that endpoint so the restarted Worker
    can be readmitted. Lease expiry alone removes only the global quarantine and retains process-local evidence.
  - Each endpoint-and-incarnation port-health trigger keeps one delayed recheck for two seconds after the most recent
    trigger. The first trigger still starts an immediate query; repeated triggers debounce only the delayed recheck. A
    confirmed all-good first response does not cancel it; an all-bad response, endpoint removal, or incarnation
    replacement does.
    Only a due tail query consumes this deadline; a late first query or earlier retry preserves it. A new trigger
    during an in-flight tail query establishes another last-trigger-plus-two-seconds tail.
    The existing verifier owns this deadline and coalesces duplicate observations without adding timers or threads.
    `WorkerSelfPortHealth::QueryUbPortHealth` forces one serialized, bounded fresh provider query before replying, and
    returns a refresh failure rather than presenting cached facts as verified. Client and Worker verification RPCs use a
    four-second timeout cap independent of the Client business channel timeout. The three-second monitor wait
    includes the one-second provider start interval and a two-second refresh budget; it does not cancel or bound the
    provider call itself. Business requests do not wait for these background verification tasks.
  - Remote Worker UB-port verification owns a fixed four-thread `worker-ub-health` pool, matching the four-query
    concurrency limit. The threads remain available until pool shutdown instead of being retired while idle and
    recreated during a later fault probe.
  - Multi-Worker URMA startup begins non-blocking local-sender verification only after the local topology member is
    `ACTIVE`; `INITIAL` and `JOINING` do not create UB failure evidence, and a single Worker skips this peer-dependent
    verification. Startup verification stays `SUSPECT` and writable unless an authoritative CQE status `4` or `9`
    identifies a hard failure. The long-lived URMA warmup controller serializes dedicated one-byte recovery writes
    outside admission locks. Trusted provider-local ERROR 4 remains a Local Observation for the Worker
    itself; the Worker's own lease-published summary is treated as an echo rather than an external recovery fence, so a
    successful self probe can publish the next writable summary instead of deadlocking behind its previous deny fact.
  - `WorkerWorkerTransportService.ProbeProviderUbRecovery` is the heartbeat-independent Client recovery control path.
    It returns the current self summary with the topology membership id as incarnation, rejects a stale expected
    incarnation, and skips data-plane work while the self summary is non-writable. Once writable, it imports the
    requesting Client's Jetty and dedicated recovery segment without serializing an unused reverse segment table, then
    issues one one-byte Worker-to-Client UB WRITE; it never substitutes a business response as recovery evidence.
  - object-cache worker-to-master RPC warmup also starts before `ReadinessProbe()`: a best-effort asynchronous startup
    task reads immutable topology snapshots until the ready member set is stable or the startup warmup window expires;
    later Snapshot publication callbacks enqueue bounded warmup for newly ready members
- Steady state:
  - accept/register clients
  - manage shared-memory or socket-based FD passing for client-worker IPC
  - serve object-cache and stream-cache requests
  - tick perf manager, drive lightweight metrics summary emission, and monitor config changes
  - after Coordinator becomes unreachable, a Worker with a last-good committed Snapshot keeps business
    admission open in `CONTROL_DEGRADED` while periodic authoritative exact reads continue. The Engine reuses the
    bounded Worker-to-Worker control-backend probe against every committed peer: a peer quorum reporting the same fresh
    `UNAVAILABLE` authority stamp confirms a cluster-wide backend outage, while any matching `AVAILABLE` report confirms
    the local Worker's backend path is isolated only after three consecutive probe rounds. Peer transport failures alone
    remain inconclusive to avoid correlated all-Worker isolation. Confirmed local isolation closes admission and arms
    the full node-dead timeout before `SIGKILL`; an authoritative exact read clears the confirmation/death state and is
    the only path back to `NORMAL`. A Coordinator keepalive that explicitly observes a stale or missing membership key
    queues one forced same-Leader Ensure; concurrent in-flight completion cannot consume that signal, while repeated
    pending signals coalesce on the existing single-thread ensure loop.
  - memory-rebalance scheduling cross-checks ResourceManager candidates against one current immutable topology
    Snapshot and assigns only `ACTIVE` sources and targets. Before the first Snapshot is available, it preserves the
    resource-readiness fallback instead of blocking scheduling. Failed workers report structured failure
    attribution: source/no-candidate failures cool the source, target failures cool the target, control-plane failures
    cool neither, and unknown reports cool only the attempted source-target pair. Cooldowns expire only
    by their steady-clock TTL and are not erased by the affected Worker's next resource report. An active topology
    batch suspends new tasks, cached-task replay, and successor chaining. Tasks created before that batch are marked
    topology-stale; a stable topology version jump applies the same invalidation even when the scheduler did not observe
    the active phase. If tasks were created through the resource-readiness fallback before the first Snapshot, the first
    stable Snapshot also marks them stale and enters the stabilization barrier; an idle scheduler still accepts its
    first stable Snapshot without delay. Matching terminal results close task accounting, but neither the task nor its
    cached successor is replayed after stabilization. Memory rebalance resumes only after a one-second steady-clock cooldown
    and one fresh resource report from every `ACTIVE` member; the report that first observes the final snapshot counts
    toward that barrier. A Worker already executing a task rechecks topology before
    each bounded local migration batch and stops at that boundary when a topology batch starts; partial progress is
    reported without requesting a successor.
  - NodeSelector passes the exact master address that returned each rebalance task to RebalanceExecutor. Before every
    bounded migration batch, the executor expires the task when that assigned master is `FAILED`, locally unreachable,
    or absent from the current topology; a successor master reconstructs scheduling from later resource reports rather
    than accepting completion for the predecessor's in-memory task.
  - Object migration combines topology role and UB admission. Ordinary sources and every new target must be `ACTIVE`;
    topology ScaleIn sources may remain `ACTIVE/PRE_LEAVING/LEAVING`. An incoming request already sent to a target is
    admitted while that target is `ACTIVE/PRE_LEAVING`; `JOINING/LEAVING/FAILED` reject it. Sender connection creation
    and per-batch admission, redirect, rebalance, recovery, and primary selection continue to require `ACTIVE`.
    Rebalance rechecks before candidate selection and every bounded batch.
    Background URMA migration uses only the NotifyRemoteGet write path; its failures preserve the source Provider
    operator. Every migration batch rechecks both source and target admission, so a source failure stops following
    batches instead of being misattributed to a target. Recovery
    probes use a manager-owned, independently registered 4 KiB source segment; Worker startup does not initialize the
    client `UB_TRANSPORT` allocation pool solely for the one-byte probe.
  - Worker-to-worker migration responses distinguish success, failed, and skipped object keys as three mutually
    exclusive sets. `skipped_object_keys` (in `MigrateDataRspPb` and `NotifyRemoteGetRspPb`)
    carries objects the target could not process because master metadata was not found (deleted concurrently, or
    meta-is-moving). The source `MigrateDataHandler` inserts `skipKeys` into `skipIds_` and excludes them from
    `successIds` before calling `ReleaseResources`, so skipped objects are never released at the source. Three migration
    paths route metadata-not-found to skipped: TCP `FillObjectsLocked` and URMA write `NotifyRemoteGet` entry plus
    `ReportUnattemptedObjects` catch-all. `needModifyPrimary` objects (equal-version
    copies already on target) are included in the metadata query set so that the skip check only fires when master
    genuinely has no metadata, not merely because the key was not queried. For SPILL migrations via `NotifyRemoteGet`,
    `is_spill` gates `ReplacePrimary`/`CreateMultiCopyMeta`/`ClearNeedDelete`: when `is_spill=true`, the target skips
    `CreateMultiCopyMeta`, executes `ReplacePrimary`, and clears `needDelete`, so the source's primary pointer transfers
    to the target before the source releases data. `RebalanceExecutor` treats skipped objects as non-failure
    (`failedObjects` excludes skipIds) and, when a batch is all-skip after partial success, retries candidate selection
    with a task-local `taskSkippedKeys` set so `SelectCandidates` scans past previously-skipped objects to find valid
    candidates behind them. `skippedObjects` is reported in task completion logs for observability.
  - Published full topology snapshots drive UB-state lifecycle reconciliation. Explicitly removed Worker addresses
    enter a `2 * node_timeout_s` grace period, after which local/global/incarnation buckets are removed and a bounded
    TTL tombstone rejects old incarnation replay. The warmup background loop prunes expired tombstones even when no
    later topology snapshot is published. Lease-empty UB snapshots still clear only Global Fact. Client routing
    filters immediately remove trusted/global/local-observation buckets for addresses absent from authoritative routing
    topology.
- Shutdown:
  - Parameterized lifecycle callbacks run outside `initMutex_`; once `onStart` is attempted, cleanup invokes `onStop` exactly once. The first lifecycle error is returned while later cleanup errors are logged, and internal shutdown always continues.
  - `PreShutDown` then `ShutDown`
  - `DataWorker` relinquishes its `WorkerOCServer` owner before returning from `ShutDown`, including error paths. The
    server and topology component destructors provide the final safe-stop/join fallback, so runtime-owned objects are
    destroyed before later-created function-local singleton dependencies begin static teardown.
  - During voluntary ScaleIn, the leaving node's local RocksDB cannot recover metadata created after the migration
    scan. Route creates to the committed owner first so existing keys retain NX and overwrite semantics. For missing
    keys on a LEAVING owner, `EvaluateRedirectInSnapshot` redirects to the batch-final owner, which can serve locally.
    Overlapping batches retain committed ownership. Follow explicit redirects with bounded hops and return
    `K_TRY_AGAIN` on an unreachable chain. For `CreateMultiMeta`, retry only unconfirmed keys and preserve original
    indices for per-key fields. Replaying a committed NX create can roll back a payload whose metadata survives.
    A create routed before the batch arrives can still commit after the one-shot scan.
  - voluntary ScaleIn records exit intent, immediately returns `K_SCALE_DOWN` from RPC health, closes ordinary write
    admission, starts both local drain helpers and then starts the retrying EXITING publisher. Routed Append keeps
    serving existing primaries until each key freezes. Helper startup precedes EXITING publication. With the
    leaving intercept disabled, direct/bound-client writes retain the legacy path until the authoritative topology data
    drain begins; Gets remain available for objects that have not migrated yet. Incoming migration admission remains a
    separate gate because failure/rejoin cleanup also closes it and must be able to resume ordinary traffic after
    reconciliation.
    Voluntary ScaleIn continues waiting for local clients and asynchronous tasks while EXITING publication proceeds.
    The topology data-drain callback waits for both conditions before it
    marks data drain started, rejects any remaining direct writes, or selects the local object snapshot. It does not add
    a process-wide in-flight write fence: writes already inside their processors keep the existing request-timeout and
    migration ordering behavior. This preserves the bound-client drain contract when EXITING reaches the Coordinator
    first; final process-health
    termination happens after topology removal or the bounded removal attempt. The Worker keeps its Engine,
    callback executor, and lease
    alive until a current immutable snapshot no longer contains the local member; only then may process shutdown begin.
    This preserves the source for the whole ScaleIn task barrier. The external process manager remains the bounded final
    termination authority when the control plane cannot complete the transition.
  - if a restarted Worker reads its local member as `LEAVING`, it claims the process-local exit fence before fallible
    helper-thread startup, keeps READY closed, and retries creation of only a missing pre-shutdown worker after a partial
    failure; the startup exact-snapshot pass propagates a persistent startup failure. The same lazy Worker-owned thread,
    rather than the Engine Snapshot callback, publishes or republishes EXITING for both planned and recovered ScaleIn
    with capped exponential backoff and per-Worker jitter. Removal
    terminally cancels that publisher, prevents an older concurrent `LEAVING` callback from re-arming it, and requests
    process shutdown once. An initial publication that races synchronous Snapshot delivery during Engine startup is
    woken immediately by the Engine-RUNNING transition instead of waiting for backend-failure backoff. The publisher
    keeps retrying until authoritative removal or process shutdown; an independent
    give-up budget would recreate a permanent `LEAVING` state. This recovery is address-local and therefore independent
    for every member in a multi-Worker ScaleIn batch; it deliberately does not replay `PRE_LEAVING`.
  - the graceful-exit topology retries (`PublishExitingMembership` -> `TopologyEngine::MarkExiting`, and
    `WaitForTopologyRemoval` -> poll until the local member is gone from the authoritative snapshot) are bounded by the
    worker-owned constexpr `LOSSLESS_EXIT_GRACE` (worker_oc_server.cpp; 120s in production, 10s under `WITH_TESTS` so
    the lossless-exit ST case finishes in tens of seconds) through the
    `RetryUntilSuccessDuringGracefulExit(func, grace)` overload in `common/util/rpc_util.h`; on grace expiry it logs
    "Graceful-exit retry gave up before success" once and returns the last error. `PreShutDown` runs both topology
    steps best-effort (`LOG_IF_ERROR`, never early-return) and always reaches `RemoveWriteBackIdsLocation` cleanup
    before returning the topology status. `WaitClientsExit` uses the same bounded grace; when a same-node client does
    not unregister in time, the Worker logs the remaining client diagnostics and proceeds with already-published data.
  - after authoritative topology removal, an empty membership snapshot marks full-cluster shutdown: the Worker
    immediately tells object metadata to discard TTL work, and later shutdown stops the TTL producer before draining its
    shared async pool. For partial removal, TTL work continues only while local metadata exists and its version does not
    postdate the task's original expiration timestamp; retries preserve that original timestamp, and migrated or
    recreated keys are pruned before each notification retry and before retry requeue. An already-running worker RPC is
    not force-cancelled.
  - ordinary metadata mutations remain rejected after local ScaleIn exit intent, but the fenced callback
    propagates its non-empty `businessOperationId` as `RemoveMetaReqPb.topology_operation_id`. Metadata owners use that
    marker only to allow the callback's own idempotent remove/give-up-primary effects. The data phase, final source
    cleanup, and redirect retries must all preserve the same marker; ordinary requests leave the field unset.
  - the object-cache `Create`, `Publish`, `MultiCreate`, and `MultiPublish` entrypoints share one atomic admission gate.
    The high bit closes admission and the remaining bits count in-flight writes, making close-versus-admit linearizable
    without a hot-path mutex. Topology-managed exit closes the gate before publishing exit intent; routed writes can
    use the existing redirect response, direct writes receive `K_SCALE_DOWN`, and the topology data callback waits for
    admitted writes to finish before taking its migration snapshot. This gate is deliberately separate from incoming
    migration admission. Read-only RPCs keep their existing behavior. Worker shutdown always follows the lossless
    topology exit path.
  - Before allocating shared memory, `MultiCreateImpl` checks logical object capacity (metadata and aggregate padding)
    and physical pool capacity (jemalloc size class per standalone object or aggregate group). These pool-wide limits
    do not model per-device FabricMem partitions. Only the oversized-batch NX recheck uses timed read locks to
    detect concurrent publication before returning `K_NO_SPACE`. Recheck timeouts propagate. Temporary memory
    pressure still follows the allocation and eviction retry path.
  - Routed Create/MultiCreate requests may carry client-generated allocation UUIDs. The Worker validates each UUID,
    uses it directly as the `shmId`, and reserves it in a short-lived TBB concurrent hash set before allocating memory.
    A completed duplicate returns `K_DUPLICATED`; an in-flight duplicate returns `K_TRY_AGAIN`; neither path allocates a
    second region. Legacy requests without allocation UUIDs retain Worker-generated IDs. The reservation accessor is
    released before allocator work and the entry is erased by RAII after response construction and reference insertion.
  - metadata ownership task ranges do not describe where object data is physically resident. After the source's
    metadata tasks finish, ScaleIn drains its complete local object table once per source/batch. Metadata migration
    and prepared cleanup remain constrained by each task's `IKeyFilter`.
  - On the first call to `CloseClientWriteAdmission`, `BeginScaleIn` sets a steady-clock deadline two seconds ahead.
    `MigrateAppendData` skips empty lists and waits only for the remaining interval after ordinary and L2 migration.
    `MigrateAppends` groups up to 300 keys subject to its byte budget. The source freezes new reservations per key,
    drains admitted writes outside the object lock and keeps the published snapshot readable.
    TCP pushes ordered fragments in `MigrateData`. UB uses `NotifyRemoteGet` and pulls groups of up to 32 keys via
    `BatchGetObjectRemote`, with per-object TCP fallback. The target compacts published values and stages registered
    but unpublished keys without a record. It groups `ReplacePrimary` by metadata owner with `remove_location=true`.
    The target activates confirmed keys per group. The source retires confirmed entries after the batch reply.
    Only published, unfrozen Append primaries qualify for metadata recovery. Directory moves use the ordinary
    remaining TTL in whole seconds. The target caches the directory TTL from its metadata query.
  - ScaleIn drain migration targets come from `MetadataRouteResolver::GroupMigrateTargets` (one
    `EvaluateRedirectBatch` per chunk of at most `PlacementFacade::kMaxBatchKeys` keys; the L2 object drain submits
    through the same grouping): a key whose committed owner is the leaving Worker follows the ScaleIn redirect
    override (its post-scale-in token takeover owner), replica keys follow their committed owner, and keys without a
    redirect override keep the address-order standby demotion (`FindNextActiveMember`) as fallback. Redirect retries
    pre-check target admission and track a per-target pin budget; keys whose target is not admissible or exhausts
    the budget escape to the address-order chain instead of being pinned to a dead or failing owner. Redirect retries
    keep a persistent per-target selector and call `UpdateForRedirect` per round, so revisiting a full target
    escalates the stage (FIRST→FINAL) and the drain stays live.
  - topology-task ScaleIn senders accept only `ACTIVE` destinations, while receivers tolerate `PRE_LEAVING` for
    already-selected or in-flight socket/direct/NotifyRemoteGet work. At the start of its own ScaleIn data callback, a
    source atomically closes incoming migration admission and waits within the callback deadline for every admitted
    request to finish before selecting its local drain snapshot. Subsequent requests are rejected; timeout keeps the
    gate closed and returns an explicit error. Concurrent leavers cannot exchange objects after either member takes its
    drain snapshot.
  - tear down runtime services and service threads
  - `WorkerOCServer` first drains business RPC ingress and then calls only `TopologyEngine::Shutdown(deadline)`. The Engine closes role-specific
    event sources through its existing ingress/backend ownership. Any timeout preserves the full dependency chain for a
    later retry; borrowed Store/Proxy
    and business callback owners outlive the Engine. The abnormal destructor path first stops Rebalance, NodeSelector,
    and Worker background threads. If bounded shutdown did not converge, it performs a final safe Engine join while
    metadata/service callback targets remain alive; it then shuts down the metadata/service borrowers, resets their
    endpoint and route adapters, destroys ResourceManager and its rebalance scheduler before their borrowed membership
    view, and finally destroys Engine before Store/Proxy/callback owners.

## Cluster And Metadata Notes

- Verified:
  - Workers use Coordinator for membership, leases and topology, and local RocksDB for object metadata.
  - `WorkerOCServer` shares the selected discovery instance between its Coordinator proxy and watch service.
    Its topology builder passes the proxy and watch ingress to the existing Coordinator backend.
  - topology Snapshot publication only coalesces the newest master-RPC warmup request on the Engine callback thread.
    One Worker background task scans that Snapshot, warms only new or changed member generations, and never queues one
    task or repeats one RPC for every unchanged member on every topology version.
  - ordinary Object/Stream/Master paths retain only the narrow capability they use: prebound
    `MetadataRouteResolver`, `PlacementFacade`, `MembershipEndpointView`, immutable Snapshot, or an Object-specific
    endpoint policy. `WorkerOCServiceImpl` is the sole business lifecycle owner allowed to retain a non-owning Engine
    pointer for semantic lifecycle and cold Host queries.
  - `WorkerOCService.QueryAndGet` is the metadata-affine direct-read entrypoint. It returns resident local objects over
    SHM, UB, or bounded TCP payloads and uses routed `PureQueryMeta` for misses and staged Appends. Redirect handling
    stays inside Worker without changing `QueryMeta` semantics. The service handler owns only Worker-state validation
    and delegates request reading, authentication, response delivery, SHM rollback, access recording, and slow logging
    to `WorkerQueryAndGetImpl`. Ordinary local probes remain side-effect free. A local Append read can resolve a staged
    copy outside the object lock and activate it if the directory confirms the local primary and matching version.
    Local probes do not pull remote data, subscribe, create placeholders, load from L2, or insert cache entries.
    Each key has one positional result. A result without `data_result` delegates the read to the Client replica phase.
- Review caution:
  - topology behavior is spread across flags, `WorkerOCServer`, and `src/datasystem/cluster`, so config-only changes
    may still impact worker request routing and recovery behavior.

## Review And Bugfix Notes

- Common change risks:
  - edits in `worker_service_impl.cpp` can break both normal client registration and shared-memory flows;
  - changes in `worker_oc_server.cpp` can affect many runtime flags and service combinations at once;
  - worker startup/shutdown ordering is sensitive because the singleton owns the full process lifecycle.
- Important invariants:
  - worker runtime expects valid worker address configuration before serving traffic;
  - primary and routed auxiliary SHM sessions use separate lock ID ranges of `max_client_num` slots each.
    Both ranges are represented in object lock metadata. Only primary sessions use the SHM decrement-reference queue.
    On client loss, the worker releases the session's object latches before returning its lock ID.
  - `PreShutDown` is a meaningful phase distinct from `ShutDown`;
  - coordination uses injected Coordinator discovery or a configured Coordinator endpoint.
  - changes that must finish before Kubernetes readiness should run before `ReadinessProbe()` writes the ready-check
    file; background work that only optimizes later traffic should start after core services are registered and avoid
    delaying `Worker::InitWorker()` completion.
  - URMA connection warmup must not add client/KVClient dependencies; worker-side discovery uses Worker topology state and worker-side remote-get helpers.
  - URMA warmup object races should stay out of normal warning/error logs so operators do not confuse internal best-effort
    warmup misses with user request failures.
  - Worker-master RPC warmup is one-way per initiating worker. Startup Snapshot reads warm each Worker's outbound paths,
    and Snapshot publication callbacks cover old-node to new-node paths during scale-out without a Rocks membership
    mirror.
  - topology routing distinguishes a real redirect from a ScaleOut transfer barrier. Structured callers receive
    `moving=true`; legacy boolean callers receive `true` with an empty target address so they defer the operation instead
    of redirecting back to the committed source or mutating metadata while migration is in flight.
  - the worker OBJECT_COUNT resource metric reports the live `objectTable` entry count; the `WORKER_OBJECT_COUNT`
    and `WORKER_ALLOCATED_MEMORY_SIZE` kv_metrics gauges are refreshed inside the same ResMetricCollector handlers
    (OBJECT_COUNT / OBJECT_SIZE) each scan, so when the collector is initialized both export channels carry one
    collection snapshot per scan (the kv_metrics Tick may lag one scan) and no per-RPC gauge refresh exists on
    service entrypoints; registering with monitoring disabled at startup leaves the handlers dormant until restart.
    After a migration rollback, rolled back pre-existing entries are removed from the object table after their
    data cleanup is attempted, whether the staged copy was a memory-resident husk.
- Useful files during debugging:
  - `src/datasystem/worker/worker_main.cpp`
  - `src/datasystem/worker/data_worker.cpp`
  - `src/datasystem/worker/worker_service_impl.cpp`
  - `src/datasystem/worker/worker_oc_server.cpp`
  - `src/datasystem/cluster/*`

## Fast Verification

- Build worker and tests:
  - `bash build.sh -t build`
- Run common topology UT after building tests:
  - `cd build && ./bin/ds_ut --gtest_filter=TopologyRepositoryTest.*:ClusterRegistryTest.*:ClusterMembershipTest.*:WorkerDirectoryTest.*:TopologyChangeHandlerTest.*`
- Run focused fault-worker convergence coverage after building `ds_ut` and `ds_ut_object`:
  - `build/tests/ut/ds_ut --gtest_filter=WorkerOCServerTest.*`
  - `build/tests/ut/ds_ut_object --gtest_filter=OCNotifyWorkerManagerTest.TestDeadWorker*:OCNotifyWorkerManagerTest.TestTransientFaultWorker*:OCNotifyWorkerManagerTest.TestFaultWorkerCanOnlyUpgrade*:OCNotifyWorkerManagerTest.TestRemoveDeadWorkerEvent*:OCNotifyWorkerManagerTest.TestClearAsyncWorkerOpKeepsRetryStateOnPersistenceFailure`
- The equivalent Bazel targets are registered, but the current master dependency closure is blocked before test
  execution by the unrelated `tests/st/cluster/external_cluster.cpp` missing-header baseline issue.
- Run system tests that exercise worker/runtime paths:
  - `bash build.sh -t run_cases -l st`
- Helpful binaries from test build:
  - `datasystem_worker`
  - `ds_st`
  - `ds_st_object_cache`
  - `ds_st_kv_cache`
  - `ds_st_stream_cache`

## Open Questions

- Which worker flags are safe to classify as “hot config” versus startup-only in future docs?
- Should hash-ring CLI operations live in this document permanently, or move to a deployment/ops-focused module later?

## Coordinator write candidates

Coordinator WORKER adds a membership-prefix watch. `TopologyEngine::EnqueueCoordinationEvent` consumes those events synchronously with watch-identity and per-address revision fencing; it does not enqueue the full membership snapshot. `MembershipEndpointView` owns an independently locked READY candidate index, read only when Create / Publish rejects admission. A request-key and rejecting-worker hash rotates the starting point; at most three ACTIVE, locally reachable candidates are copied after examining at most twelve entries. Candidate lookup takes the observation read lock before the candidate-index read lock; update paths take only one of these locks. RESET clears obsolete generations, including empty initial snapshots. Backend update lock order is backend watch, membership events, then candidate view. Topology engine contract tests cover initial replay, stale events, deletion, reset, and watch replacement.

## Object-cache eviction lock scheduling

- `WorkerOcEvictionManager` protects policy routes with `SharedMutex` and per-key migration stripes with
  `bthread::Mutex`. Route and stripe locks retain their existing scopes/order across TBB operations, whose
  patched backoff can yield in RPC bthreads. The stable-route fast path remains unchanged.
- `EvictionManagerTest.PolicyRouteContentionPreservesBthreadProgress` and
  `PolicyMigrationContentionPreservesBthreadProgress` exercise scheduler progress under contention.

- ON RPC admission verifies MAC before original business preconditions; bad-MAC error precedence is an accepted
  behavior change. The protected method set and first-request scope remain unchanged. Token takes precedence; IAM
  receives the original request/session tenant. Native handlers retain session fallback, tenant equality, and resource
  permissions. Identity travels in the server-owned PB after entry validation, never in TLS or RequestContext.
- HealthCheck without a client ID and Heartbeat without a session keep their original exemptions. An exempt Heartbeat
  receives a server-local nonempty-signature/empty-AK marker: if its client reappears before the native exist branch,
  AuthenticateRequest rejects it before authenticated FD cleanup. This keeps a second existence snapshot from granting
  permission. The original SystemAuthEnabled short circuit remains on the normal OFF path.
- Master/peer/SC MAC calls are removed from business methods; native adapters and original bodies are reused.
  MigrateSCMetadata authenticates its complete encoded PB, including notifications, through the shared RPC digest.
  GetObjMetaInfo keeps its existing
  system-key/authorization_enable access restriction. PerfServiceImpl implements the existing IPerfService for native
  adapter binding; its original two methods remain. Local direct calls do not verify RPC MAC.

- RPC authentication reuses configured system/tenant AK/SK and the existing `authorization_enable` tenant switch.
  `AkSkManager::ServerAuthEnabled()` reports whether the configured verification map is nonempty; initialization
  installs `BrpcAuthCapture` when that map is nonempty or tenant authorization is enabled. It then registers both
  original-name and companion-name generic `BrpcAuthService` wrappers borrowing the original native adapter. Without
  configured keys or tenant authorization, native adapters remain direct. Worker startup initializes IAM and creates
  one immutable `RequestAuthenticator` before services are constructed. Business requests bypass client-table lookup
  when both system AK/SK and IAM are disabled; otherwise they retain the existing tenant and session checks. The SDK
  writes the request-context tenant when present and otherwise falls back to the connection tenant. WorkerOCServer
  owns the request authenticator, wrappers/adapters, and capture factory until RPC shutdown drains handlers, including
  partial registration failure. Cache creators are fixed immediately after InitAkSk, before H2D/URMA/topology can
  initialize the singleton; Coordinator creators remain native.

## Object Metadata Persistence Boundary

- `ObjectMetaStore` persists metadata and auxiliary state only through RocksDB. `rocksdb_write_mode=none` disables
  local object metadata persistence; the independent L2 metadata requirement flag retains its business meaning.
- Startup directly loads local tables; RocksDB access errors propagate. Legacy health-marker-based ETCD fallback is
  removed, so absence of that old marker does not cause an otherwise readable local database to be rejected.
- Worker Get queries the metadata owner and retains existing missing/dead-owner status behavior without ETCD object
  fallback. Worker TCP migration preserves locations, references, notifications and deletion records. The receiver
  persists auxiliary records before reporting migration success; the source retains acknowledgement ordering.
- ETCD write queues, queue metrics and migration replay of ETCD pending elements are removed. RocksDB, object-data
  persistence, slot recovery coordination, and business task completion remain separate lifecycle responsibilities.
- Coordination startup uses Coordinator discovery. Metastore service and parameters
  are removed; CLI and Helm select only retained backends.

- Pending Worker operations participate in TCP migration even without a main object metadata record. Batch-local
  snapshots carry existing operation epochs; target persistence precedes acknowledgement, and source cleanup only
  removes the acknowledged epoch. An acknowledged business record is finalized before task cleanup. A changed task epoch returns `K_TRY_AGAIN`;
  retries retain only the remaining task state, without replaying the acknowledged nested references. Conflicts are
  bounded to three attempts before returning an error to the migration owner.
- `MigrateMetadataRspPb.supports_task_only_worker_ops` is an additive capability acknowledgement. A new source keeps
  task-only pending operations and stops with `K_NOT_SUPPORTED` when an empty preflight request finds an old target,
  before sending reference mutations. Upgrade the target first or allow pending tasks to drain.

- Heartbeat recovery probes reuse the client RPC authentication mode and owned credential provider through
  `CreateRpcChannel`; the stable per-Worker connection group isolates stale pooled sockets without bypassing signing.
