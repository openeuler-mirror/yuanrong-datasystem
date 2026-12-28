# Client SDK

## Bound Worker SHM cleanup after scale-in

- The Object Client's registration listener closes request admission when a successful heartbeat reports voluntary
  scale-down. Admission closure does not count as timeout cleanup: subsequent failed heartbeats still invoke the
  Worker timeout cleanup once after the negotiated dead-timeout interval.
- The listener owns the per-outage timeout marker. Successful ordinary heartbeats or successful resource recovery
  reset it; pending recovery and explicit listener shutdown do not rearm cleanup. Existing recovery callbacks keep
  queue teardown and mmap-table retirement serialized through the WorkerFailover recovery mutex.
- Passive RPC heartbeat loss retains the same timeout cleanup path. Table retirement drops its owned references;
  outstanding Buffers and pin tasks may retain entries, whose final destruction performs deferred unpin/munmap.
- Sources: `src/datasystem/client/worker_api/listen_worker.{h,cpp}` and
  `src/datasystem/client/object_cache/worker_failover.cpp`.
- Regression: `ClientWorkerCommonApiTest.WorkerTimeoutCleanupRunsOnceAfterScaleDownAdmissionCloses` and
  `WorkerTimeoutCleanupStillRunsForPassiveWorkerLoss` in `tests/ut/client/client_worker_common_api_test.cpp`.

## ObjectClient routing consolidation

The target design is recorded in `docs/source_zh_cn/design_document/object_client_unified_routing.md` and its review
companion. The source currently implements the following consolidation boundary:

- Business methods live in `ObjectClientImpl` without a broad file split. The implementation removes
  BoundMode/RoutedMode and standby switching, and reuses Routing plus endpoint transport/session ownership.
- ObjectClient keeps one primary registration session and one ListenWorker for heartbeat, recovery admission,
  FD notifications and shutdown. Router/Transport connections do not add listeners. SHM auxiliary sessions retain
  their own maintenance. Routing removes the global LOCAL admission gate for remote operations, while
  session-specific checks remain.
- Exist, Delete, QuerySize, Expire, GetObjMetaInfo and GetMetaInfo have one typed implementation in
  `ObjectControlRpcClient` for both local-preference and routed targets. Tenant-bearing routed calls set
  `is_routed=true`; device Delete and GetMetaInfo keep their fixed primary target and device flags. The legacy
  IClientWorkerApi and ClientWorkerRemoteApi no longer declare or implement these RPCs.
- Device Delete keeps the legacy bounded retries on the primary worker, including the per-attempt RPC timeout.
- `WorkerRpcDispatcher` acquires DataPlaneManager's endpoint-cached WorkerRpcClient, records `NOT_SENT`,
  `MAY_HAVE_EXECUTED` or `RESPONSE_RECEIVED`, and tears down a failed cached peer.
  `WorkerRpcClient::InvokeObjectRpc` is the
  stable WorkerOCService call primitive. New business RPCs add no operation-specific WorkerRpcClient,
  WorkerRpcDispatcher, TransportLayer or legacy client-worker method.
- Control calls retain one atomically acquired RPC client snapshot per request. ObjectClientImpl revokes the
  published snapshot before stopping routing and transport. The endpoint manager rejects acquisition during shutdown,
  and the dispatcher retains any endpoint already acquired until its RPC returns.
- ObjectClientImpl owns target selection, retry policy and result aggregation. `enableLocalCache` affects target
  selection before the typed control implementation runs. RunControlQuery and ExistHandler own routed query retries;
  fixed-primary queries retain bounded same-target retries. RunControlMutation may select another worker only when
  endpoint acquisition failed before dispatch, so a dispatched Delete or Expire is not replayed. Exist sends the whole
  batch to one target: with `enableLocalCache` it goes through RunControlQuery, which prefers the bound worker and
  switches worker on failure; without `enableLocalCache` it keeps per-metadata-owner fan-out.
- The local-ingress URMA Get path resolves object metadata through the same GetObjMetaInfo implementation before
  entering ClientWorkerRemoteApi::Get. ClientWorkerRemoteApi retains session, data-path and resource-lifecycle
  responsibilities without an internal metadata RPC fallback.
- Primary and auxiliary identities, resource generations, connection snapshot lifetime and cleanup access remain
  distinct even though their ordinary control RPC implementation is shared.
- WorkerFailover retains primary registration/reference recovery, SHM cleanup and queue rebuild. The implementation
  removes its global switching state and preserves UB health feedback independently of switching.
- Scope excludes historical bug fixes and extra features, including device host publish workflow changes.
  Adapt callers where removed mode/slot/switch interfaces or RPC consolidation require it, preserving semantics.
  Reuse transport optimizations and credential snapshots; no data-transfer rewrite or credential fanout redesign.
  Preserve unsupported UpdateAkSk with local cache disabled.
- Preserve LOCAL-only global-reference semantics and resource-bound Buffer operations. With local cache enabled,
  prefer LOCAL and fall back to routing/direct replica reads; otherwise route directly. Read-only control requests
  may choose another worker after a routing or connection failure. Delete and Expire change workers only when the RPC
  has not been dispatched. Existing implementation facts below remain current.

## StreamCache build variants

- `BUILD_STREAM_CACHE` defaults OFF; SDK headers, bindings and package exports follow this value.
- `build.sh --stream-cache on/off` selects the same feature for CMake and Bazel; the value is a separate argument.
- Build-time Python consumers use `<build>/generated`, including `_build_features.py` and the native module.
- Python LLT (`run_ut_python`) uses the matching installed wheel. Do not prepend `<build>/generated` there: that package
  omits the CLI subtree and would shadow the complete wheel.
- CMake SDK configs export `Datasystem_STREAM_CACHE_ENABLED`; example selection follows the selected SDK.
- Maven retains its existing output paths; Stream source and test selection follows the build switch.
- Integrated TransferEngine Python tests use the generated package; standalone tests retain their source package.

## Single-key UB Create rollback

- After successful Worker Create, `UbTransporter::Create` installs a stack-only rollback guard before allocating
  local buffer metadata or interning the returned shm ID. Local UB allocation failure, invalid handles, unsupported
  responses and owner-construction failure schedule release through the routed Worker's `ShmSendBufferOwner`.
- Once the owner is attached, the guard transfers responsibility to it before `ObjectBufferInternal::Create`.
  Failed final buffer construction releases through owner destruction; successful buffers retain their reference.
- The guard borrows synchronous call state; the asynchronous release task owns copies. Create and release RPC exceptions
  are contained. Existing bounded retries remain; unavailable pools, rejected submissions,
  persistent heap exhaustion and exhausted retries still depend on Worker client-lost cleanup.
- RPC-result ambiguity remains owned by `TransportLayer` allocation-ID cleanup. MCreate and UB delayed-write buffer
  lifetime policies are unchanged. No public API, configuration, wire format or persistent state changes are required.
- Regression: `UbCreateRollbackTest.*` in `tests/ut/client/transport_test.cpp` exercises the actual UB Create control
  flow with fake local allocation and RPCs, including ownership transfer and cleanup failures. It does not verify DMA
  or prove that Worker physical memory is reclaimed; those require separate integration validation.

## Routed SHM read-reference handoff

- `ShmTransporter::Get/BatchGet` and `ObjectMetadataClient::ApplyResults` register response references before
  validation/materialization. Legacy per-client reference accounting registers the whole response first, including
  duplicate shm IDs; modern per-read accounting skips that extra registration scan.
- `ShmReadResponseGuard` is a stack-only response cursor. Unconsumed response entries are released on early return;
  consumed entries transfer their reference to `ShmReceiveBufferOwner` before FD reception or mmap. The same owner
  binds the mmap entry and reaches the successful Buffer; failed construction destroys it and schedules release.
- Release uses the endpoint SHM session identity, not the primary SDK identity used by routed Create. Unknown outcomes
  of decrement RPCs are not retried: existing session close/client-lost cleanup remains the fallback, including owner
  allocation failure and unavailable release pools. This does not add a public API, protocol field, or Worker reclaim
  policy. Rolling back the client change restores the previous behavior without persistent-state migration.
- Source: `transport/data_plane/shm_connection.{h,cpp}`, `shm_receive_buffer_owner.{h,cpp}`,
  `shm_transporter.h`, and `transport/metadata/object_metadata_client.cpp`, under
  `src/datasystem/client/object_cache/`.
- Regression entry: `tests/ut/client/transport_test.cpp`, `ReferenceCountingModes/ShmReadReferenceTest.*`.
  It covers both negotiated reference-counting modes, actual SCM_RIGHTS request-ID mismatch, successful owner lifetime,
  batch partial construction/validation failure, QueryAndGet fallback, and release failure. Linux build/run is required.
- End-to-end regression: `tests/st/client/kv_cache/kv_client_get_fd_cleanup_test.cpp`,
  `KVClientGetFdCleanupTest.LEVEL2_FailedGetsDoNotExhaustWorkerShm`. It injects a received FD request-ID mismatch
  after real FD reception, repeatedly writes/failed-reads/deletes 8 MiB objects beyond a 128 MiB Worker quota,
  and asserts subsequent Set/Get success plus empty Worker reference metrics without replacing the SHM session.
  Hard reclaim and object TTL are disabled. Baseline reproduction requires the same test-only injection hook;
  the original socket desynchronization trigger is outside this test's scope.

## SHM FD response synchronization

- `ShmFdChannel` keeps its existing channel mutex across request numbering, RPC, and reception. Complete responses
  with `0 < receivedRequestId < requestId_` are closed and discarded before receiving again; only the matching
  response is checked against the current request's FD count. Draining does not send another RPC.
- Each receive iteration uses `RemainingTimeoutMs` and the original socket timeout/`SockRecvFd` path. The common
  receiver still retries `EAGAIN/EWOULDBLOCK`, so this is a between-receives budget check, not a strict deadline for
  an individual blocked receive. SCMTCP partial-message recovery remains outside this fix.
- Zero/future IDs, current-response count mismatches, and receive errors return failure and close received FDs,
  preserving the channel for subsequent requests. Existing read-reference release behavior is unchanged.
- Only FD acquisition on mmap misses changes; no new lock, thread, protocol field, public API, or persistent state.
  A client binary rollback restores the previous stale-response failure behavior.
- Regression: `ShmFdReceiveTest.*` in `tests/ut/client/transport_test.cpp` covers abandoned RPC responses,
  stale FD closure, an expired budget before reception, and reuse after validation failure.

## Scope

- Paths:
  - `include/datasystem/*`
  - `src/datasystem/client`
  - `src/datasystem/pybind_api`
  - `python/yr/datasystem`
- Why this module exists:
  - provide the user-facing client APIs for KV, Object, Stream, hetero, and context operations;
  - connect SDK calls to worker/master services through shared memory, RPC, and optional device transfer paths;
  - expose the same core capabilities across C++ and Python.
- Public header inclusion:
  - KV, Object, and hetero users include `datasystem/kv_client.h`, `datasystem/object_client.h`, and
    `datasystem/hetero_client.h` directly.
  - Stream users explicitly include `datasystem/stream_client.h`, as shown by `example/cpp/stream_client_example.cpp`.
- Primary source files to verify against:
  - `include/datasystem/kv_client.h`
  - `include/datasystem/object_client.h`
  - `include/datasystem/stream_client.h`
  - `include/datasystem/hetero_client.h`
  - `include/datasystem/context/context.h`
  - `include/datasystem/utils/connection.h`

  - `src/datasystem/client/CMakeLists.txt`
  - `src/datasystem/client/kv_cache/kv_client.cpp`
  - `src/datasystem/client/object_cache/object_client.cpp`
  - `src/datasystem/client/object_cache/object_client_impl.cpp`
  - `src/datasystem/client/transport/transport_layer.cpp`
  - `src/datasystem/client/transport/object_read/object_read_flow.cpp`
  - `src/datasystem/client/stream_cache/stream_client.cpp`
  - `src/datasystem/client/hetero_cache/hetero_client.cpp`
  - `src/datasystem/client/context/context.cpp`
  - `src/datasystem/client/service_discovery.cpp`
  - `src/datasystem/pybind_api/pybind_register_*.cpp`
  - `python/yr/datasystem/*.py`

## Responsibilities

- Verified:
  - Client-worker startup warmup reuses the real Set/Get path: 20 same-node 256 KiB objects followed by 80 one-byte
    meta-owner objects. The sequence remains serial because startup experiments found no tail-latency benefit from
    16-way warmup. Warmup shares one fixed 500 ms budget and passes its remaining time into Create, Publish, and Get, so
    a 20 ms business `requestTimeoutMs` cannot abort the initialization warmup. Runtime calls keep their original
    timeout because the override defaults to zero. Warmup runs for every transport mode and is independent of
    URMA runtime enablement. The existing placement-policy split
    covers both `enableLocalCache=true` and `false`, and the meta-owner phase exercises the normal worker outbound path
    without a separate probe protocol. The same-node phase retains its 256 KiB data-plane probes when URMA is enabled;
    other transports use the one-byte connection probe so enabling their warmup does not reserve allocator arenas in
    low-capacity workers. The Master cleans up successfully created warmup objects when their five-second TTL expires.
  - `datasystem` shared library is built from `src/datasystem/client/*` and is the main user-facing client library.
  - Public client entrypoints are the direct `KVClient`, `ObjectClient`, `StreamClient`, and `HeteroClient` classes; callers construct and initialize only the semantics they use.
  - `ConnectOptions` is the common connection/auth/config carrier for C++ clients. For Object/KV Host traffic,
    `transportProtocols` lists the allowed network data protocols in priority order. The default is AUTO,
    represented by an empty list. An omitted or empty list selects `[TCP]` in an SDK
    built without `USE_URMA` and `[URMA, TCP]` in an SDK built with it, including Mock. Resolve this once in the SDK
    before freezing the process policy. The registered Worker's URMA flag does not determine this choice.
    If local URMA initialization fails, AUTO and `[URMA, TCP]` log the cause and use ordinary TCP for Host network
    traffic until the Client process restarts. Reconnecting or switching Workers must preserve that decision.
    A Client configured for Direct Pipeline H2D can initialize with TCP or SHM. A direct H2D request requires
    a working URMA runtime and device. The local Worker pipeline keeps its existing requirements.
  - For Object/KV Host data, the effective protocol list governs network traffic.
    Same-host SHM is selected first. If unavailable, normal network selection applies. TCP first skips Client URMA
    initialization and retains TCP retries even for `[TCP, URMA]`. Use `[URMA]` for strict URMA or `[URMA, TCP]` to
    permit ordinary TCP after explicit local runtime initialization failure or an empty successful Exchange reply.
    A timeout, RPC failure or import error preserves the current same-generation mode (initially UNKNOWN).
    Retry after cooldown to recover UB. Only eligible UB operations may use bounded TCP fallback. SHM unavailability
    alone does not consume that allowance. If the Client cannot prepare a UB Get receive buffer, AUTO and
    `[URMA, TCP]` may use the existing TCP payload read path without reserving fallback quota. Strict `[URMA]`
    returns an error for this preparation failure. This request-level choice leaves the negotiated mode unchanged.
    The common Object/KV system test helper selects explicit TCP. UB-specific and AUTO tests select their own policy.
    The first valid effective list is frozen for the Client process. Ordinary TCP requests do not publish a
    negotiated mode.
    Append changes paths only before a reservation or publish has started.
    An Exchange reply without URMA parameters confirms TCP for that endpoint. The actual RPC executor publishes the
    result, and concurrent waiters reuse it. Ordinary TCP payload authorization still follows the local protocol list.
  - `KVClientConfig::Builder::UrmaLogThresholdUs` sets the startup-only process-wide
    `urma_log_threshold_us` (default 500 microseconds, positive uint32). It uses the existing first-KV-Init
    snapshot and conflict rules, has no environment variable, and cannot be updated through UpdateConfig.
    Only URMA polling gap, poll-call, and sleep INFO logs use this threshold;
    elapsed time must be strictly greater, independently of `enable_urma_perf` and subject to log severity.
    Polling reads an independent atomic threshold published by successful flag validation, so Object/Hetero Init
    may start URMA before the first KV Init without racing the ordinary flag variable.
    Regression target: `dynamic_config_updater_ut` (threshold defaults/publication, Builder validation,
    runtime rejection).
  - `KVClientConfig` carries first-Init process settings. In addition to logging and monitoring, its
    `UrmaSendLaneCountPerPeer` Builder setter configures the Client's outbound per-peer URMA send-lane cap; the
    connection snapshots `min(configured cap, process lane-pool size)` when it is constructed.
  - `ConnectOptions::enableLocalCache` defaults to `true`; setting it to `false` routes full-object `Get` through
    `TransportLayer`, which batches metadata queries by meta owner and reads successful keys independently, while the
    default path keeps the existing client-worker behavior.
  - KV and Object client code share the same deep backend implementation through `object_cache::ObjectClientImpl`.
  - In BRPC mode, every public `KVClient` operation establishes a `ScopedClientRequestContext` before validation,
    tracing, or backend calls. Standalone calls receive a fresh bthread-local context instead of inheriting pthread
    fallback trace/deadline state after M:N migration. The fresh context selectively preserves the caller-owned tenant
    id and trace prefix while resetting request-scoped trace ids, deadlines, and latency; calls made with an
    active request context preserve that context. When a standalone call actually tracks a client-to-worker transport,
    the scope publishes only its final transport kind to a separate bthread-local completed-call result so callers can
    query it after the temporary context exits; no other request state is copied back. A fallback Reset/Record clears
    this published result, which keeps non-KV client tracker behavior unchanged. The scope is a no-op in ZMQ mode. This
    boundary currently covers `KVClient` only; the other SDK client families remain unchanged.
  - General batch APIs accept up to 10,000 keys. `Exist` accepts up to 100,000 keys, so one query can cover the
    32,768 cache blocks required by a 1 Mi-token context with 32 tokens per key.
  - Python `KVClient.append` binds `ObjectClientImpl::Append` with expanded keyword arguments and rejects
    `enableLocalCache=True` clients with `K_NOT_SUPPORTED`, matching the C++ Append contract. The pybind lambda
    constructs the C++ `AppendParam` from those arguments; the binding records `DS_KV_CLIENT_APPEND` access logs
    via `AppendOptions`.
  - Public `KVClient::Get` overloads and their Python, Java, and Go facades do not expose a per-call subscription
    timeout. They pass zero to the shared object-client backend, so an absent or unpublished object is not awaited;
    `ConnectOptions::requestTimeoutMs` remains the whole-call deadline. `ObjectClient::Get` retains its explicit
    `subTimeoutMs` contract, and the Worker/Master subscription protocol is unchanged.
  - `KVClient::MGetH2D` requires every input key to be unique and returns `K_INVALID` before pipeline dispatch when
    duplicates are present. This constraint is specific to the KV pipeline H2D path, whose transfer state is tracked
    per input request; it does not change `HeteroClient::MGetH2D`.
  - `client::TransportLayer` provides worker-address-based `Get` plus transport-native `Create`/`Set` primitives. Its
    TCP Set path publishes an RPC payload, while its UB Set path writes the payload through URMA and publishes an empty
    payload, with bounded TCP fallback on UB write failure. `ObjectClientImpl::Put` uses these primitives for the
    non-SHM routed Set path and keeps one worker address fixed across Create, payload transfer, and Publish.
    Transport-owned BRPC channels use the SDK request and connection timeouts; foreground RPCs further clamp the
    per-call timeout to the remaining API deadline.
  - `enable_ub_fault_isolation`, set through `KVClientConfig::Builder::UbFaultIsolationEnable` or the
    `DATASYSTEM_ENABLE_UB_FAULT_ISOLATION` environment variable, decides whether this Client SDK process applies UB
    port-health results as policy. The first Client `Init` of any kind resolves the value once and every later Client
    reuses it, so a later `Init` cannot flip a Client that is already serving; before that resolution the switch
    mirrors the flag. The default is enabled, and the switch never disables Worker-side UB isolation. When it is off,
    Client components
    are still created and still receive health summaries, but the results stay inert at five boundaries: local port
    admission always accepts, `UbHealthFilter` availability always accepts, the failure-report entries never quarantine
    the current request's Provider or write target, local UB writes arm no late-completion observer, and the routing
    snapshot publishes no port health, so scheduling keeps every UB path UNKNOWN. Recovery entries are no-ops as well,
    so no verification or recovery RPC is sent.
  - Client-direct Get preserves structured Provider UB failure details even when the data RPC fails. A hard Provider
    ERROR 4 immediately creates requester-local read-source admission evidence; a later request checks each endpoint
    group once, skips the quarantined source with `K_URMA_DATA_WORKER_UNAVAILABLE`, and continues with the next replica.
    Heartbeat health summaries share the same filter but are bound to the responding Worker endpoint and fenced by
    Worker incarnation plus monotonically increasing epoch before they can affect routing or replica admission. A
    same-incarnation passive summary with a non-pending, non-all-BAD port-health fact directly clears an existing
    verified write-target isolation and its scheduled recovery query when the fact has a strictly newer health epoch,
    or completes a cached same-epoch pending fact with identical port counts. This path only benefits Clients that
    receive a business response from the isolated Worker; Clients without that carrier retain the existing scheduled
    query fallback, and passive all-BAD summaries still only trigger verification. Passive write recovery does not clear
    requester-local read-source evidence. The requester tags local evidence with the latest trusted incarnation learned
    from topology
    membership or a validated heartbeat. Evidence learned before either source establishes the endpoint identity is
    unversioned and is cleared
    when the first trusted incarnation arrives. A different trusted incarnation clears evidence belonging to the old
    Worker process. For the same incarnation, repeated writable summaries preserve newer hard local evidence, while a
    validated global unavailable-to-writable epoch transition clears the matching client-local quarantine. Ordinary
    topology refresh and Global Fact lease expiry do not silently clear versioned local evidence. Global summary reads
    use a shared lock because Direct Read admission is a read-mostly foreground path. When heartbeat summaries are
    disabled or delayed, a quarantined Provider is recovered by the existing TransportLayer reconcile thread rather
    than business retries: after admission backoff expires, the Client sends an endpoint-scoped control RPC, capped at
    three seconds independently of the SDK request timeout, that pulls the Worker's current self summary. A non-writable
    summary keeps the endpoint quarantined and raises the next
    backoff. A writable summary permits the Worker to perform a dedicated one-byte Worker-to-Client UB WRITE into the
    Client's manager-owned probe segment. The recovery request creates that segment before handshake construction and
    serializes only its descriptor, so probe control cost does not scale with the Client's complete registered-segment
    table. Recovery commits only when that CQE succeeds and the endpoint, topology incarnation, and Client-local probe
    epoch still match. Healthy endpoints are not polled, and the foreground Direct Read path performs no additional RPC.
  - Routed same-host Get uses one endpoint-scoped SHM session per target Worker. Object metadata, reference acquisition,
    and `DecreaseReference` use the client-facing `WorkerOCService`; only fd-session bootstrap and control
    (`GetSocketPath`, `RegisterClient`, `GetClientFd`, `DisconnectClient`) use `WorkerService`.
    Periodic session maintenance uses a dedicated client data-plane thread pool and never shares the asynchronous
    reference-release queue, so a release backlog cannot delay Worker liveness updates.
    Voluntary scale-down, restart, heartbeat failure, and other Worker cleanup paths retain the normal five-millisecond
    CUDA host-memory unregister interval. Normal Object/KV Client shutdown sets a Client-wide exit flag before SHM
    transport cleanup, so every entry owned by that Client skips the unregister interval even when a Buffer delays entry
    destruction.
    `ShmTransporter` never falls back to `WorkerWorkerOCService.GetObjectRemote` for an SHM candidate. Each session owns
    its fd-passing socket and private `MmapManager`, while returned Buffers retain a session/mmap owner that releases the
    reference to the actual data Worker. Session failure closes the socket so Worker client-lost cleanup resolves any
    ambiguous Get-side reference increase before a new session is used. Target SHM capability is probed through that
    target Worker's `GetSocketPath` and `RegisterClient`; the initial bound Worker's `IsShmEnable()` is not a capability
    gate for another endpoint. If an SHM-candidate target does not publish an fd-passing endpoint, or rejects
    `RegisterClient` because lossless ScaleIn has entered draining while the object still resides there, the direct
    read keeps the metadata-selected Worker and uses bounded transport fallback: UB first when URMA is enabled, then
    TCP. Only transport/capability failures advance the fallback chain; object, authentication, and application errors
    are returned unchanged. Every candidate shares the public Get deadline and is attempted at most once. A data Worker
    `K_NOT_FOUND` is terminal because it is returned after Worker-side retries are exhausted; among not-found statuses,
    only `K_WORKER_PULL_OBJECT_NOT_FOUND` remains eligible for Client replica retry. The path
    covers topology propagation and selection/admission races after the proactive draining-state route takes effect;
    it never falls back to a Worker-to-Worker object RPC. Routed
    Create/MCreate uses a local payload buffer and never resolves a target Worker's fd
    through the initially bound Worker's fd channel or mmap namespace. If Worker allocation succeeds but local
    `ObjectBuffer` materialization fails, the transporter decreases every allocation returned by that Create/MCreate
    response before propagating the local error. `ObjectBuffer` tracks local allocation ownership independently from
    the Worker `shmId`, so routed payload buffers are freed locally while the `shmId` remains available for Worker
    reference release. Active sessions schedule a bounded
    `WorkerService.Heartbeat` through the process
    `TimerQueue` and dedicated maintenance pool; this maintains the Worker liveness timestamp, removes expired fds from the
    session mmap table while live Buffers retain their mmap entry, and acknowledges those fds on the next heartbeat so
    the Worker can reuse them. Routed SHM Buffers use the target session's `RegisterClientRsp.lock_id` for their metadata
    latch rather than the SDK's initially bound Worker lock id. Transport selection/admission, session, fd-channel,
    auth, legacy reference state, and the mmap manager/table use bthread mutex/RWLock/condition-variable primitives
    because these paths can be entered from brpc/bthread execution contexts.
  - Shared-memory mmap entries submit CUDA host-memory registration to one client-wide serial pin worker.
    Their last-reference deleter submits unregistration, unmapping, and final entry destruction to a separate
    client-wide serial unmap worker, so the thread releasing the entry does not wait for fragmented unregistration.
    Both workers share one operation mutex, so whole-mapping registration and unregistration cannot overlap, although
    the two queues do not provide global FIFO ordering. An mmap is usable immediately: KV `Create`/`MCreate` and both
    Buffer-returning `Get` variants expose the Worker SHM directly without waiting for registration or allocating a
    temporary Host buffer. Registration and unregistration divide each Worker mapping into fixed 64 MiB fragments
    (with a smaller tail fragment when needed) and wait 5 ms between fragments during normal Worker cleanup, including
    voluntary scale-down. Removing an mmap entry marks it retired before dropping the table reference, so a queued or
    running registration stops after any in-flight fragment returns and unregisters only its successfully registered
    prefix. Object/KV Client shutdown likewise stops registration after any in-flight fragment returns, skips all
    remaining registration fragments and their intervals, and skips the unregister interval. After unregistration,
    `ShmMmapTableEntry` uses a fixed 512 MiB unmap fragment size. A 1 ms sleep occurs only between fragments,
    including during client shutdown; single-fragment mappings and the last fragment have no trailing sleep.
    `ObjectClientTest` enables the test-only `ShmMmapTableEntry.UnmapMemory.skipSleep` injection to bypass these
    intervals without skipping unmapping, and clears it during teardown.
    For HugeTLB mappings, `Init` obtains the actual page size from the received fd using `fstatfs` before mmap and fd close; query/type failures reject initialization.
    Unmap fragments are rounded up to that page size, while the total release length remains the original mapping size;
    client cleanup does not pad unaligned mapping lengths. On the first fragment failure, cleanup retries once for
    the still-owned continuous suffix starting at the failed offset, then stops; an already released prefix is never
    retried. If suffix cleanup also fails, its offset, length and errno are logged. Both attempts contribute to timing.
    After cleanup, up to three slowest `munmap` calls are logged in one line in descending duration order,
    with their one-based fragment numbers and elapsed microseconds, excluding sleeps. The same log reports
    `totalElapsedUs` including sleeps and `unmapElapsedUs` summing only the syscalls. The `mmap success` log
    reports syscall-only `elapsedUs`, excluding `madvise` and fd close. Client
    `DsCudaMemcpyAsync` splits H2D/D2H ranges at those planned fragment boundaries only when the Host pointer belongs to
    a Worker SHM mapping; other Host memory is submitted as one copy. The pin task retains the mmap entry, so shutdown
    cannot unpin or unmap it while registration is still running. Per-fragment register/unregister start and finish
    details are `VLOG(1)`; failures remain `ERROR`, while each whole Worker mapping emits `INFO` start/finish summaries
    with elapsed time and failure counts. A `DsCudaMemcpyAsync` crossing fragment boundaries emits one `VLOG(1)`
    summary. With VLOG disabled, operations exceeding 100 ms still emit thresholded `INFO` diagnostics:
    `CUDA_HOST_SLOW` measures a register/unregister callback, `CUDA_MEMCPY_SLOW` measures each memcpy callback,
    and `CUDA_MEMCPY_PREPARE_SLOW` measures registry lookup, split preparation, and the existing cross-fragment log.
    Each process independently rate-limits six categories: register, unregister, memcpy H2D/D2H, and prepare H2D/D2H.
    The first slow event is admitted immediately; later admissions are at least 10 seconds apart per category.
    The limiter uses `CudaSlowLogState` and `TryAcquireCudaSlowLog` in the existing
    `common/device/nvidia/cuda_host_memory.h/.cpp`. It uses relaxed atomics and one CAS attempt without a mutex or
    retry loop, only for slow events.
    Each admitted log includes `suppressed_count`; concurrent suppressions may be attributed to this or the next log.
    `suppressed_max_us` reports the best-effort maximum suppressed duration, excluding the admitted operation.
    It uses one relaxed atomic CAS attempt without retry; contention may underestimate the maximum. Count and maximum
    are independently exchanged with zero on admission and may be attributed to adjacent logs at concurrent boundaries.
    Suppressed events do not trigger a timer-based summary: they are reported only on a later admitted slow event.
    Admission does not bypass the existing INFO severity or request-sampling filters.
    Host callback timing starts after the start log; slow diagnostics include elapsed microseconds and an end Unix
    timestamp in microseconds captured before log emission. These are host-side durations, not GPU execution times;
    reconstructing the start from the end timestamp is approximate. Unregister reports size zero because its callback
    has no size argument. A callback exception makes its return-code field invalid. Diagnostics appear only after
    the call returns or throws, do not detect permanently stuck calls, and do not change CUDA synchronization.
    Fast fragments retain their existing VLOG level; whole-mapping summaries and error logs remain unchanged.
    Worker mapping publication copies live weak entries under a writer-only mutex and atomically publishes an
    immutable registry Snapshot. Concurrent `DsCudaMemcpyAsync` range lookups atomically retain and scan one Snapshot,
    so they neither block publication nor invoke a CUDA callback while holding an internal registry lock.
    CUDA-enabled applications must call `KVClient::RegisterCudaFuncs` before initializing any `KVClient`; the first
    valid process-wide callback table is frozen, and later registration attempts are ignored with a warning. All four
    callbacks (`hostRegister`, `hostUnregister`, `getErrorString`, and `memcpyAsync`) must be non-null for registration
    to be valid. Pin, unpin, and memcpy operations each use one synchronized callback snapshot without holding the
    publication lock while invoking application code.
  - Mmap entries own the SCM_RIGHTS fd copies received from the worker and close them after mapping.
  - `client::TransportLayer` also provides internal same-worker `MCreate`/`MSet` primitives. TCP MCreate allocates local
    buffers and MSet sends one positional MultiPublish payload; UB MCreate uses one MultiCreate RPC, MSet pipelines
    non-blocking per-object URMA writes in bounded groups, and failed writes use bounded TCP payload fallback in the
    same MultiPublish RPC. With local
    cache disabled, public key/value `ObjectClientImpl::MSet` groups keys with the configured data-placement policy
    and sends each same-worker group through these primitives; with local cache enabled it preserves the legacy
    client-worker batch path.
  - Buffer-based `ObjectClientImpl::MSet` preserves the `ExistenceOpt` recorded by its matching `MCreate`. The MCreate
    existence check is an early allocation filter; the final MultiPublish carries NX so the Worker object table and
    metadata owner arbitrate concurrent writers atomically. NX-existing keys remain successful no-ops, while mixing
    non-placeholder Buffers with different existence options in one MSet is rejected before any publish.
  - `ObjectClientImpl` initializes `Routing` and `TransportLayer` for both local-cache settings. With
    `enableLocalCache=true`, ordinary operations prefer the healthy LOCAL session and route through the hash ring when
    LOCAL is absent, recovering, draining or disconnected. With `enableLocalCache=false`, ordinary operations route
    directly. Set/MSet follow `ConnectOptions::dataPlacementPolicy`; Get/MGet resolve metadata-selected replicas and
    may still use same-host SHM. Unavailable workers are excluded during bounded retries. LOCAL-only reference,
    Buffer-resource and device operations retain the main-session admission check.
    The shared TransportLayer runtime also owns the process-local UB port-health admission gate. A raw provider/CQE
    status 4 from
    a client UB write requests an asynchronous `urma_user_ctl` port query; it does not itself quarantine the sender.
    Only a valid all-BAD result closes the eight Host data entry paths: `Create`, `Put`, `Get`, buffer `Set`, buffer
    `MSet`, `MCreate`, key/value `MSet`, and `Publish`; rejection uses `K_URMA_WORKER_UNAVAILABLE`. This node-level gate
    intentionally applies before SHM/UB/TCP selection: after the client process confirms that every local UB port is
    BAD, it rejects all Host object data APIs rather than allowing a request that will later require the unavailable
    local UB endpoint. The foreground request that supplied CQE 4 keeps its existing fallback/result semantics because
    the port query is asynchronous; cleanup of that request uses TCP rather than the failed UB path.
    The bound primary Worker keeps its verified SHM fd-transfer capability in TransportLayer, so local-cache operations
    retain the direct SHM path without inferring locality from the topology hostId map. Worker loss and timeout clear
    the capability; recovery publishes it again only after registration and local SHM resource rebuild complete.
  - `ObjectClientImpl` constructs its `TransportLayer` before initialization completes. A URMA-first policy requests
    Client runtime during registration, even when the registered Worker lacks URMA. A primary session with verified
    SHM can continue after optional Host runtime initialization fails. Bound and routed connections share endpoint mode
    when their topology incarnation matches and retain their own URMA resource ownership. Worker restarts invalidate
    the old endpoint state. Direct Pipeline H2D retains its device prerequisites and requires URMA first.
  - Timed-out UB writes retain the transport Event, whose late-completion context holds only a weak reference to that
    originating TransportLayer's sender state; the foreground waiter is detached at timeout. If a
    status-4 CQE arrives later, it requests the same process-local port query and releases the retained Event. The
    shutdown gate prevents an old CQE from affecting a destroyed transport, and the
    retained Event cannot extend the Client or payload lifetime. Client write admission uses a CAS on one atomic gate
    containing both the closing bit and active-token count, so it holds no sender-state lock around transport I/O.
    A stack-owned operation token tracks admitted UB Create/Set/MCreate/MSet work; shutdown closes new operations in
    the same modification order and drains existing tokens through a bthread-compatible mutex/CV pair before
    destroying the data plane.
  - Client CQE-9 write-target isolation applies to UB writes with either local-cache setting. A quarantined primary
    Worker remains eligible when its same-host SHM capability keeps the Set off UB; a primary Worker without SHM
    capability joins the routing exclusion set and Set selects another eligible Worker. Request-local retry exclusions
    still override the same-host preference. The fault-free route path uses an atomic empty-observation fast path, and
    UB Set reads peer
    generations from an immutable topology cache instead of taking the admission write lock per request. Late CQE-9
    attribution runs on a dedicated executor, keeping its state-machine locks, formatting, and logging off the URMA
    polling thread.
  - The client identity and main registration recovery lifecycle remain attached to the bootstrap Worker. Ordinary
    requests select a target independently through Routing; they do not probe the bootstrap endpoint as a global
    liveness gate. Explicit endpoint failures update the routing filter and can request a bounded hash-ring refresh.
  - Routed transport requests carry the gateway client id, token snapshot, thread tenant context, and shared transport
    `Signature`. Target workers authenticate routed Create, Publish, and cleanup requests by signature without requiring
    endpoint-local client registration. UB allocations are released asynchronously after the final Publish attempt, or
    synchronously after a local copy failure; shutdown drains the release queue before closing data-plane connections.
    Non-TCP Create/MultiCreate also carry client-generated allocation UUIDs that are reused by same-worker retries and
    transport fallback. The Worker uses each UUID as the `shmId`, so an ambiguous RPC result can be cleaned up without
    receiving the Create response. The allocation fields use numbers after the authentication fields so older Workers
    preserve the canonical serialization order used for signature verification. Ambiguous IDs are batched into bounded
    background DecreaseReference retries on a dedicated four-thread pool. Submission is non-blocking and drops cleanup
    when all four slots are occupied, incrementing `client_ambiguous_create_cleanup_dropped_total`; retries reuse the
    cached RPC client without repeated teardown. A
    later successful SHM/UB attempt with the same ID cancels that cleanup, while a TCP fallback keeps cleanup pending
    because it does not consume the Worker allocation. Worker-first rolling upgrade is required for immediate cleanup.
    The retry backoffs `{0, 100, 400}` create an approximately 500 ms scheduling window measured from cleanup-task
    start. Each cleanup RPC is capped at 500 ms so a failed Worker cannot extend Client shutdown by the normal request
    timeout; RPC execution and cleanup-pool scheduling are outside the scheduling-window bound. This is a best-effort
    window, not a protocol guarantee. If every DecreaseReference reaches the Worker before a delayed Create calls
    `AddShmUnit`, each removal is an idempotent no-op and the later reference is outside client cleanup coverage.
    Worker hard reclaim is a fallback only for references marked reclaimable, currently routed Create allocations for
    clients without a SHM session on that target Worker; SHM-enabled client references continue to use reconciliation.
  - Public `ObjectBuffer` keeps transport-owned state opaque and exposes a status-returning `Create` factory; callers
    must pass state whose dynamic type is `ObjectBufferInfo`. Source-tree transport code uses
    `src/datasystem/client/transport/object_buffer_internal.h` for typed access, preventing installed SDK headers from
    depending on client transport or common object-cache implementation headers.
  - `ObjectClientImpl` owns the SDK routing lifecycle: after the initial worker is ready it creates `Routing`, passes the
    SDK host ID already resolved by `IServiceDiscovery`, performs a version-0 `GetHashRing` fetch, starts periodic
    versioned refresh, and stops routing before its transport resources. A direct local connection without service
    discovery may derive the SDK host ID from that local worker; a remote initial worker is never used as the SDK host ID.
    The refresh loop keeps a probe list rebuilt from each published ring's ACTIVE members; when a round reaches zero
    reachable workers (full worker restart with new addresses), it queries a `ProbeListFallback` injected by
    `ObjectClientImpl` (primary-worker seed + `IServiceDiscovery::GetAllWorkers` budgeted at 1s + initial address). The
    closure captures only state that outlives `ObjectClientImpl` — never a client reference — so the refresh thread can
    never release the client's last strong reference, and the discovery budget bounds how long `Stop()` blocks behind a
    blocked query. The fallback merges candidates into the list and re-probes the current candidate set as a priority
    window over a bounded window (4 probes per attempt for both background and foreground; the re-probe runs on the
    background RPC timeout), so batched discovery re-reporting a known worker still gets it probed next to newly
    discovered ones. `WorkerFailover` requests a refresh after main-session recovery; it does not replace the primary
    worker identity.
    Each changed topology is first validated into a versioned `WorkerSnapshot`. All topology members are retained
    regardless of membership state; any malformed endpoint rejects the whole update, while an empty topology is a
    valid cleanup-all snapshot. The transport admission set is published before the new route becomes visible.
    Same-host `PRE_LEAVING` and `LEAVING` members remain admitted for reads but enter the non-SHM partition, so
    URMA-enabled Clients select UB directly and other Clients select TCP.
    A draining error observed from a stale SHM selection immediately removes that worker from the local SHM candidate
    set and requests a hash-ring refresh even when the UB/TCP fallback succeeds. The SHM connection and its session
    share a monotonic draining marker, so concurrent session invalidation cannot erase the voluntary reason; the
    transition schedules at most one `DisconnectClient`, and later requests return the exact draining status instead
    of attempting `GetSocketPath`/`RegisterClient` again. Each endpoint still caches only one data transporter. The
    foreground request replaces the terminal SHM transporter with UB, establishes UB on demand, and then executes the
    fallback operation; there is no background UB prewarm or SHM/UB dual slot. `enableLocalCache=true` retains its
    direct-client drain behavior. The endpoint entry also keeps a monotonic SHM-draining bit under its existing
    `bthread::RWLock`. Once an explicit draining response sets it, a request carrying a previously cached SHM hint is
    rejected before the single UB/TCP slot is reset; RPC/data-plane teardown retains this bit, while authoritative
    snapshot removal deletes the whole entry. Thus neither foreground fallback nor connection rebuild can resurrect
    SHM for the leaving endpoint. A refresh request is admitted at most once per published transport snapshot,
    preventing concurrent Gets from continually extending the forced-refresh window. A later snapshot rebuilds the
    candidate set.
  - Routing owns lazy, endpoint-cached brpc channels only for versioned `GetHashRing` control requests. The channels use
    the SDK request/connect timeouts, disable brpc built-in retry and circuit breaking, and share the transport
    signature holder. Business Create/Get/Set RPCs remain owned by Transport. A later channel-unification change may
    share connection resources, but must preserve this ownership boundary and retry contract.
  - Routing uses closed token ranges (`lower_bound`) so a key hash exactly equal to a token selects that token owner,
    matching the server topology snapshot. Same-node worker addresses are sorted before hash-index selection, making
    placement deterministic across protobuf map iteration orders; this may redistribute same-node-preferred keys once
    at upgrade without changing the policy contract.
  - The Routing-owned `GetHashRing` control request is AK/SK signed. A matching topology version returns only the
    current version and `hash_ring_changed=false`; a mismatch returns one immutable ring snapshot together with its
    host-id map and current master address. The initial fetch uses the configured SDK timeout. Periodic and forced
    refreshes rotate across the active Worker list, cap each RPC at 250 ms and each round at four endpoints, and keep
    probing after a reachable unchanged response so a lagging Worker cannot hide a newer ring published by another
    Worker. Metadata-owner-unavailable Set failures at either Create or Publish, and an explicitly dead target Worker,
    open the existing six-second forced-refresh window; retries inside that window use a 250 ms interval. Force requests
    coalesce through the refresher deadline and never replay an ambiguous Create. Shutdown checks cancellation between
    probes, so it waits for at most one bounded refresh RPC.
  - Lower-version routing responses are accepted when two different Workers report the same version and sorted ACTIVE
    address digest within the current or previous refresh round. The ACTIVE set must be nonempty but need not overlap
    known members. This cross-confirmation also accepts two Workers with the same stale view; refresh still needs
    reachable known responders and does not discover arbitrary replacement addresses.
  - GetHashRing requests carry the hostId content digest of the last successfully applied snapshot alongside the
    topology version. Either changing returns a complete same-snapshot ring/hostId payload, including successful empty
    maps. Same-version hostId updates refresh same-node placement and Transport SHM candidates without epoch reset.
    Publication failures retain the previous digest for retry. Legacy requests without a digest retain version-only
    behavior; old Workers cannot provide hostId-only updates.
    Workers return `K_NOT_READY` while the snapshot's membership host IDs are unknown, including the startup window
    before the first membership refresh. The refresher skips that Worker and retains the last applied snapshot;
    a successfully read empty hostId map remains a valid update. Covered by `WorkerGetHashRingTest`.
    Coordinator Worker applies the membership watch initial snapshot; after registration releases its lock, a
    completion callback refreshes local snapshot host IDs. WatchRange carries `initial_revision`; older responses
    defer the full membership read to this callback. Failed RPC identity probes retain their normal lock-wait behavior.
    The callback is drained at shutdown and local host-ID publication preserves the current topology under its lock.
    Snapshot application is fenced by Coordinator/watch identity and retains newer membership events.
    Covered by `TopologyEngineTest` and `DsCoordinationBackendSessionTest`.
  - Metadata-owner failure hooks admit at most one force-refresh request per owner per six seconds. Different owners
    have independent quotas; when the tracking map exceeds 64 entries, expired entries are reclaimed. A refresher
    result of false means its global wakeup was coalesced, not that the request had no effect: it can still extend the
    global retry deadline. The owner quota therefore measures attempts rather than new wakeups.
  - A direct local-cache Get reports target failures to Routing. Safe reads may continue through the transport path for
    missing keys; the client does not submit a global worker-switch task. When the ingress worker rejects admission with
    worker-not-ready or draining-for-scale-in, the local-preference Get maps the failure to `K_CLIENT_WORKER_DISCONNECT`
    before reporting routing state, so the broken-worker filter briefly isolates the worker, the routed retry explicitly
    excludes it, and the re-route lands on the refreshed hash ring instead of throwing `K_NOT_READY` to the caller.
  - Stream uses its own `client::stream_cache::StreamClientImpl`.
  - `ListenWorker` closes request admission before invoking recovery callbacks for a changed `worker_start_id` or a
    worker-reported missing client. Recovery callbacks return `Status`; successful heartbeats do not reopen admission
    while mandatory client resources are still pending. Object/KV recovery separates one-shot worker registration from
    retryable decrease-ref and pipeline SHM mmap rebuild, while Stream clears producer/consumer and mmap state before
    reconnecting. During recovery, new requests fail with `K_RPC_UNAVAILABLE`.
    If an idempotent Object Get reaches a Worker whose in-memory client registration was lost, the remote Object client
    re-registers the existing client ID during recovery, refreshes the client ID in the request, and retries that Get within
    the existing retry path. A primary-session Publish rejected with `K_CLIENT_WORKER_DISCONNECT` before execution also
    existing client recovery and retries once when the request carries its complete payload. SHM Publish and UB Publish
    whose data transfer already completed are not replayed because their Worker-resident data is lost across restart.
    Recovery is skipped after the API deadline expires, and the retry is bounded by the remaining deadline.
    Other non-idempotent Create/Publish failures are not replayed by this branch. Direct Get failures update the
    request-level routing state without changing the primary registration identity.
  - Python bindings are not a separate reimplementation; they bind to C++ classes and helper types through `libds_client_py`.
  - `src/datasystem/client/cluster_query` is a dscli-only read facade with protobuf hidden behind its native
    boundary. It reads one Coordinator backend, decodes raw facts locally, and
    projects node health, committed hash ranges, and key routes from one immutable `TopologySnapshot`. It is linked only
    into `libds_client_py`; it is not part of the public C++ `datasystem` SDK ABI or the Worker request path.
  - Synchronous `HeteroClient::MSetD2H(..., outLocalSetKeys)` writes device-memory data to host objects and returns, in
    input order, keys that were absent from the connected worker and whose `MultiPublish` result was confirmed
    successful. Existing local keys are excluded, and ambiguous RPC failures do not report unconfirmed keys. The async
    and Python result surfaces are unchanged.
  - Python package `yr.datasystem` lazily exposes public SDK symbols and optional transfer-engine
    bindings so importing `TransferEngine` alone does not eagerly load `libds_client_py` or its `libbrpc` dependency.
  - Client-direct pipeline RH2D serializes manager registration and response application, while independent worker
    batch-get RPCs fan out through the client-owned Get RPC pool after registration completes. The pool is passed
    explicitly into the direct round and is not additionally owned by `TransportLayer`. Each RPC owns its mutable
    request/response/payload state. A fallback payload is copied into a separate `UrmaManager` buffer instead of the
    active receive buffer, and the returned buffer owner retains both handles for external-stream source lifetime.
    Each worker batch also retains a data-plane lease through response application and the round-level wait, preventing
    the corresponding transporter from being reset between receiver preparation and transfer completion.
  - Pipeline RH2D request IDs are generated by `UrmaManager` as contiguous low-40-bit values and remain `uint64_t`
    through client/worker protobufs, chunk-manager maps, and MLCacheDirect send/receive/cancel calls. MLCacheDirect owns
    the transport-specific encoding into the completion context and restores the contiguous ID before completion
    dispatch. Its completion context uses a 60-bit request-ID field followed by one chunk-type bit and three chunk-ID
    bits. The client-worker shared-memory notification retains its explicit actual chunk size, while destination offsets
    follow MLCacheDirect's fixed 2 MiB chunk unit.
- Pending verification:
  - exact internal ownership split between `listen_worker.cpp` and `client_worker_common_api.cpp` for each API family;
  - whether Java and Go clients follow the same runtime layering closely enough to share one future module document.

## Public API Surface

- C++ direct clients:
  - `KVClient`
  - `PerfClient`
  - `ObjectClient`
  - `StreamClient`
  - `HeteroClient`
  - `Context`
- Shared config and utility surface:
  - `ConnectOptions`
  - `ServiceDiscovery`
  - `Status`

  - `Buffer`, `ReadOnlyBuffer`, stream producer/consumer types, hetero blob/future types

## Implementation Mapping

| Public surface | Main implementation path | Notes |
| --- | --- | --- |
| `KVClient` | `src/datasystem/client/kv_cache/kv_client.cpp` -> `object_cache::ObjectClientImpl` | KV create/set/get path is layered over object-cache client backend |
| `PerfClient` | `src/datasystem/client/perf_client/perf_client.cpp` | perf log reset/get helper for worker/client performance diagnostics |
| `ObjectClient` | `src/datasystem/client/object_cache/object_client.cpp` -> `object_cache::ObjectClientImpl` | object semantics are thin wrappers around shared implementation |
| direct object read | `src/datasystem/client/transport/transport_layer.cpp` -> `object_read/ObjectReadFlow` | groups keys by routed meta owner, then independently polls each key's returned data-worker locations through endpoint transporters |
| SDK object routing | `src/datasystem/client/object_cache/object_client_impl.cpp` -> `src/datasystem/client/routing/*` | `ObjectClientImpl` owns routing initialization, versioned hash-ring refresh, worker selection, failure-state updates, and shutdown; transport owns endpoint connection reuse and same-worker retries |
| `HeteroClient` | `src/datasystem/client/hetero_cache/hetero_client.cpp` plus object/device helpers | integrates D2H/H2D/D2D style operations |
| `StreamClient` | `src/datasystem/client/stream_cache/stream_client.cpp` -> `client::stream_cache::StreamClientImpl` | separate stream cache implementation family |
| `Context` | `src/datasystem/client/context/context.cpp` | thread-local trace and tenant context helpers |

| `IServiceDiscovery` / `CoordinatorServiceDiscovery` | `src/datasystem/client/service_discovery.cpp` | SDK worker selection for C++ callers using `ConnectOptions.serviceDiscovery`; Coordinator discovery accepts an optional `clusterName` and reads `/datasystem/<clusterName>/cluster` (or `/datasystem/cluster` when empty); `hostIdEnvName` is read from the process env first and then recovered from `<log_dir>/env`, and the resolved SDK host ID is exposed to the shared client backend for Routing and Transport locality. Public `CoordinatorServiceDiscovery::Init` initializes membership/random state and a temporary shared Coordinator proxy handle, publishing it only after the proxy's `Init` succeeds. The discovery object then retains that long-lived handle; repeated successful `Init` calls are idempotent, and all later worker snapshots reuse the same proxy, which routes each Coordinator RPC to the current leader across the asynchronously refreshed candidate snapshot. |
| `ICoordinatorDiscovery` | `include/datasystem/utils/coordinator_discovery.h` | Shared public candidate-provider contract used by SDK, Worker, and Coordinator startup. Proxy `Init` calls the provider once, requires a non-empty result, validates and deduplicates candidates via `HostPort::ParseString`, then constructs `CoordinatorLeaderRouter` over a `CoordinatorDiscoveryCache` snapshot. Router retries and per-attempt RPC timeouts consume the caller's one absolute deadline, and it divides the remaining budget across untried candidates so one unavailable endpoint cannot starve the rest. A retryable completed candidate round requests an asynchronous Discovery refresh; the RPC thread reads snapshots only and never calls Discovery. Transport-only candidate exhaustion returns the last transport status without starting another round. `SERVING` and recovery-control `RECOVERING` responses publish fenced Leader identity through `CoordinatorServiceProxyBase`; ordinary `RECOVERING` responses keep retrying that Leader until its state changes or the deadline expires. The fixed-address fallback uses internal `StaticCoordinatorDiscovery`. |
| `dscli query` | `cli/query.py` -> native query facade | Explicit backend, 5-second budget, local projection |

`WorkerLeaderReconciler` uses `CoordinatorLeaderRouter` directly for the current Leader identity and one Leader-change
handler. Clearing the Router handler synchronously excludes later callback access.

## Connection And Auth Model

- AK/SK wire compatibility (source-checked `2026-10-26`):
  - SDK factories select a native Channel for incomplete credentials, or `BrpcAuthChannel` for complete credentials,
    at initialization. The signed serializer hashes timestamp and the actual encoded request bytes, then uses native
    RpcMeta user fields for AK/timestamp/signature; SK stays local. Business PB auth definitions remain for wire
    compatibility, but product callers no longer write or verify those fields.
  - The old PB reserialization fallback and RequestContext auth cache are removed. Original trace/deadline state and
    explicitly requested SDK tenant routing context remain; they do not carry authentication proof.
  - `tests/ut/common/rpc/brpc_auth_test.cpp` covers cross-schema raw bytes, original serializer count and compression.
    `tests/st/client/object_cache/oc_auth_compatibility_test.cpp` now has active ON cross-worker/rotation and OFF
    first-enable-rejection cases. Targeted integrated validation passes; the former unconditional-skip PB
    compatibility suite is no longer the test contract.
  - Initial mode is fixed. First enabling AK/SK on an ordinary initialized client requires rebuilding it; nonempty
    credential rotation retains per-provider paired snapshots. No mode/provider check is added to ordinary RPCs.
- Verified in `ConnectOptions`:
  - direct worker address via `host` + `port`
  - connection and request timeout controls; the explicit `GetSocketPath` / `RegisterClient` initialization RPCs derive
    their timeout from the current connection-attempt budget, while the long-lived channel default and runtime business
    RPCs use `requestTimeoutMs`
  - token auth, curve key fields, AK/SK fields, tenant id
  - exclusive connection toggle
  - `affinityPolicy = REQUIRED_SAME_NODE` forbids a remote initialization candidate.
  - for ordinary object operations, the local-cache routing toggle and Set/MSet placement policy are independent fields on
    `ConnectOptions`. `enableLocalCache=false` routes Get/MGet through the transport layer
    and supports single- and multi-key full-object `Get` with per-key
    partial results and without RH2D (L2 loading follows the `Get` `queryL2Cache` parameter, default
    true). `dataPlacementPolicy` (default `PREFERRED_SAME_NODE`) controls Set/MSet placement and
    only takes effect when `enableLocalCache=false`; callers may pick `PREFERRED_META_OWNER` to route
    Set/MSet to the metadata owner. The two are intentionally independent: a caller may turn off local
    cache while keeping `PREFERRED_SAME_NODE`, or pair it with any other policy. The Python SDK exposes
    as kwargs on `KVClient`: `enable_local_cache=True` (default) and
    `data_placement_policy=DataPlacementPolicy.PREFERRED_SAME_NODE` (default). The pybind `KVClient`
    constructors receive both as trailing positional parameters
    (`py::arg("enableLocalCache") = true`, `py::arg("dataPlacementPolicy") = PREFERRED_SAME_NODE`)
    so existing positional callers remain compatible; `DataPlacementPolicy` is registered as a pybind
    enum (`ds.DataPlacementPolicy.PREFERRED_SAME_NODE / REQUIRED_SAME_NODE / PREFERRED_META_OWNER`).
    `HeteroClient` exposes both as keyword-only arguments. Its HCCS reads use the instance's placement policy,
    independently of `enable_local_cache`; synchronous and asynchronous callers use the same rule.
  - optional `IServiceDiscovery`; the SDK provides `CoordinatorServiceDiscovery`
  - fast transport shared-memory size
  - routed single-key `Set(StringView)` copy tuning: `DATASYSTEM_SET_MEMCOPY_THREAD_NUM` selects 0 to 4 copy
    workers (default 4; 0 or 1 keeps serial copy), and `DATASYSTEM_SET_MEMCOPY_PARALLEL_THRESHOLD` sets the
    byte threshold for parallel copy (default 4 MiB). Each `ObjectClientImpl` owns a lazy 0-to-N pool; this tuning
    is limited to `ProcessTransportPut` and does not alter SHM Set, `Set(Buffer)`, MSet, or Get copy paths.
- Verified in `ObjectClientImpl` constructor:
  - when relevant fields are empty, some connection and auth options are loaded from environment variables such as:
    - `DATASYSTEM_HOST`
    - `DATASYSTEM_PORT`
    - `DATASYSTEM_CLIENT_PUBLIC_KEY`
    - `DATASYSTEM_CLIENT_PRIVATE_KEY`
    - `DATASYSTEM_SERVER_PUBLIC_KEY`
    - `DATASYSTEM_ACCESS_KEY`
    - `DATASYSTEM_SECRET_KEY`
    - `DATASYSTEM_TENANT_ID`
- Pending verification:
  - whether `StreamClientImpl` applies the same environment fallback behavior as `ObjectClientImpl`.

## Python Mapping

- Package entry:
  - `python/yr/datasystem/__init__.py`
- Python facade files:
  - `kv_client.py`
  - `object_client.py`
  - `stream_client.py`
  - `hetero_client.py`
  - `util.py`

### Verified Python layering

- `KVClient`, `ObjectClient`, `StreamClient`, and `HeteroClient` wrap `yr.datasystem.lib.libds_client_py` objects.
- `libds_client_py` is populated by `src/datasystem/pybind_api/pybind_register*.cpp`.
- `pybind_register_cluster_query.cpp` exposes internal query functions and converts already-projected native results to
  Python dictionaries. `cli/query.py` owns only argument validation, JSON serialization, and exit codes.
- Python `HeteroClient` exposes synchronous `mget_h2d_from_multi_buffers` and `mset_d2h_from_multi_buffers` fast paths
  for callers that already own per-key device address and size arrays. The pybind boundary builds request-local
  `DeviceBlobList` descriptors directly from the nested Python lists, without first materializing nested C++ address
  and size vectors, and then reuses the existing C++ `MGetH2D` or `MSetD2H` implementation. Python `batch_is_exist`
  returns native integer indicators for batch consumers while the existing `exist` boolean contract remains unchanged;
  the public C++ API and descriptor ownership rules do not change.
- Synchronous `MGetH2D` keeps the caller-owned `DeviceBlobList` input read-only and uses request-scoped non-owning
  `H2DObjectView` entries for local/remote source grouping; async calls retain their existing owning state copy.
  The client rejects unsupported device transfers instead of falling back to ordinary Get/Create.
- Device writes and reads (synchronous and asynchronous) route by key only for `PREFERRED_META_OWNER`;
  otherwise the request targets the bound worker. HiXL device operations are default-tenant only; named
  tenant requests are rejected before device initialization, including SHM and asynchronous variants.
  `MSetD2H` publishes the ordered blob sizes for `GetMetaInfo`; the read layout need only match the total byte size.
  ROCE and BufferPool use the registered bound SHM channel for local copies; other groups use HiXL.
  Remote ROCE and BufferPool reads and writes require caller-managed device-memory pre-registration.
  Device I/O validates descriptor bounds and lengths, not registration coverage; HiXL reports transfer errors.
  ROCE and BufferPool reads map resident data on the bound SHM session and use local H2D copy.
  Forwarded locations pointing back to that session are re-queried there in one batch to acquire valid FD metadata.
  Their original counted references are returned independently of remote DMA completion; they were not submitted.
  Mixed reads submit remote HiXL batches until the first admission wait, then run local copies outside the
  scheduler mutex. If all batches fit, local copies run before joining. Both paths finish before returning.
  HeteroClient builds its options from the bound Worker's initial registration without binding an NPU.
  A changed configuration on re-registration invalidates device I/O. RoCE and BufferPool register
  device ranges explicitly; NONE and FabricMem skip registration after validating the call.
  `GetWithTransport` dispatches both HCCS read APIs in `hixl_device_client.cpp`. For `PREFERRED_META_OWNER`,
  `RouteGetWithHixlTransport` groups keys using one ring snapshot and issues one concurrent Get per group.
  Both same-node policies use `BondGetWithHixlTransport`, which sends the whole batch to the bound Worker without
  consulting the router. A non-bound owner authenticates the routed request and returns no file descriptors.
  Each owner uses normal Get, including subscription and forwarding when it does not hold the data. The SDK indexes
  each group's own source table, gathers DMA segments by actual endpoint across replies, and returns references to
  their data Workers rather than to the metadata owners. HCCS stores contiguous bytes;
  only the SDK walks the current call's lengths for gather/scatter.
  The write and read splits may differ if their totals match. MultiCreate and Get associate each range with
  the engine exposing its arena. MultiCreate indexes paired endpoint and registration-epoch arrays on the selected data
  Worker; Get indexes sources that also identify the Worker to which each read reference must be returned.
  Owner-only FabricMem can use multiple endpoints on a single Worker within
  one request; SDKs consume the response table, not the worker's registration policy. BufferPool copies local objects
  via `MemCopyBetweenDevAndHost` only with a verified bound SHM channel; a same-host topology hint alone is not enough.
  For HIXL the SDK defaults its endpoint IP to the bound worker's host; a client binding a remote worker supplies
  its own reachable IPv4 via `DS_HIXL_D2RH_LOCAL_IP`. Endpoint selection does not probe the network or select a replica.
  Only the HIXL engines consume the relay-pool specification. FabricMem and BufferPool transfers not using SHM
  group descriptors by **target engine endpoint**. `MultiPublish` follows the confirmed copy in both paths.
- Python exposes the transport policy through `yr.datasystem.ClientTransportProtocol` (`TCP`, `URMA`) and a
  `transport_protocols` keyword on the `KVClient`, `ObjectClient`, and `HeteroClient` constructors. The pybind
  `KVClient`/`ObjectClient`/`HeteroClient` constructors accept a `transportProtocols` vector of
  `datasystem::ClientTransportProtocol` and copy it into `ConnectOptions::transportProtocols`; the Python wrappers
  validate the list (max two entries, no duplicates, wrapper-enum elements only) in
  `object_client.validate_transport_protocols` and append the native values as the last constructor argument
  (keyword `transportProtocols` for `HeteroClient`). `None`/empty maps to the AUTO default. `ClientTransportProtocol`
  lives in `object_client.py` next to `WriteMode` and is re-exported by `kv_client.py` and `hetero_client.py`;
  defining it in `object_client.py` keeps that module from importing `kv_client.py` (which already imports
  `object_client.py`). The package lazy export resolves to `object_client.py`.
- Python multi-buffer reads and writes query the calling thread's current device once per call.
  The caller must ensure every address across all keys belongs to that device; the SDK does not check individual pointers.
- Python exposes `CoordinatorServiceDiscovery`. When a
  `KVClient` or `HeteroClient` is constructed with the discovery wrapper, the Python layer passes the native `IServiceDiscovery`
  object from the wrapper's public `native_discovery` property into the native client constructor so the C++
  `ObjectClientImpl` owns initial worker selection and later route rediscovery through
  `ConnectOptions.serviceDiscovery`. Python callers must call `service_discovery.init()` before constructing
  the client. Ordinary requests can route to discovered Workers.
- Ascend local H2D and D2H select the policy per request using the Worker SHM HugeTLB flag.
  Ordinary pages always use DIRECT, even with `ffts` or `huge_ffts` configured. For HugeTLB mappings,
  `DS_H2D_MEMCPY_POLICY` and `DS_D2H_MEMCPY_POLICY` independently select DIRECT or HUGE_FFTS (default).
  Both directions must select HUGE_FFTS to bypass host staging. Concurrent requests share the configured
  policies without rewriting them. See `AclResourceManagerFallbackTest` and `AclParallelMemcpyIntegrationTest`.
  Serial DIRECT checks the executing thread's device once per request. It binds the requested device if the
  thread has no matching context and returns any binding error before submitting a copy.
- Ascend `MSetD2H` can opt into bounded Direct descriptor parallelism with `DS_D2H_PARALLEL_WORKER_NUM>1`.
  Object-level FFTS parallelism defaults to four workers for requests meeting `DS_D2H_FFTS_PARALLEL_MIN_BYTES`
  (default 48 MiB), and
  `DS_D2H_FFTS_PARALLEL_WORKER_NUM=1` restores serial execution. D2H uses its own `DS_D2H_PARALLEL_*` and
  `DS_D2H_FFTS_PARALLEL_*` namespaces so Set tuning does not change the H2D Get path. Both remain synchronous at the
  public API boundary and drain accepted tasks before returning. Parallel D2H FFTS keeps separate control and
  device-submit pools. After stream synchronization, dispatcher/context, two streams, and four notifies return as one
  control-resource bundle to a per-device cache; Huge FFTS device staging buffers use a separate capacity-aware cache.
  Staged FFTS D2H callback records are preallocated runtime userData with weak state references, so a failed stream
  synchronization can detach callback state without creating a shared-pointer cycle; a late callback safely no-ops.
  Only when both directions select HUGE_FFTS does FFTS D2H write directly to the HugeTLB buffer and skip callbacks
  and H2H futures. With HugeTLB, `DS_H2D_MEMCPY_POLICY=direct` and `DS_D2H_MEMCPY_POLICY=ffts`, D2H still stages
  through host memory and waits on a condition variable for the device callback before scheduling H2H copies.

### Verified Python/C++ differences to remember

- Python `Context` currently exposes `set_trace_id`, but not `SetTenantId`, even though C++ `Context` has both APIs.
- Python `KVClient` is backed by a pybind class named `KVClient` whose underlying C++ object is `ObjectClientImpl`.
  `ObjectClient` and `HeteroClient` may still resolve a service discovery object to a static worker address
  at the Python facade unless their wrappers explicitly pass native discovery through their own pybind constructors.
- Public SDK classes and transfer-engine bindings are loaded on first attribute access to keep TE-only imports
  isolated from `libbrpc`.
- Python wrappers raise exceptions on error instead of returning `Status` objects in the same way the C++ API does.

## Important Internal Neighbors

- Upstream callers:
  - user C++ applications
  - Python applications through `yr.datasystem`
  - tests under `tests/ut` and `tests/st`
- Downstream modules:
  - `src/datasystem/worker` services
  - `src/datasystem/master` metadata and coordination services
  - `src/datasystem/common/*` for RPC, shared memory, logging, metrics, rdma, kvstore, device helpers
  - `src/datasystem/protos`
  - optional `transfer_engine`

## Build And Packaging

- Main build definition:
  - `src/datasystem/client/CMakeLists.txt`
  - `bazel/BUILD.bazel`
- Notable facts:
  - client sources build both `datasystem_static` and `datasystem` shared library
  - `cluster_query_client` is a separate internal static target from `src/datasystem/client/cluster_query`; CMake and
    Bazel link it into `ds_client_py`/`libds_client_py` without appending its sources to `CLIENT_SRCS`.
  - `ds_router_client` is a separate client-facing library built from `router_client.cpp`. Its two-argument constructor takes the AZ
    and Coordinator endpoints. Init reads one exact topology key, then the observer polls by key modification revision
    and Coordinator identity. Both route queries use the last successfully published in-process snapshot.
  - Python bindings are built from `src/datasystem/pybind_api` when Python API build is enabled; for Bazel wheel builds on `0.8.2`, `libds_client_py` must link from its own deps instead of `dynamic_deps = ["//:datasystem"]`, otherwise the installed wheel can fail at import time with unresolved Abseil log symbols.
  - transfer engine is only added from the root build when transfer-engine, hetero, and NPU-related conditions are satisfied
  - client transport sources are listed explicitly in both `src/datasystem/client/BUILD.bazel` and
    `src/datasystem/client/CMakeLists.txt`; transport buffer implementations likewise require synchronized Bazel and
    CMake source lists under `src/datasystem/common/object_cache`
  - Bazel target `//bazel:datasystem_sdk` packages a C++ SDK directory tree at `bazel-bin/bazel/datasystem_sdk/cpp` and also outputs `bazel-bin/bazel/datasystem_sdk.tar`; headers are under `cpp/include/datasystem/`, and the shared library is `lib/libdatasystem.so`

## Scale-Out Location-Scoped Data-Plane Admission

- Scope: phase-two replica reads in routed `KVClient::Get` when `enableLocalCache=false`. The SDK sends `QueryAndGet` to
  an already admitted Worker; that Worker resolves metadata locally or through its metadata redirect path and returns
  the authoritative data locations. Set, initial metadata-owner routing, and the local-cache path are unchanged.
- Reproduction window: `QueryAndGet` returns a new Worker's data location from topology version Vnew while the SDK's
  atomically published `WorkerSnapshot` is still Vold and does not contain that Worker. Ordinary data-plane admission
  rejects the location with `K_NOT_READY` before RPC-channel or URMA-transporter creation.
- Provenance contract: the Master that actually reads each object's metadata loads one immutable membership snapshot,
  verifies that every returned primary/selected data endpoint belongs to that snapshot, and places its version on the
  per-result `QueryMetaInfoPb`. The Query Worker only propagates that evidence through the returned location; metadata-
  owner route and redirect versions are not data-endpoint membership evidence. An unavailable snapshot, an endpoint
  absent from it, or a missing field from an older peer yields zero and cannot authorize an exception.
- Selected behavior: `ReplicaReader` supplies this version only to its location-directed data read. If the endpoint is
  absent from the SDK snapshot, `DataPlaneManager` may create or reuse it only when the location version is strictly
  newer than the snapshot ring version. It revalidates the exceptional case after endpoint construction: success is
  retained if the new snapshot contains the endpoint, but a snapshot that has caught up without it revokes the
  exception. The entry records the exceptional location version under its concurrent-map accessor, so an older pending
  reconcile cannot tear it down after construction; a caught-up snapshot that still omits the endpoint may delete it.
  When post-build revalidation rejects the exception, the manager conditionally detaches the same entry unless a newer
  location evidence version has superseded it. Detach does not actively close shared transport state, so concurrent
  holders keep their existing lifetime while the manager releases its rejected strong reference. Ordinary callers
  remain protected by normal admission.
- Safety and performance boundary: ordinary `GetOrCreate`, Set/Delete, metadata-owner routing, reconciliation, endpoint
  deletion, and `enableLocalCache=true` retain their existing snapshot admission. `PureQueryMeta` adds one process-local
  immutable snapshot load per request and at most two indexed membership lookups per returned object; there is no
  topology RPC, cluster scan, new global lock, fixed wait, endpoint prewarming, Coordinator grace, or per-request heap
  container. The SDK's already-admitted steady-state data-plane path is unchanged.
- Compatibility and rollout: the protobuf changes are additive. Upgrade Workers before SDKs when the scale-out
  guarantee is required: old SDKs ignore the field; new SDKs talking to old Workers receive zero and fail closed.
- Validation anchors: `OCMetadataManagerTopologyTest` covers exact Master membership evidence and fail-closed stale
  locations; `DataPlaneManagerTest` covers newer/old/equal versions, build-time snapshot advance, and rejected-entry
  detachment;
  `ObjectMetadataClientTest` covers field propagation; `ReplicaReaderTest` covers unary and shared-endpoint batch reads;
  `WorkerOcServiceImplTest` covers direct and redirected Master-evidence propagation. A local-only Coordinator-backed scale-out ST pins
  the reader to its old snapshot, writes data on the new Worker, and verifies non-inline `QueryAndGet` followed by the
  new Worker's data RPC; it takes more than 8 seconds and is intentionally not committed. A real URMA load run is still
  required before claiming the 5 ms SLO.
- Rollback: revert the additive field propagation and location-directed admission entry points. No persisted state or
  Coordinator protocol migration is involved.

## Review And Bugfix Notes

- Common change risks:
  - `ConnectOptions` can affect multiple language bindings and shared backend initialization at once; `serviceDiscovery` is intentionally typed as `std::shared_ptr<IServiceDiscovery>` so SDK clients do not depend on a concrete discovery implementation;
  - `ObjectClientImpl` is shared by both KV and Object API families, so “KV-only” changes may regress object behavior;
  - direct-read metadata and replica retries share the caller's API deadline. The metadata phase queries the selected
    metadata-owner Worker first. Metadata-owner connection, dispatch-deadline, peer-dead, client-disconnect, and
    owner-unavailable failures report the failed endpoint and return a stale topology/location signal immediately
    instead of retrying that fixed owner. The outer `ObjectClientImpl::GetFromTransportLayer` retry then forces the
    existing hash-ring refresher before it re-routes and re-queries metadata only for affected keys with deadline-bounded
    backoff. The data phase polls replicas from one fixed metadata location snapshot: stale-snapshot errors and
    draining errors try the remaining replicas first, and a data-replica `K_RPC_PEER_DEAD` is treated the same way. If
    another listed replica succeeds, the current Get returns that value without refreshing metadata. If all listed
    replicas are exhausted after a stale/draining/dead-replica observation, the reader returns the recorded stale
    topology/location signal so the outer Get refreshes the hash ring and re-queries authoritative metadata. The first
    stale-location retry runs immediately; later retries also run immediately when a definitely unsent metadata request
    is excluded and a different owner is routable. All other persistent stale results use the original 20 ms
    exponential backoff bounded by half the remaining API deadline. The stale signal is internal to the retry
    loop: if the caller deadline expires before the next retry, whether during the
    read RPC itself or during refresh backoff, the public SDK result is rewritten to `K_RPC_DEADLINE_EXCEEDED`; if the stale
    refresh budget is exhausted while the API deadline is still alive, the public SDK result is rewritten to
    `K_RPC_UNAVAILABLE`. Both final statuses append the original
    stale/dead-replica diagnostic string. Retry state is allocated only for affected keys; draining and stale-location
    budgets advance independently and never reset when the observed policy alternates. Concurrent force-refresh requests
    are coalesced by the refresher's atomic budget, and forced retries retain their 250 ms minimum interval instead of
    letting request traffic wake the refresh loop continuously. The transport round must still apply structured per-item
    results before deciding which keys are affected, so mixed batches do not turn object-level failures such as
    `K_NOT_FOUND` into stale-location retries. `K_NO_AVAILABLE_WORKER` is terminal for the affected keys in this Get:
    it does not trigger refresh, backoff, or another transport round. A later independent Get can route again;
    worker isolation and its expiry are unchanged. Covered by
    `ObjectClientTransportTest.NoAvailableWorkerFailsWithoutRetryOrRefresh` in `tests/ut/client/transport_test.cpp`.
  - Python-facing behavior can differ from C++ because pybind wrappers convert statuses into exceptions and sometimes rename methods;
  - context propagation changes can affect tracing and multi-tenant behavior across all client operations.
  - `tools/perf/cpu_spike_capture.sh` is an operator-side event trigger for transient client CPU spikes. It samples
    `/proc/<pid>/stat` at low cost and, only after consecutive high-CPU samples, stores a short `perf` recording plus
    process/thread/socket and optional caller-provided metric snapshots. It intentionally does not bulk-copy SDK logs;
    correlate logs afterward using the event timestamps.
- Important invariants:
  - worker connectivity and auth material may come from explicit options or environment fallback in shared client backend code.
  - Worker FD integers are process-local identifiers, not stable SHM identities. After worker restart, the client must
    remove old mmap-table lookup entries and receive new SCM_RIGHTS FDs even when the new worker reuses the same integer.
    Existing Buffer and Stream page objects retain their old mapping through `shared_ptr<IMmapTableEntry>`; Object/KV
    Buffers additionally use `workerVersion` to reject cross-incarnation access as `K_BUFFER_DEPRECATED`.
  - If worker registration succeeds but mandatory SHM mmap rebuild fails, recovery retries only the rebuild stage for
    that worker incarnation. Re-registering the same client ID would be rejected by the worker client table. Object/KV
    recovery stage transitions are serialized by the bthread-friendly `shmRecoveryMutex_`; this lock is used only by
    background recovery and timeout callbacks, never by the foreground request hot path.
  - direct-read mode does not dynamically update AK/SK; callers must recreate
    the client to change credentials for that mode. L2 loading in direct-read mode follows the `Get` `queryL2Cache`
    parameter (default true, honored since the ShmSession fd-passing Get change).
  - direct-read endpoint entries use a TBB concurrent map, while each entry protects its shared RPC client and single
    SHM/UB/TCP transporter slot with a `bthread::RWLock`; different endpoints can initialize connections concurrently.
    A transport-kind change resets that one slot while retaining the shared RPC client. Consequently, voluntary
    ScaleIn fallback performs UB establishment in the foreground. Ordinary transport changes may later rebuild SHM on
    demand, but an entry that has observed an explicit ScaleIn draining response rejects every stale SHM hint until the
    endpoint is removed from the authoritative snapshot.
    Routed Append can fall back to UB or TCP when ScaleIn rejects SHM before reservation.
    A Publish with unknown outcome must not replay the suffix.
    Ordinary endpoint admission loads one snapshot containing the live set, ring version, provisional flag and last
    confirmed-refresh time. Provisional snapshots allow unknown endpoints. A confirmed snapshot rejects absent
    endpoints before cache lookup while healthy. After 60 seconds without a confirmed refresh, the first absent-endpoint
    request may open one 120-second grace window; expiry restores rejection until another confirmed refresh.
    A matching-version `changed=false` response renews health without reconciliation. Grace state belongs to its
    snapshot generation, and the exceptional admission rechecks publication after granting grace.
    A dedicated transport reconcile thread coalesces
    pending updates with latest-wins semantics, erases absent entries through TBB map accessors, and closes their data
    planes afterward. Shutdown stops and joins this reconcile thread before closing the manager.
    Worker incarnation changes that reuse the same endpoint are intentionally outside this mechanism. A metadata-only
    RPC to an owner explicitly returned by a server redirect triggers a forced ring refresh and clears any TCP/UB
    inline-data request before connecting. Routed Get replica reads have the separate, version-fenced data-location
    exception described in `Scale-Out Location-Scoped Data-Plane Admission`; every other data-plane creation remains
    snapshot-gated.
  - transport RPC clients share a transport-owned `Signature` instance and sign each fully populated request immediately
    before sending it.
  - Set retries rebuild RPC or UB state once on the same worker inside `TransportLayer`. Cross-worker retry starts a
    new Create transaction, excludes `K_SCALE_DOWN` workers without poisoning their global health, and reports
    connection failures through `Routing::UpdateState`. A worker `K_NOT_READY` response safely reroutes the complete
    Create-to-Publish transaction. A Publish `K_RPC_UNAVAILABLE` is rerouted only when brpc reports a conservative
    connection-establishment failure with complete per-attempt diagnostics that proves the request was not sent;
    missing diagnostics, timeout, EOF, connection reset, and other ambiguous failures are never replayed on another
    worker. If a same-worker retry follows an ambiguous first Publish result, `TransportLayer` preserves that first
    result so a later connection-refused error cannot make replay appear safe.
    Routed two-step `Create(Buffer) -> Set` is pinned to the Create worker until Publish. If that worker rejects
    Publish with the side-effect-free `K_SCALE_DOWN` admission result, the SDK excludes it and reuses the one-step
    Create-copy-Publish flow on a remaining route, preserving mode, nested keys, TTL, and existence.
    Other Publish failures remain subject to the ambiguity rule and are not replayed across workers. The old transport
    allocation follows the existing release contract: non-owner buffers are scheduled for release by `TransportLayer`,
    while zero-copy send owners remain attached to the caller's Buffer so replay does not invalidate its data pointer.
    After the first `K_SCALE_DOWN` replay, that Buffer records the source as draining and retains its source mapping only
    as staging memory. Later `MemoryCopy`, `Publish`, and repeated MSet calls skip source liveness and run the same
    complete transaction on a current route; they never rebuild the removed source endpoint or rebind the caller's
    pointer, latch, and release owner.
  - `ObjectClientImpl::InitWithServiceDiscovery` excludes workers that returned `K_RPC_UNAVAILABLE` or
    `K_CLIENT_WORKER_DISCONNECT` for the current Init call only. `REQUIRED_SAME_NODE` never falls back to a remote worker.
    With only remote READY workers, Coordinator discovery marks the retryable selection failure and keeps the ordinary
    retry interval. If that reason persists at exhaustion and no worker connection was attempted, Init reports
    `K_NOT_READY` with a host ID diagnostic. An empty READY set retains its separate backoff and generic diagnostic.
  - Routed Set and MSet use the remaining SDK `ApiDeadline` for transport Create and Publish RPCs. brpc delivers the
    selected RPC timeout to the target worker, whose generated unary adapter initializes `reqTimeoutDuration` before
    entering the object-cache handler. Nested request contexts inherit that deadline, so metadata-owner retry loops and
    worker-to-master RPCs remain bounded by the caller's request budget. Connection-establishment failures still return
    immediately and follow bounded rerouting, while a slow but reachable worker can finish recovery work within that
    budget.
  - Worker metadata publication uses bounded per-owner attempts. Retryable Set failures re-resolve the metadata owner
    from the latest placement before the next attempt; MSet re-groups only unresolved keys and preserves successful
    owner groups. The MSet metadata route loop is bounded by both the API deadline and 10 attempts. MSet keys whose
    metadata was not created are never transitioned to the published state and are returned through
    `failed_object_keys` when either retry budget is exhausted. All metadata requests are retryable after route
    failures; every publish path uses the same retryable Publish
    metadata flow.
  - An absent worker rejected by transport snapshot admission returns `K_NOT_READY`, not object-level `K_NOT_FOUND`. Because
    no RPC was sent, routed Set and MSet may safely exclude that worker and rebuild the request on a current route.
    Routed direct Get uses the same narrow signal to recover from topology/metadata skew during scale or rolling
    changes; do not broaden this to all `K_NOT_READY` statuses, because SDK startup, shutdown, and non-snapshot
    readiness failures are different conditions.
    `K_RPC_UNAVAILABLE` both invalidates the cached channel and permits the existing bounded, non-SHM metadata-owner
    read retry. These decisions are independent: a retry reconnects rather than reusing the failed channel. Dispatched
    SHM queries remain non-replayable.
  - Transport MSet preserves worker-reported partial failures and performs at most one same-worker UB recovery attempt.
    Routed `MultiCreateReqPb` and `MultiPublishReqPb` requests carry `is_routed=true`; target workers authenticate their
    signatures and tenant IDs without requiring the client to register separately on every metadata-owner worker.
    MultiCreate carries one positional allocation UUID per key. A first-attempt reservation `K_TRY_AGAIN` waits 1 ms
    within the API deadline and retries once on the same transport with the same UUIDs. `K_RPC_UNAVAILABLE` rebuilds the
    transport once and replays the request with the same UUIDs, preventing a second allocation for a duplicate attempt;
    a terminal ambiguous result schedules batched background DecreaseReference retries for those UUIDs. An explicit
    Worker application error is not ambiguous and does not schedule cleanup. For MSet,
    `K_URMA_NEED_CONNECT` resets only the cached UB data plane and reuses the RPC client. A pre-Publish
    `K_RPC_UNAVAILABLE` may rebuild both RPC and data-plane state and retry once; after `InvokeMultiSet` starts, the same
    code is ambiguous and is not replayed. A dead UB connection is never converted into whole-batch TCP fallback. If the
    same-worker retry still returns `K_URMA_NEED_CONNECT`, `ObjectClientImpl` maps it to
    `SetFailureStage::TRANSFER`, allowing the routing layer to exclude that worker and reroute the group. Only
    per-object failures returned after `WritePayload` may use bounded TCP fallback: limiter admission sends that object
    as a TCP payload, while limiter rejection marks only that key failed and allows other objects to publish.
    `MultiPublishReqPb` has no retry marker, so ambiguous RPC failures are not replayed on the same or another worker.
    The narrow exception is `K_SCALE_DOWN`, which the target returns before entering `MultiPublish`; the SDK safely
    replays each prepared two-step buffer through a complete transaction on a remaining route and retains the existing
    partial-success result contract.
    Pre-Publish rerouting recomputes a worker for every key and regroups the remaining batch instead of moving the whole
    group to the first key's fallback worker. UB writes are submitted and completed under lifecycle lock windows bounded
    by the smaller of 32 objects and the configured process send-lane pool; the MultiPublish RPC uses a separate lock
    window, allowing teardown to proceed between large-batch write groups without permitting the active connection to
    be closed during a write or publish operation. During rolling upgrade, workers must support routed MultiCreate and
    MultiPublish authentication before clients enable routed MSet traffic.
  - `TransportLayer::Get` owns `[TransportGet]` request boundaries and prints `ObjectReadResult::actualKind` as the
    successful request's SHM/UB/TCP transport. Redirect-follow events and successful transport requests use `INFO`;
    recoverable retry, fallback, degradation, metadata movement, and replica switching use `WARNING`;
    terminal route, metadata, data-plane, deadline, replica, missing-result, and materialization failures use `ERROR`.
    Data-plane dispatch logs each selected transporter at `INFO` before sending, and metadata warnings and errors are
    emitted for every occurrence. Other repeated degradation and per-key failure sites are sampled where needed, while
    normal route, metadata, replica, chunk, and payload details remain in `VLOG(1)`. With local cache and cross-node
    connection both enabled, routed same-host reads still use SHM while remote fallback enters `TransportLayer::Get`;
    local-only Get logging remains unchanged. Neither path remaps existing status codes; when every key fails, Get
    returns the first failure in input order. Partial success still returns `K_OK`.
    Same-host routed Get retains the selected worker's invocation guard through SHM response processing, so worker
    switch cleanup cannot unmap the old worker's shared memory while that read is still in flight.
    Client-side dynamic UB activation publishes readiness with release/acquire ordering only after `UrmaManager::Init`
    succeeds; transport selection remains fail-closed during initialization or after failure, without writing the
    process gflag from a heartbeat thread.
    `QueryAndGet` is a Client-to-Worker RPC. The metadata-owner Worker reads only resident local objects inline and
    resolves locations for misses through its existing metadata route; it does not pull, subscribe, create placeholders,
    or load L2 data for this fast path. Same-host requests carry the established SHM session identity, remote UB
    requests carry one preregistered buffer per input key. If SHM preparation fails while URMA is enabled, the client
    tries UB before degrading the whole owner group to TCP; when URMA is disabled, it degrades directly to TCP.
    Results remain positional, and absence of `data_result` means the existing replica-read phase must handle that key.
    Worker access logs expose this two-phase flow as `DS_POSIX_QUERY_AND_GET` on the metadata owner followed by
    `DS_POSIX_REMOTE_GET` or `DS_POSIX_REMOTE_MGET` on the selected data Worker. Same-host SHM reads continue through
    `WorkerOCService.Get` and retain `DS_POSIX_GET`.
  - when the existing client latency trace is enabled for a request, transport-layer Get contributes
    `client.process.direct_route`, `client.rpc.direct_query_and_get`, `client.rpc.direct_get_data`, and
    `client.process.direct_materialize` to the request `latencySummary`. The two RPC-class phases are parent-thread wall
    times, so they intentionally include connection setup, lifecycle-lock contention, task dispatch/wait, and bounded
    retries around the nested RPC or data-plane operation.
  - public full-object `Get` installs one API deadline before choosing the local-cache or direct-read path. A same-host
    SHM attempt and its TransportLayer fallback share that deadline instead of restarting the configured request timeout.
  - traced transport-layer Get data-plane attempts record connection acquisition or rebuild, entry-lock waits,
    RPC-client creation, URMA handshake/finalization, transfer, and retry preparation. If any recorded phase exceeds its
    client process or RPC slow threshold, one `[TransportGet] Phase latency` log prints the slow phase names and all
    recorded durations. Untraced requests do not construct the recorder, read the threshold config, or format the log.
  - On a Worker-local miss, `QueryAndGet` uses side-effect-free `PureQueryMeta` and converts its result into a
    primary-first location list, appending the selected valid non-primary replica when one exists. The established
    `QueryMeta` subscription, payload, and location-update behavior remains unchanged.
  - `tests/st/client/kv_cache/kv_client_transport_get_test.cpp` covers single-key and same-owner multi-key transport
    reads. It disables the local cache, applies the same deterministic hash rule in the SDK and worker processes, and
    resolves the metadata owner through the real SDK `Routing` path before asserting TCP or UB data transport. Its
    access-log fixture also verifies the metadata/data phase actions and early-failure recording.
  - `tests/st/client/kv_cache/kv_client_transport_set_test.cpp` covers the routed Set transaction over TCP or UB. It
    verifies successful data and metadata publication, complete transaction rerouting after a Publish-time scale-down
    or worker-not-ready response, Set and MSet rerouting from Create and Publish stages, and the rule that an ambiguous
    Publish connection failure is not replayed on another worker.
  - `tests/st/client/kv_cache/kv_client_create_timeout_cleanup_test.cpp` uses a 1 GiB Worker SHM arena.
    The client-cleanup case delays 130 Worker responses after `AddShmUnit`, expects all 8 MiB Sets to time out,
    and keeps hard reclaim outside
    the test window, and verifies Worker reference metrics converge before a final Set. A second case blocks all four
    cleanup slots, verifies overflow increments the dropped-cleanup metric, and uses test-only eligibility injection to
    prove Worker hard reclaim returns the reference table to zero before the final Set. A third case pauses Create
    before `AddShmUnit`, observes all three client cleanup calls while the allocation is absent, then releases Create
    after the approximately 500 ms cleanup window. It verifies the late reference first appears and is ultimately
    removed by Worker hard reclaim rather than by client cleanup.
  - A raw Client-to-Worker CQE status `9` quarantines only that routed Set/MSet write target. The current request keeps
    same-worker TCP fallback semantics; a failed request is rerouted only when Publish was not attempted or bRPC marks
    it definitely unsent. Get admission and the Client-local CQE-status-`4` sender circuit remain independent. The
    transport reconcile thread restores a quarantined target only after an exact Client-to-Worker UB WRITE probe and
    current topology-incarnation fencing succeed.
- Useful debug points:
  - `src/datasystem/client/object_cache/object_client_impl.cpp`
  - `src/datasystem/client/service_discovery.cpp`
  - `src/datasystem/pybind_api/pybind_register_*.cpp`

## Transfer Engine Registration Contract

- `TransferEngine.Initialize` accepts `host:0` for dynamic control-plane port selection. The control server binds first
  and resolves the OS-assigned nonzero port before backend initialization, service construction, or worker-thread
  startup; `GetRpcPort` returns that same bound port for peer advertisement. Explicit nonzero ports keep their existing
  behavior, and initialization failure closes the prepared listener and finalizes a partially initialized backend.
- The legacy `RegisterMemory(address, length)` API remains available and means that
  the remotely authorized logical range and the backend-registered physical backing
  are identical.
- `MemoryRegistration` plus `RegisterMemoryEx`/`BatchRegisterMemoryEx` separates a
  logical range from its caller-owned backing. The logical range must be fully
  contained in the backing; overlapping logical ranges and non-identical overlapping
  backings are rejected before backend registration. Registration and unregistration
  batches are capped at 4096 logical ranges. Backing-range planning and batch-internal
  logical-range overlap validation use ordered indexes, avoiding quadratic work within
  one request; batch removal builds hash indexes instead of repeatedly scanning the
  request under the memory-table mutex.
- `TransferEngineState` reference-counts exact backing ranges. One backing is sent to
  the data-plane backend once even when multiple logical ranges share it, and it is
  unregistered only after the last logical reference is removed. Read leases continue
  to protect logical ranges, not the unexposed gaps in a backing.
- HIXL CS mode defaults to `on` and route policy defaults to `roce`, making CS Device RoCE the fail-closed default.
  Runtimes without the HIXL client-server capability fail initialization instead of falling back. Operators can set
  CS mode to `auto` explicitly to restore capability-driven legacy fallback, or `off` to require legacy; they can set
  the route to `auto` explicitly to restore vendor route matching.
  `auto` and `hccs` policies require a 2 MiB-aligned backing base before calling HIXL. Explicit `roce` preserves
  byte-addressed legacy registration. Registration length and transfer address/length remain byte-granular.
- The HIXL backend uses `9.1.0+` as its fully supported baseline. Detected `8.5.2` through `9.0.x` retains a
  warning-backed legacy compatibility path that requires `YR_TE_HIXL_CS_MODE=off`; lower or unknown versions
  disable the backend. The default CS mode remains `on` and fails closed when `CLIENT_SERVER_COMM` is unavailable;
  `auto` enables CS when the capability is reported and otherwise falls back to legacy. In CS mode an
  explicit `YR_TE_HIXL_ROUTE=roce` injects the
  `roce:device` protocol filter and does not require `HCCL_INTRA_ROCE_ENABLE`. Legacy explicit RoCE still requires the
  HCCL switch. Both peers exchange and validate effective engine mode and route before HIXL Connect.
- `YR_TE_HIXL_LOCAL_COMM_RES` optionally supplies a validated HIXL 1.3 JSON object for deployments that need
  explicit `net_instance_id` and endpoint lists. The core `hixl::Hixl` Engine and its AutoConnect capability probe are
  available from HIXL `9.1.0`. `YR_TE_HIXL_AUTO_CONNECT=auto|on|off` defaults to auto mode; `off` retains
  explicit vendor Connect as the rollback path. AutoConnect does not bypass TE authorization or generation checks.
- Receiver-driven READ retries one `kNotReady` or `kRuntimeError` failure after releasing the old lease, clearing the
  route and generation cache, and rebuilding the full connection/authorization chain. Other errors are not retried.
- Transfer-engine control frames are capped at 4 MiB, control strings at 64 KiB, one READ batch at 4096 items, and
  active leased ranges at 65536. Socket operations use bounded connect/read/write waits. Server shutdown cancels queued
  and active sockets instead of draining slow connections.
- Receiver-driven read leases use non-sequential bearer tokens bound to requester host/port/device. Finalize closes new lease
  admission and waits for owner-side leases before clearing registration or finalizing HIXL; a 30-second wait expiry
  returns `kNotReady` so callers can retry without freeing HBM early. HIXL initialization rejects a read-lease TTL that
  does not exceed the transfer timeout by at least one second. The owner grants the backend's validated TTL rather than
  parsing the environment a second time. Public registration, unregistration, synchronous read, and finalization entrypoints
  bind the ACL device on their calling thread before invoking the HIXL backend. The owner TTL handoff is covered by
  `TransferControlServiceLltTest.GrantsBackendValidatedReadLeaseTtl`.
- Receiver-driven local destinations are pinned by physical backing under `apiMutex_` before preparation and remain
  pinned through connection setup, retries, and completion. Backing lookup uses an ordered address index; unregistering
  a logical registration on a pinned backing returns `kNotReady` without changing the batch. Unrelated backings can
  still be unregistered. The data-plane backend remains responsible for completion semantics on return.
- Connection readiness, endpoint caches, backend connection keys, and physical endpoint tracking each have a 4096-entry
  bound. At capacity, receiver-driven owner initialization replaces the oldest owner-only rendezvous state so a
  long-lived RFork seed can serve sequential requesters. An evicted requester re-handshakes on its next readiness query.
  Requester-side readiness and data-plane connections are preserved by this eviction. Other new entries are rejected at capacity.
  Cached reads check both
  local and remote registration generations and backend readiness; endpoint cleanup failures stay tracked and must
  succeed before reconnect can reuse them. A single alias abort preserves other aliases, while a transfer failure
  or stale peer generation invalidates all backend keys referencing the endpoint. Registration generation changes
  clear readiness and endpoint caches for every peer, so incremental registration forces active peers through the full
  connection and authorization handshake again. AutoConnect transfer failure drops local route tracking without a
  vendor Disconnect because HIXL automatically cleans abnormal AutoConnect links. Explicit abort, peer-generation
  invalidation, and registration changes still issue vendor Disconnect; `NOT_CONNECTED` completes cleanup, while other
  failures remain pending. Explicit-connect failure retains the same unsuccessful-Disconnect cleanup. Failed connection
  setup removes the partially installed requester route. HIXL externally requires every link to be disconnected before
  registered memory is deregistered, so registration-generation invalidation cannot only discard local tracking.
- Connection publication uses the lock order `chainMutex_` -> `apiMutex_` -> `endpointCacheMutex_`. Registration paths
  take the registered-memory table's internal mutex below `apiMutex_`; degraded-state shutdown may likewise take the
  control-service owner-init queue mutex below `apiMutex_`. Neither component may acquire `apiMutex_` in the reverse
  direction.
  The opt-in environment
  diagnostic logs a fixed TransferEngine configuration allowlist once per stage in each process, never the complete process environment.
- The Python facade accepts the Mooncake-compatible four-argument initialization
  form with empty metadata or `P2PHANDSHAKE`, while retaining the three-argument
  YuanRong overload. `location` and `transport_hint` are compatibility arguments;
  `transport_hint` does not select HCCS versus RoCE.
- The integrated DataSystem wheel lazily exports `TransferEngine`, `MemoryRegistration`, `Result`, and `ErrorCode`
  from its optional `_transfer_engine` extension without loading the main client native library during parent import.
- Registration rollback failure closes control-service admission and marks the engine degraded without clearing
  registrations or finalizing the backend. `Finalize` serializes cleanup, closes admission before draining local reads,
  and waits separately for local reads and remote leases (30 seconds per stage, `kNotReady` on expiry). Callers retain
  all affected backing allocations, including failed-batch registrations, until finalization succeeds, then reinitialize.
  If ACL device binding fails at finalization, it returns `kRuntimeError` before HIXL teardown; the native destructor
  terminates on that failure rather than destroying an incompletely finalized backend. The failure and retry paths are
  covered by `TransferEngineInitializationLltTest.FailedFinalizeDeviceBindPreservesStateForRetry` and
  `TransferEngineInitializationLltTest.DestructorStopsOnUnrecoverableFinalizeFailure`.
- The wire protocol and lease-expiry policy are unchanged by these lifetime fixes. Owner TTL versus requester queueing,
  timeout, and device-operation termination still needs a separate HIXL-backed protocol design; do not infer that a
  local reference count or configured TTL alone proves remote DMA quiescence.
- Source-of-truth files:
  - `transfer_engine/include/datasystem/transfer_engine/transfer_engine.h`
  - `transfer_engine/src/transfer_engine.cpp`
  - `transfer_engine/src/internal/memory/registered_memory_table.*`
  - `transfer_engine/src/internal/backend/ascend/hixl_config.*`
  - `transfer_engine/src/internal/backend/ascend/ascend_backend.*`
  - `transfer_engine/src/python/py_transfer_engine.cpp`

## Fast Verification

- Rebuild repository artifacts:
  - `bash build.sh`
- Rebuild tests:
  - `bash build.sh -t build`
- Run client-related C++ tests by label:
  - `bash build.sh -t run_cases -l ut`
  - `bash build.sh -t run_cases -l st`
- Narrow by test binary when iterating:
  - inspect `tests/ut/CMakeLists.txt` and `tests/st/CMakeLists.txt` for binaries such as `ds_ut`, `ds_ut_object`, `ds_st_object_cache`, `ds_st_kv_cache`
- Run the hardware-independent UB admission benchmark with the URMA mock build configuration:
  - `bazel run --define enable_urma_mock=true //tests/perf/client:peer_ub_admission_timeout_bench -- --threads=16 --reports-per-thread=30000`
  - the admission tool executes the real `PeerUbAdmission::ReportOutcome` state-machine path and reports its state,
    epoch, recovery-probe outcome, and process CPU time; it is not a bRPC or physical-UB CPU measurement.

## Worker connection failure feedback

- `src/datasystem/client/object_cache/routing/broken_filter.*` isolates `K_RPC_PEER_DEAD` for five seconds immediately.
  `K_CLIENT_WORKER_DISCONNECT` still requires 100 failures within five seconds. Ring updates preserve unexpired
  connection isolation, while clearing `K_SCALE_DOWN` isolation and incomplete disconnect bursts through a CAS update.
- `object_client_impl.cpp` reports Create, MCreate, Publish, MSet and Get connection failures through
  `Routing::UpdateState`. The local-cache write shortcut consults the same `BrokenFilter`.
  Failure feedback does not grant additional Create or Publish replay permission.
- `client_worker_api/iclient_worker_api.h` exposes an optional Get ingress-status output used by ObjectClientImpl's
  LOCAL-first read path.
  Downstream response failures retain their public status without being attributed to the ingress Worker.
  An ingress session-invalid disconnect still triggers the existing re-registration and Get retry path.
- Regression coverage lives in `tests/ut/client/{transport,client_worker_remote_api_reconnect}_test.cpp`,
  `tests/ut/client/routing/*_test.cpp` and `tests/st/client/kv_cache/kv_cache_client_test.cpp`.

## Read-path transport failure handling

- `K_URMA_NEED_CONNECT` (1006) means the worker no longer recognizes the client's UB connection
  (`UrmaManager::CheckUrmaConnectionStable`). It is returned by the metadata `QueryAndGet` **precheck**, which guards
  only UB data requests and runs before the Worker writes inline data.
- Retry handling per path:
  - metadata `QueryAndGet`: `ObjectMetadataClient::PrepareQueryRetry` calls
    `DataPlaneManager::RebuildStaleUbDataPlane` with the serving transporter as an identity guard, then retries once
    over UB within the original request deadline. The existing per-endpoint rebuild slot provides single-flight;
    the replacement handshake runs without the entry lock and a short write lock publishes the completed UB plane.
    Concurrent stale responders wait with deadline-aware backoff. The rebuild owner claims the atomic slot under the
  endpoint read lock; waiters observe the occupied slot without contending for the write lock, and the final lease
  checks the same state before dispatch. A failed rebuild publishes the cooldown and detaches the known-stale UB
  transporter under one endpoint write lock before releasing the slot, then closes it outside the lock. If teardown
  replaces the endpoint entry during the lock-free handshake, publication returns `K_TRY_AGAIN`; the caller reacquires
  the current admitted entry and RPC client as part of the same request and continues within the original deadline.
  An older in-flight rebuild clears the cooldown only if the observed generation is unchanged, so persistent peer
  rejection cannot cause one handshake per waiting request.
  - replica / direct read: `DataPlaneExecutor::PrepareRetry` calls `ResetDataPlane` and retries.
  - writes: `TransportLayer::RebuildPlaneOnSetFailure` calls `ResetDataPlane` and retries.
- **Invariant: the read-path recovery gates must stay opt-in.** `GetOrCreate`, `AcquireDataPlaneLease` and
  `EnsureTransporterLocked` are shared by Set, Create, direct H2D leases and replica reads, and those callers treat
  connection errors as terminal. `ObjectMetadataClient` opts UB leases into the endpoint cooldown and rebuild-slot
  checks; all other callers retain the default behaviour.
- The 1006 branch releases the prepared UB receive buffers before waiting for or performing the handshake, then
  recreates them after recovery: the precheck rejects the request before the worker writes anything, so there is
  nothing to quarantine. Delayed release and TCP fallback are not used for that recovery attempt.
  An undispatched transporter-replacement race before or after the Worker 1006 retries UB with deadline-aware backoff
  instead of entering the generic inline-to-TCP fallback or consuming the one Worker reconnect attempt; a second Worker
  response carrying 1006 is still returned.
- The worker-entry precheck resolves a missing client-id key through the peer address
  (`fast_transport_manager_wrapper.cpp` passes `remote.request_address()` as `fallbackAddress`): a handshake that
  registered before the client id was known lives under the address. The fallback is consulted **only** when the
  request key has no connection at all, so an address-keyed hit never masks a stale instance id. A connection reached
  through the fallback reports `K_URMA_NEED_CONNECT` (never `K_URMA_TRY_AGAIN`) when it is circuit-broken, because
  `K_URMA_TRY_AGAIN` is outside both the worker-side remap and the read path's self-heal and would hard-fail a read.

## Read-path UB rebuild coordination

- `DataPlaneManager::AdmitUbRead` evaluates two read-path-private gates from a single entry lookup: the rebuild
  cooldown (a fixed 1000 ms, armed by any read-path UB handshake failure, not only 1006) and a per-endpoint rebuild
  slot. It returns `PROCEED` (a usable data plane), `REBUILD` (this request owns the slot and must release it through
  `DataPlaneManager::UbRebuildSlotGuard`), or `DEGRADE` (serve this request over TCP inline instead of queueing).
- The slot exists because a wave of readers can all pass the cooldown before the first handshake fails and arms it:
  without coordination every queued reader pays for its own doomed handshake. Exactly one request rebuilds; waiters
  never block and no lock is held across the RPC. Both gates stay private to the read path — writers, direct H2D
  leases and replica reads keep their `GetOrCreate` behaviour.
- A `REBUILD` verdict carries a release obligation: the caller must destroy its `DataPlaneManager::UbRebuildSlotGuard`
  when the handshake attempt ends. A slot that is never released leaves `ubRebuildSlotOwner` non-zero and silently
  degrades every later reader of that endpoint to TCP until the entry is reconciled or torn down. The guard is nested
  in `DataPlaneManager` and declared in `data_plane_manager.h` next to `AdmitUbRead` for that reason.
- Resuming UB after the cooldown elapses is part of the contract: the read path must not give UB up permanently.
- A 1006 returned by an established metadata request bypasses this initial-handshake cooldown: the existing endpoint
  rebuild slot elects one handshake outside the entry lock. Slot acquisition uses the endpoint read lock and an atomic
  compare-exchange; only final publication takes the write lock. Waiters therefore avoid write-lock contention while
  the owner is handshaking, observe the completed replacement before competing again, and the original request retries
  UB once.

## Open Questions

- Should service discovery be documented as a C++-only advanced entrypoint for now, since Python constructors do not currently expose it directly?

## Coordinator Set admission redirects

`ObjectClientImpl::ExecuteSetFlow` consumes typed pre-execution `WorkerRedirectPb` from Create / Publish. Each rejection carries at most three request-key-rotated candidates. Routing validates those candidates directly against its immutable ring, placement policy, health filters, and hard exclusions; it does not build an exclusion list for every other Worker. The SDK retains the request deadline and immediately isolates a rejecting Worker through the existing routing filter until the next ring update. Only typed Coordinator admission rejections expand the distinct-address budget; ordinary errors keep the existing bound. `ClientWorkerRemoteApi::Publish` preserves ambiguous earlier RPC failures so a later redirect cannot authorize unsafe replay. Transport UT covers candidate preference, cross-request isolation, retry budgets, and ambiguous Publish results.

`Create(Buffer)` uses the same typed redirect parser, candidate-aware route selection, and distinct-worker budget
through `ObjectClientImpl::ExecuteCreateFlow`. A valid `request_not_executed` redirect authorizes another Create;
unmarked, malformed, or ambiguous failures retain their original status. The API deadline is checked before each
attempt, and Buffer ownership is established only after a successful allocation. `RoutedCreateRedirectTest.*` in
`tests/ut/client/transport_test.cpp` reproduces the old single-attempt failure and covers candidate preference, empty or
stale hints, three consecutive rejecting workers, exhaustion, and deadline/non-replay boundaries.
`K_RPC_PEER_DEAD` also permits retry only when the final brpc attempt was definitely not sent and no earlier attempt
had an ambiguous outcome; each failed worker is excluded from this Create call. `ClientWorkerRemoteApi::Create` and
`TransportLayer::Create` suppress the final not-sent marker if an earlier attempt had an ambiguous outcome. Peer-dead
also enters the existing routing failure filter, which isolates the failed worker for three seconds. The existing
distinct-worker budget and API deadline bound retry. Ambiguous failures remain terminal.
The manual Coordinator backend ST `CoordinatorWriteRedirectTest.ThreeExitingWorkersReturnLiveCandidateAndWritesSucceed`
checks both two-step SHM Create/Publish and Set while three exiting workers are still ACTIVE in the committed ring.

- RPC 凭证 owner：OC／SC／Perf SDK 的 `signature_` 使用 shared provider，OC 与 SC remote API 的共享构造路径在初始化期保留同一 owner；旧裸指针借用构造保留给本地／既有内部消费者。OC `CloneWith` 原虚签名保留，同源／默认参数继承 owner，异源返回空候选，failover 在解引用前检查。引用计数只在构造、克隆和销毁处改变，不进入逐请求读取；固定模式已在 CommonApi 初始化记录，OFF 首次启用在修改凭证前拒绝，CloneWith 继承模式；非空轮换保留各 provider 内的成对快照。生产 Channel 已配套接线；固定模式、CloneWith 和 creator 生命周期已取得定向组件证据，定向组合回归通过；性能与旧二进制混部仍是独立验证项。

- `ClientWorkerRemoteCommonApi` also exposes the shared `Signature` constructor used by direct common/control clients;
  it delegates normal construction and retains the provider before mode initialization. The raw-pointer constructor
  does not supply authentication ownership. This is a cold construction contract, with no request-path work added.

### SHM locality during topology recovery

Automatic transport selection uses `DataPlaneManager::ResolveTransportHint` to prefer an established live SHM session when the worker hostId is missing and membership is non-draining. An immutable snapshot reuse-candidate set prevents overriding explicit remote locality or draining policy and avoids connection lookup for ordinary remote workers. The map accessor is released before the check takes an entry read lock and never closes data planes. An allocated transporter without a registered session is insufficient; draining and dead sessions are excluded. Explicit fallback hints bypass resolution, and UB write allocations retain their existing publish override. Topology publication is unchanged.

RPC heartbeat recovery: `ClientWorkerRemoteCommonApi::SendHeartbeat` retries a peer-dead control channel once through an isolated connection group within the original heartbeat deadline. Only a successful heartbeat response can trigger existing restart/session recovery; business writes are not replayed by this probe. Regression coverage is in `tests/ut/client/client_worker_remote_api_reconnect_test.cpp`.

## Failover exclusion spreads across survivors

`WorkerRouter::SelectWorkerFromView` walks the token ring deterministically (first available candidate from the key's
token slot) whenever the caller passes an empty exclusion list — primary owner placement stays stable. When callers
pass exclusions (retry away a dead owner, `SelectWorkers` batch failover, admission redirect), the walk instead
collects every currently available candidate (excluded/filtered/unavailable removed, HostPort-deduplicated) and
samples one uniformly with a thread-local `mt19937`, so independent retries fan out across survivors instead of
stampeding the deterministic ring successor. Empty candidate sets keep the `K_NO_AVAILABLE_WORKER` contract. The
scheduler post-processing (`SelectWorkerByScheduling`), `SelectWorkerFromCandidates`, and same-node branches are
unchanged. Hot-path impact: exclusion-free selection is untouched; the randomized path allocates one bounded
vector+set per failover call.
- Source: `src/datasystem/client/object_cache/routing/worker_router.cpp` (`SelectWorkerFromView` ring-walk branch).
- Regression: `tests/ut/client/routing/worker_router_test.cpp`
  `RoutingTest/FailoverExclusionSpreadsTrafficAcrossSurvivors`; end-to-end
  `tests/st/client/kv_cache/fast_isolation_guard_test.cpp`
  `FastIsolationGuardTest.LEVEL1_FailoverTrafficSpreadsToSurvivors` (manual external-cluster run against a
  coordinator-mode cluster; the bazel sandbox cannot launch ExternalCluster tests).
