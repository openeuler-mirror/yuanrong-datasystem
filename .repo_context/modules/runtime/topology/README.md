# Cluster Topology Runtime

## Scope

- Status: `active`
- Canonical source roots:
  - `src/datasystem/cluster`
  - `src/datasystem/protos/cluster_topology.proto`
  - `src/datasystem/coordinator/coordinator_store_backend.{h,cpp}`
  - `src/datasystem/coordinator/topology_control_host.{h,cpp}`
  - `src/datasystem/worker/worker_oc_server.cpp`
  - `src/datasystem/worker/metadata_route_resolver.{h,cpp}`
- The module owns authoritative cluster membership state, immutable routing snapshots, topology planning, task
  materialization/execution, and the backend-specific control loop.
- `TopologyEngine` owns the membership cache in `MembershipEndpointView`, protected by its existing shared mutex.
  Initial Coordinator watch values and PUT/DELETE events update it; a Range rebuilds the table every 30 seconds after
  a random initial delay in [0, 30) seconds, removing absent entries and covered deletion tombstones,
  preserving events newer than the Range revision. ETCD additionally bootstraps the cache before installing its watch.
  Coordinator watch ownership fences refresh commits; changing watch identity clears the previous cache.
- Tests asserting same-host SHM must wait for the published `GetHashRing.host_id_map` before initializing SDK routing.
  Worker readiness alone does not guarantee this projection. `CoordinatorWriteRedirectTest` overrides only the first
  refresh delay through `TopologyEngine.initialMembershipRefreshDelayMs` and verifies all expected address/hostId pairs;
  the production jitter and periodic refresh interval remain unchanged.
- Topology readers and watch callbacks obtain hostIds locally; standalone readers without a view read topology only.
  `GetRoutingHostIds` reads the view. `GetHashRing` uses the published snapshot, without foreground map rebuilding.
  Local hostId queries expose no revision; the snapshot uses `HostIdsKnown()` to distinguish unknown from known-empty maps,
  with revision ordering confined to the membership view. After construction or clearing, the projection stays unknown
  until a full Range commits; individual initial-watch values do not prove completeness. Last-good published hostIds
  survive this window; a fresh Coordinator worker waits for the first successful periodic refresh to publish hostIds.
  Snapshots precompute a separate SHA256 hostId content digest through `Hasher::GetStringMapSha256Hex`: sort by key,
  then encode decimal byte length, colon and bytes for each key and value. Empty maps have a nonempty digest.
  GetHashRing compares both topology version and the SDK's accepted hostId digest, returning a complete
  `hash_ring_changed=true` payload when either differs. Empty request digests preserve legacy version-only behavior.
  The request extension follows authentication fields so old-schema protobuf reserialization preserves signed bytes.
- Headers under `src/datasystem/cluster` are repository-internal composition interfaces, not installed SDK headers or
  a cross-release source-compatibility surface. Bazel visibility and CMake public include propagation support monorepo
  consumers; external client compatibility is owned by installed headers under `include/datasystem`.
- Coordinator Store `Put` reports create-only collisions as `K_DUPLICATED`, missing version/revision-fenced keys as
  `K_NOT_FOUND`, and version/modification/global revision mismatches as `K_DATA_INCONSISTENCY`. Initial membership
  publication retries these three outcomes by repeating the full read-and-CAS operation within its existing retry
  window. Worker startup READY publication also retries these conflicts within its existing deadline and poll interval;
  `CoordinatorReadyMembershipRetryTest` injects repeated conflicts before the lifecycle update and checks cross-worker IO.
  `common/coordinator/coordinator_status.h::IsCoordinatorCasConflict` classifies conditional-write conflicts only.
  Leader reconciliation retries CAS conflicts; lifecycle retries require an advanced same-process, same-Coordinator revision.
  ScaleIn metadata-marker CAS conflicts preserve the executor retry ledger without broadening business callback retries.
  Both Coordinator CAS helpers recognize these conflicts; revision-fenced Controller CAS returns a stale
  snapshot conflict immediately so its caller can recompute from fresh authority state. Router behavior is unchanged.
  This error contract is specific to `Put`; KeepAlive/Delete identity and revision fences retain their existing codes.
  Recovery create-once installation treats `K_DUPLICATED` as blocked before the hard deadline, preserving the
  existing topology instead of retrying installation over it; the hard-deadline fallback is unchanged.
- `DsCoordinationBackend` preserves the topology architecture while using the in-memory Coordinator transport. A
  restarted Coordinator fences its new lifetime with `CoordinatorId`, gates topology/task/notify access, accepts
  Worker-reported last-good topology candidates, installs one canonical highest version, and regenerates derived work.
  Membership mutation and keepalive RPCs additionally carry the exact key modification revision, so a delayed RPC from
  an older same-address Worker incarnation cannot overwrite or renew the current membership record. Revisions are
  monotonic only within one Coordinator lifetime: a same-lifetime delayed Ensure retains the newer local revision, while
  a changed `CoordinatorId` replaces it with the new in-memory Store's ensured revision even when that number is lower.
  `membershipMutationMutex_` protects only short local snapshot and commit sections; Coordinator RPCs, identity refresh,
  watch reset dispatch and membership-ready callbacks always run after releasing it. Each mutation captures the paired
  `(CoordinatorId, modRevision)` incarnation, executes its remotely fenced RPC, then commits only when the response is
  current. A higher revision in the same Coordinator lifetime supersedes a delayed result; lifecycle publication then
  retries at most once with the current token and the original absolute deadline, while a response from a stale lifetime
  returns `K_TRY_AGAIN`. Positive sub-millisecond deadline remainder is rounded up so a caller's final 1 ms budget still
  reaches the Coordinator. A successful old-generation response may advance the local revision fence but cannot replace
  a newer process timestamp; it is retried with the current payload within that same attempt/deadline budget.
  Lifecycle publication requires a nonempty Coordinator identity, an established modification revision and a positive
  TTL, not a successful most-recent KeepAlive RPC. Its fenced Put can renew an existing membership after a transient
  renewal failure; missing or replaced memberships still fail the server-side fence. Only a successful current-payload
  commit clears the local renewal-failure flag. This rule is specific to Coordinator membership writes, not ETCD lease
  writes or sidecar TTL keys. `DsCoordinationBackendSessionTest` covers READY after renewal failure, missing/replaced
  memberships, changed Coordinator identity, unestablished membership and failed READY writes.
  Membership deletion explicitly carries both captured fields; proxy implementations that do not support the paired
  fence fail closed instead of degrading to a revision-only delete. Recreation treats either field changing as a new
  remote incarnation whose process timestamp must still match. Because Coordinator Ensure cannot use the ordinary
  membership mod-revision CAS, it republishes a same-process READY or EXITING value when its captured payload is stale.
  Successful membership callbacks use a local commit epoch so a delayed callback cannot regress identity/watch state.
  The local cleanup gate remains outside the mutation lock. Installation stays outside the Reconciler state mutex
  because it synchronously publishes membership readiness, then Router identity is rechecked before reporting. Failed
  identity probes schedule exponential backoff from probe completion rather than probe start, so a slow probe cannot
  consume its own throttle interval and immediately amplify concurrent failure signals to the maximum backoff. The
  backoff cap is 1 second for the first 10 seconds of an outage, then grows every 10 seconds through 2, 4, and 5 seconds;
  a successful identity probe resets both the outage window and backoff.
  Worker routing rejects Leader term regression only within the cached Coordinator process lifetime. A different
  `CoordinatorId` starts a new term fence even when its term is lower, and publishes a new route epoch so a surviving
  Worker can recreate membership after the Coordinator deployment is rebuilt.
  Each RPC captures the current route epoch. A response crossing a route change cannot replace the new identity;
  Router retries the current route within the original deadline, without exposing the conflict as an immediate Proxy
  failure. Rejected responses never retain a successful status. All routed RPCs use one deadline-driven retry policy.
  The first RPC to a cached Leader receives half the original budget, with a 1-second floor, capped by the remaining
  deadline and caller maximum. Later attempts share the remaining time with queued candidates. There is no fixed
  attempt limit, per-address budget ledger, or failed-address blacklist. Follower hints may revisit a failed Leader;
  redirects wait for the retry interval and exhausted candidate lists refresh with bounded jittered backoff.
  Terminal business errors retain their existing contract, including CAS version-conflict handling by the caller.
  Discovery cache construction and successful refresh shuffle validated, deduplicated candidates before publication.
  Snapshot reads preserve that order, and Router still prioritizes its cached Leader. Initial candidates are logged once;
  refresh logs only membership changes, not permutations of the same addresses.
  Accepted nonterminal Coordinator results survive candidate rounds and deadline exhaustion. A candidate skipped
  for lack of budget is not a new RPC result; headerless transport failures cannot overwrite an accepted Coordinator
  result. Headerless errors explicitly marked as server application responses return directly, except `K_NOT_READY`,
  which retains readiness routing. This preserves membership `K_TRY_AGAIN`/`K_NOT_FOUND` for renewal repair instead of
  replacing them with follower redirects. Failed calls that encountered transport timeouts append a compact routing
  summary (first timeout address/budget, attempts, retry rounds, elapsed time, and last response header);
  Proxy appends the request type without logging request keys or values.
  Coordinator-side membership loss only re-ensures the current Worker payload and does not publish `RESTARTING` or run
  the local rejoin cleanup. Only `TopologyEngine` confirmation that the local Worker must rejoin uses the explicit
  destructive rejoin path. This keeps a new Coordinator lifetime from being mistaken for a new Worker incarnation.
  Successful rejoin reopens incoming migration admission synchronously after the READY write under the reconciler's
  ensure lock. Failed attempts keep admission closed; retries rerun cleanup and preserve rejoin across Leader changes.
  Existing exit, shutdown and scale-in drain state prevent reopening, while eviction-policy pauses remain independent.
  `CoordinatorRejoinMigrationTest.RejoinedWorkerAcceptsIncomingMigration` isolates a live Worker, observes admission
  cleanup, and checks migration after that same PID rejoins. It then scales down the other Worker and verifies both
  migrated object locations and payloads on the survivor after the source exits. The case is in
  `ds_st_coordinator_backend_manual`; its gtest name includes the `LEVEL1_` prefix.
  A successful local reconciliation-to-READY write also replaces the local renewal payload and its modification
  revision before later Ensure/keepalive activity can replay it. Ensure payload capture and returned-revision
  installation use short mutation-lock sections around a lock-free remote RPC; revision ordering plus bounded
  compensation prevents an earlier RECOVERING payload from replacing a later READY transition. Failed writes and
  reconciliation of another Worker do not change that process-local payload. Voluntary EXITING intent is monotonic for
  one Worker process lifetime in both Coordinator and
  ETCD backends: reconciliation, READY publication, Ensure and lease recreation cannot replace it with a non-EXITING
  value, including when the first EXITING write fails. Engine shutdown publishes STOPPING and closes its local admission
  gate before backend teardown; it does not wait for an in-flight membership RPC before canceling event sources.
  Worker Leader reconciliation installs ensured membership outside its state mutex because installation synchronously
  publishes membership readiness; it then rechecks Router identity before reporting so a successor lifetime can enqueue
  its fenced Ensure without recursive locking or a stale recovery report. Coordinator-side `EnsureLeaderMembership`
  uses the same `TopologyControlHost` reservation/completion transaction as normal membership Put, so topology recovery
  cannot become READY with committed memberships but no Controller runtime owner. Reconciler shutdown transfers its
  Ensure pool under the scheduling mutex and joins outside the lock, fencing already copied membership callbacks from
  pool destruction without deadlocking the Ensure loop. If Worker startup fails after Coordinator membership
  publication, Engine first drains membership event sources and then conditionally deletes that startup incarnation.
  The existing CoordinatorId and modification-revision fences prevent an old failed process from deleting a replacement
  at the same address; an unavailable Coordinator leaves TTL expiry as the fallback. This exact fenced membership
  rollback is the only Delete operation admitted while the Coordinator Leader is recovering. Its committed Store
  mutation synchronously removes the recovery context, then the Coordinator rechecks that Leader term after releasing
  the shared operation fence and opens the recovery gate when no discovered cluster remains blocked. Ordinary Delete
  operations remain gated; the owning backend uses the proxy's narrow `DeleteMembership` recovery-control operation,
  while the Coordinator independently validates the exact membership key and both fences.
  `TopologyControlHost` then creates one centralized `TopologyControllerRuntime` per admitted cluster inside
  `datasystem_coordinator`; a Coordinator-backed Worker only consumes topology/own-notify and executes business effects.

## Current Design Shape

- `datasystem::cluster::TopologyEngine` is the Worker-role composition root. Its nested Builder is the sole Worker
  construction path. Engine creates the member backend, algorithm, Worker repository/reader, dispatcher, executor,
  immutable snapshot state, placement facade, endpoint view, and optional Coordinator recovery reporter. ETCD mode also
  creates the existing controller backend, `TopologyControllerRuntime`, local liveness probe, and Janitor. Coordinator
  mode deliberately does not create those control-role components. Engine does not own standalone Observer.
- Every ETCD Worker may run a `TopologyController`. Controllers contend through the single authoritative topology-key
  CAS; controller identity is not persisted, and deterministic batch/task identities make duplicate reconciliation safe.
- `CoordinatorStoreBackend` adapts one cluster-scoped view of the existing in-memory `CoordinatorStore` to the unchanged
  `ICoordinationBackend` KV/CAS contract. It owns no thread, watch, lease, or recovery state. Coordinator RPC ingress
  accepts only physical keys that strictly parse into a registered topology-coordination keyspace; there is no `OTHER`
  kind or generic-RPC bypass. This policy stays above `CoordinatorStore`, whose internal KV/range/watch/TTL semantics
  remain generic.
- `TopologyControlHost` is the Coordinator-process lifecycle owner for `cluster_name -> TopologyControllerRuntime`.
  It admits only clusters whose membership mutation has committed, waits for `TopologyRecoveryManager` to report READY,
  starts/stops Runtime dependencies outside its mutex, enforces the active-cluster cap, and keeps each cluster's
  retry/blocking state isolated. Each entry owns its own `HashAlgorithm`, Store adapter, and Runtime, destroyed in
  Runtime -> backend -> algorithm order.
  Store topology/membership/migrate-task/delete-task mutations are payload-free doorbells only. Membership PUT bursts and
  task-progress bursts coalesce into the Host's dirty bit; notify mutations do not wake the Host. The Controller derives
  task IDs from current topology and exact-reads those IDs, so the Host never scans task prefixes.
- `TopologyRepository` stores one `ClusterTopologyPb` authority record plus derived task/notify records and ScaleIn
  metadata-done markers. Derived records cannot replace topology authority; final progress and batch transitions are
  fenced by topology version and batch epoch.
- `MembershipPb` persists member identity, state, and only non-default token seed overrides. The repository codec
  reconstructs the complete token vector in logical token-index order from the member address, cluster-level
  `tokens_per_member`, and each optional seed override before publishing domain topology state. Encoding copies the
  stored overrides and rejects token vectors that cannot be reproduced by that fixed derivation rule, so member
  processing order cannot change persisted collision decisions. Schema version 2 is an intentional hard protocol
  cutover and is not compatible with schema version 1 topology records or clients. The codec derives the token count from
  the topology record rather than process flags, and both persisted topology and client routing preparation reject more
  than 640,000 total tokens. Bootstrap fixes the initial cluster value at 32 tokens per member; all later scale-out and
  recovery planning preserves the value copied from the topology snapshot. Existing topology records therefore retain
  their stored token count. Clients use the topology value when rebuilding their routing index. Routing snapshots never
  recompute tokens on the foreground path.
- `cluster_topology.proto` owns these topology records under protobuf package `datasystem`; coordinator and other
  unrelated protobuf contracts remain separate schemas.
- `TopologyEngine`, `TopologyController`, and standalone `TopologyObserver` each own one serialized state loop. ETCD
  Workers use the Worker-owned `EtcdStore` and one unified watch stream for exact topology/local notify plus membership;
  Engine routes physical-key events by role. The Engine loop hands `TopologyCallbackCompletion` events to its elastic
  `TopologyProgress` pool (floor 1, bound 32, idle shrink; `Builder::SetProgressThreads(0)` restores inline serial
  processing) so per-completion fence revalidation and the progress CAS run with bounded concurrency; each completion
  is still independently revalidated against the authority, so pool concurrency preserves the fence/epoch ordering
  contract. After each pooled completion the worker submits a coalesced `topology/progress-doorbell` event so the
  serial loop wakes and its executor tick promptly submits work the completion rescheduled due-now (ScaleIn
  metadata-gate handoff to data drain, bounded retries); without the doorbell the loop would sleep until its next
  probe deadline. Fence revalidation always performs a full authoritative read: a revision alone cannot prove the
  authority generation, so conditional-read reuse is only safe once revision is bound to the authority instance
  identity. Controller validates and applies ETCD topology/membership PUT values to its
  state-thread-owned fact cache; a membership DELETE exact-resyncs the complete prefix because the event carries no
  replacement value and same-revision deletes are dispatched individually. A Coordinator-mode Worker directly validates
  and publishes a complete exact topology PUT only while its captured `CoordinatorId` and watch ID still own the current
  registration, including canonical digest and authority revision. Invalidation immediately revokes direct-apply
  ownership; after decode/hash, a narrow watch-state fence revalidates and linearizes only Snapshot publication before
  finalize, RPC, and notification work continues outside the lock. A complete version gap atomically replaces the older
  Snapshot. RESET, DELETE, empty or malformed payloads, stale authority identity, version rollback, and digest conflict
  retain the last-good Snapshot and use the existing exact-read fallback, whose repeated conflict still isolates the
  role. Unified ETCD Worker events and local notify events remain exact-read doorbells. Coordinator Host keeps Store
  mutations as RESET doorbells, so its Controller continues exact-reading Store facts. The standalone Router Observer
  conditionally polls the exact Coordinator topology key and retains its last valid snapshot on read failure.
- After a Worker has an authoritative topology Snapshot, subsequent exact reads send its `AuthorityRevision` as
  `known_mod_revision`. Coordinator compares that token with the topology key's modification revision and returns
  `unchanged=true` without the topology value when they match. Revision zero keeps exact and prefix Range behavior
  unchanged; only exact-key reads accept a positive conditional revision, while a positive revision with a non-empty
  range end returns `K_INVALID`. Missing keys, changed keys, and older peers retain full-read behavior. Workers accept
  `unchanged` only when the request and response belong to the same Coordinator process lifetime, and unified ETCD
  topology reads remain unconditional because bare revisions do not identify an ETCD authority lineage. The protobuf
  fields are append-only for rolling compatibility. After either an unchanged exact read or a newly published Coordinator
  topology, Worker readiness restoration exact-reads only its local membership key; it never fetches the complete
  membership prefix for that local lifecycle check.
- When unified ETCD loses write quorum or becomes unreachable after a last-good snapshot exists, Engine publishes
  `CONTROL_DEGRADED` without revoking business admission and keeps that immutable snapshot authoritative. The Controller
  treats ETCD membership absence as suspicion rather than proof of Worker failure: only members continuously absent for
  `nodeDeadTimeout` are direct-probed. Canonical committed-member order assigns each target to its fixed successor, so
  exactly one Controller owns that target's probe and each Controller owns at most one target. This ownership changes
  only after a new authoritative topology is committed; local membership timers cannot create extra reporters. A
  responding member starts a new absence window, and a target not owned or not probed by this Controller cannot enter
  its Failure plan. When a topology has at least one committed member and none of those committed addresses has a
  matching membership row, the Controller preserves the last-good topology while reusing the same continuous-absence
  timer. The collective path observes only its deterministic sample subset in the classifier, discards timers outside
  that subset, and never materializes or sorts a full-topology failure classification on each reconcile. After
  `nodeDeadTimeout`, it samples at most five address-sorted committed members and probes one sample per reconcile. ETCD
  assigns the current address-smallest READY membership as the sole probe owner;
  Coordinator uses one stable central-owner identity and reuses the existing watch RPC transport with a validation-only
  event rejected during whole-batch validation. The dispatched application-error response proves process liveness
  without delivery to the watch handler or triggering rewatch. Topology-version, ETCD READY-owner, or no-READY
  transitions fence all accumulated sample progress, including A -> B -> A changes. The
  Coordinator probe's absolute deadline covers endpoint parsing, deadline-aware stub acquisition, concrete stub cast,
  and `HandleEvent`; provenance distinguishes a dispatched peer application error from a neutral local error. Any
  attributed response or application-level error resets that sample's full absence window. Only attributed
  deadline/unavailable outcomes accumulate as unreachable. Once every sample is unreachable, an exact membership reread
  must still contain no old
  committed address and at least one READY generation before the Controller bootstraps those READY generations through
  the existing empty-topology `BuildBootstrap` and topology CAS path. A returned old membership, absent READY
  generation, changed owner, read failure, or CAS conflict preserves the old topology. All except read failure discard
  stale sample progress; read failure instead retains it and pauses absence time. This includes a genuine sole-member
  stale topology. This fixed-five check is a bounded recovery heuristic, not strict fencing. A partitioned or unsampled
  old Worker can remain alive while replacement Workers form a temporarily independent cluster; this is an explicitly
  accepted risk of the bounded heuristic. When an old Worker reconnects and publishes the replacement authority, the
  existing local-member-missing path kills and restarts it so it can rejoin the authoritative ring. Before replacement
  topology CAS, rollback can remove the heuristic. After authority is replaced, binary rollback alone is unsafe;
  operators must use a controlled stop and topology recovery. The peer RPC reads the cached control-backend observation and
  never synchronously queries ETCD inside the bounded liveness probe. A reachable peer with temporarily unavailable
  backend evidence therefore returns a successful `ready=false` response, so transport reachability remains
  distinguishable from authoritative topology evidence. Its protobuf carries the 16-byte binary member identity as
  `bytes`, so BRPC never rejects non-UTF-8 identities. The `string`-to-`bytes` correction preserves protobuf wire type
  and lets upgraded readers consume successfully serialized legacy responses, but a legacy reader cannot consume every
  binary response from an upgraded Worker. Deploy or roll back this behavior cluster-wide; an ETCD outage during a
  mixed-version rolling upgrade is outside this contract.
  Coordinator-mode peer-RPC failure summaries remain a separate fast confirmation path. A reporter is eligible only
  while its membership/topology lifecycle pair is `READY`/`ACTIVE` or `EXITING`/`LEAVING`, and the lifecycle captured
  when the report arrived must still match when the Coordinator counts it. This lets live ScaleIn sources report an
  unreachable `ACTIVE` migration target without making old serving evidence valid after exit. The same summary can
  remove a `JOINING` target only from the currently active ScaleOut batch through the existing ScaleOut replan; it never
  converts that target to `FAILED`. Reporter and target incarnation checks, self-report rejection, and the existing
  quorum safety floor remain mandatory. Failure votes no longer expire on a time window: they are removed only by the
  reporter's empty-summary retraction, membership/incarnation change, or topology generation change, so a retained vote
  never isolates a live Worker without the direct-probe gate confirming it. Pruning by a membership view compares the
  view's table revision with each reporter's accepted renewal revision: a view older than a reporter's renewal can
  neither delete that reporter's version baseline nor drop its votes, so candidacy stays continuous until a newer view
  recomputes. For clusters larger than two Workers, the
  configured threshold is
  capped by the reporters that remain lifecycle-eligible after excluding the target, but never below two reporters.
  This allows two simultaneous failures in a four-Worker cluster to be confirmed by both survivors without admitting a
  single-reporter isolation. `PRE_LEAVING` members cannot report, but remain in the ScaleIn quorum
  population so partial batch progress cannot lower the isolation threshold. Coordinator bookkeeping maintains both
  target-to-reporter evidence and a reporter-to-target reverse index; a new summary clears only that reporter's prior
  targets rather than scanning the whole cluster failure table. Incarnation pruning updates both indexes.
  Summary candidates are direct-probed in address order with a rotating cursor and at most 128 targets per reconcile,
  bounding bthread/RPC fanout while allowing every continuously eligible target to make progress. One candidate sweep
  reuses its snapshot across bounded pages, avoiding repeated full evidence scans; any newly drained event or reconcile
  error invalidates that snapshot before more probes are admitted. Active candidates are re-probed no faster than every
  750 ms, still require two unreachable results, and retain the 250 ms per-probe deadline; any reachable result resets
  the consecutive-unreachable streak, so a retained vote can never confirm isolation of a Worker that answers probes.
  A reachable probe answer — including an explicit server application error from the deliberately invalid probe event
  (`SERVER_APP_ERROR`) — also lengthens that target's next-probe delay exponentially (750 ms doubling, 60 s cap) while
  any unreachable result resets both streak and backoff. The Host tracks a per-target evidence version that advances
  only when a NEW reporter votes; a version advance re-arms the backoff immediately, so a fresh accusation never waits
  out the reachable cap. In the two-Worker mutual-accusation state, committing a single confirmed-unreachable side
  additionally requires the other ACTIVE candidate to have answered reachable in the same probe round; otherwise the
  confirmation is preserved and the peer's backoff is cleared so the next round probes both sides. Late failure
  observations are validated inside the recording critical section against the latest published snapshot and are
  serialized with the publication path's removal cleanup on the same mutex, so an in-flight RPC completing after member
  removal cannot recreate discarded evidence. Summary heartbeats carry a monotonic version per reporter: empty
  summaries also record the version baseline, a lower version within the same membership incarnation is rejected, and
  a heartbeat from an incarnation older than the newest one already applied for that address is rejected outright.
  Worker-side reporter qualification accumulates evidence across sparse gaps: the failure count and
  first-failure epoch are never reset by silence, qualification needs count >= 3 with a span covering
  the fixed window (`node_timeout_s/2`), qualification itself rolls the accumulation window and advances a
  monotonic per-target evidence generation (a delivered keepalive acknowledgement no longer resets anything)
  while the `reported` state stays sticky (every later keepalive keeps re-asserting
  the target), and entries have no time-based expiry — only a successful peer RPC or a membership
  change removes them. The record path and the keepalive summary read path share one locked
  qualification helper: a batch matured only by keepalive time re-qualifies even an already
  reported entry, and the fresh generation rides the summary that read is building (no extra wake).
  The evidence generation travels in the keepalive (index-aligned with the reported targets; absent or zero
  from older Workers), and the Coordinator records the accepted generation per reporter-to-target pair: the
  aggregate evidence version advances on a new reporter OR a generation advance, so a repeated accusation
  wave from the same reporter re-arms a backed-off probe while a sticky re-assertion does not. Keepalive
  processing binds the summary to the membership value the store renewal actually accepted: the store returns
  the renewed value and modification revision under its own lock, so a paused handler from a replaced
  incarnation can neither overwrite nor retract the replacement's votes. The summary fence is the pair
  (`membershipModRevision`, `summaryVersion`): an older revision is rejected outright, the same revision
  compares versions, and a newer revision rebases; the first empty summary still records the baseline. The
  evidence-version table is pruned whenever target evidence dies (retraction, incarnation prune, cluster
  cleanup) and advances through a cluster-scoped monotonic sequence that deletions never reset; the provider
  is consulted only for the current candidates. Peer-failure evidence is bound to the target member identity
  captured before each metadata RPC: the engine compares the initiated identity with the current member inside
  the recording critical section, entries remember their member id, success clearing and publication cleanup
  are identity-scoped (an old incarnation's late success cannot clear a new incarnation's failures, and cleanup
  passes the old id so only matching entries are removed), and an address reused by a new incarnation starts a
  fresh evidence lineage. Delete-path metadata observations consume an attempt slot written only by real RPCs:
  a request-budget refusal observes nothing, and a terminal local deadline after answered RPCs observes the
  real transport successes instead of a synthetic peer failure.
  Coordinator collective probe progress is additionally bound to the current nonzero Raft leader term; loss of control
  authority or a term change discards accumulated samples before any further probe or replacement attempt. Each
  Coordinator-to-Worker control probe and the final collective replacement commit use that expected term under the
  shared leader-operation fence, so Leader stop or term replacement cannot authorize evidence accumulated by an older
  term. Election-free singleton mode uses one stable process-lifetime control epoch. Ordinary Controller Store mutations
  remain outside this narrow collective-recovery fence.
  BRPC stub acquisition and channel establishment share this low-frequency probe's absolute deadline;
  default business-RPC stub lookup semantics remain unchanged. After classifier confirmation, the owned successor runs
  one complete bounded direct probe (`failureProbeTimeout`). The probe returns one structured result per target with
  the optional observation, actual completion outcome, and elapsed time. Any correctly attributed direct response
  (including `ready=false` or stale evidence) resets the absence window. A target without a valid direct response is
  exact-read from authoritative membership before the existing Failure plan can start: membership presence resets the
  absence window, absence remains eligible, and read failure pauses the absence budget and aborts that reconcile tick.
  There is no second full probe wait gated on probe-start `missingMs` versus
  `nodeDeadTimeout + failureProbeTimeout`. Backend-unreadable intervals observed while reading either topology or
  membership do not consume the continuous-absence budget. In centralized Coordinator mode,
  `TopologyFailureClassifier` instead promotes a member only after it has remained absent from consecutive exact
  membership reads for `node_dead_timeout_s`; presence clears the window and Store read failures pause it. Collective
  stale-topology recovery additionally uses the bounded validation-only Coordinator-to-Worker watch-transport probe
  described above.
- Both backends use independent fixed three-second ScaleOut and ScaleIn collection windows beginning at the first
  eligible member; later arrivals do not extend either deadline. A window is cleared when its current candidate cohort
  becomes empty, and a later candidate starts a new full window. An empty cluster admits the collected bootstrap members
  directly without migration. An initialized Coordinator keeps ordinary `READY`/`EXITING` facts
  membership-only while collecting, then commits one `JOINING` ScaleOut or `LEAVING` ScaleIn batch without persisting
  intermediate `INITIAL`/`PRE_LEAVING` topology states. Non-Coordinator modes retain those intermediate states. The two
  collection deadlines age concurrently, including while another batch is active, but ordinary candidates never
  preempt that batch. When both cohorts exist, ScaleOut keeps priority so a replacement Worker reaches
  `JOINING`/`ACTIVE` before old owners enter ScaleIn; an already-expired ScaleIn collection starts immediately after
  ScaleOut finalizes. Each commit exact-rereads membership and uses the latest still-valid cohort. Expired deadlines do
  not wake-spin while a batch is active, and CAS conflicts retain their original deadlines. Failure remains higher
  priority.
- Repeated expected backend-access failures while already in `CONTROL_DEGRADED` still refresh the diagnostic
  `lastError`, but the warning log is sampled. State transitions and unexpected runtime failures remain unsampled.
- Topology observability is carried by structured `CLUSTER_*` logs on the low-frequency control path: watch events and
  queue overflow/coalescing, membership observations with bounded samples and digests, member join/leave/failure
  transitions, batch start/deadline/finalization, task notify/callback/progress, and Worker/Observer snapshot
  publication. Member samples print all members up to the current operational bound of 32 and mark larger future
  topologies as truncated. Task lifecycle logs carry `stage`/`stage_event`, executor/source/target/failed identities,
  and the exact closed `hash_ranges`. Correlate cross-thread work by batch epoch, task prefix, and business-operation
  prefix rather than assuming one trace spans the Controller and callback threads.

  | Keyword | Main source | Trigger and useful fields |
  | --- | --- | --- |
  | `CLUSTER_WATCH` | Controller/Worker loops | watch registration, resync, or fatal watch exits; includes role/scope/status. |
  | `CLUSTER_WATCH_EVENT` | Controller/Worker watch callbacks | topology, membership, task, or notify watch ingress; includes action/revision/key. |
  | `CLUSTER_WATCH_QUEUE` | `CoordinationEventDispatcher` | queued event overflow/coalescing and reset doorbells; includes event counters and depth. |
  | `CLUSTER_MEMBERSHIP` | Controller membership reconciliation | membership read failures or per-cycle membership summary; includes version and member counts. |
  | `CLUSTER_MEMBERSHIP_OBSERVED` | Controller membership reconciliation | changed membership digest/sample after membership watch dirties state. |
  | `Membership mutation lock timed out` | Worker | short local lock wait timed out; includes waiter, owner, phase, and timing from a non-blocking atomic snapshot. |
  | `CLUSTER_MEMBERSHIP_MUTATION` | Worker | slow short local hold; includes owner, final phase, and held time. |
  | `CLUSTER_MEMBER_TRANSITION` | Controller planner | member state changes such as INITIAL/JOINING/LEAVING/FAILED. |
  | `CLUSTER_FAILURE_DETECT` | Failure classifier/controller | endpoint or membership failures promoted to topology change candidates; Witness probe decisions carry `probe_id`. |
  | `CLUSTER_WORKER_PROBE` | Worker/Coordinator probe delivery | end-to-end Witness event, queue, peer probe, report, and ingress stages correlated by `probe_id`. |
  | `CLUSTER_CHANGE_BATCH` | Controller batch commit path | batch start, deadline expiration, finalization, and preemption; includes batch type/epoch/version. |
  | `CLUSTER_MEMBER_JOIN_SUMMARY` | Controller scale-out commit | summarized joining members admitted into a scale-out batch. |
  | `CLUSTER_MEMBER_LEAVE_SUMMARY` | Controller scale-in/failure commit | summarized leaving or failed members in a removal batch. |
  | `CLUSTER_CHANGE` | Controller decisions | scale-in wait, completion, abort, or no-op decisions with version and batch context. |
  | `CLUSTER_RECONCILE` | Controller serialized loop | successful reconciliation after queued events or commits; includes elapsed time and queue counters. |
  | `CLUSTER_DEGRADED` | Worker Engine | business-admission level and reason transitions during backend loss and recovery. |
  | `CLUSTER_RING` | Controller/Worker/Observer topology publication | newly committed or locally published version, membership counts, and per-member `committed_ring`/`prospective_ring` ranges. |
  | `CLUSTER_TASK` | Materializer/executor | task materialization, notify, stage start/finish/failure, exact participants/ranges, cleanup, and progress outcomes. |
  | `CLUSTER_TASK action=progress_latency` | Executor progress path | slow (`>20ms`) fence revalidation or progress-CAS round trips; includes stage and `elapsed_ms` for startup-time diagnosis. |

  Membership mutation diagnostics acquire neither the mutation lock nor a separate diagnostic mutex. `owner=changing`
  means every bounded snapshot read overlapped an owner transition; the reader does not retry beyond its fixed budget.
- Foreground routing uses `PlacementFacade` and one immutable snapshot per single-key or batch decision. Batch-level
  failures leave the output unchanged; one item vector returns each per-key status beside its decision so successful
  results from the same snapshot survive without an extra aligned-vector allocation. Routing never performs backend IO
  or exposes protobuf/raw token ranges to business code.
  `TopologySnapshotState` uses a publication
  generation
  plus a thread-local weak cache so unchanged reads avoid repeatedly loading the atomically published shared pointer
  without retaining old 10K-member snapshots on long-lived request threads. During an ordinary batch, the Snapshot
  also derives the post-commit owner ring. A ScaleOut transfer range waits while the committed source still owns or is
  migrating that key. Metadata absence alone is not completion evidence: after a successful callback and progress CAS,
  the Executor publishes immutable process-local completion ranges scoped by ScaleOut batch epoch. A key redirects only
  when its token is covered by that evidence; publication leaves the epoch by atomically clearing the evidence. A
  ScaleIn source whose committed owner is LEAVING: `EvaluateRedirectInSnapshot` redirects to the batch-final ring
  owner (or serves locally when already that owner). Create traffic routes to the committed owner first
  (`GetWorkerMasterApi` / `GroupIndexedOwners`), and the master availability refinement
  (`ApplyMetadataAvailability`) serves keys the member actually holds, so NX and overwrite semantics (including
  cache invalidation) execute at the authoritative holder; only missing keys are redirected onward. The worker
  create chain follows every redirect hop with the redirect intent kept (explicit targets, hop-bounded, never
  re-resolved through the committed route), so a stale responder's committed-owner fallback is re-evaluated by
  the fresher owner instead of being trusted as a final hop. Master
  metadata redirect capability is unconditional: the former `enable_redirect` global flag is removed, and the
  per-request `redirect` caller-intent field plus topology state are the only gates. Migration
  RPC fence validation may wait through a bthread-aware condition variable only for the process-local Snapshot to catch
  up within the existing request deadline; it never synchronously reads the backend. A newer Snapshot in the same
  active batch remains valid after epoch/type/participant revalidation.
  ScaleIn metadata/task revalidation admits an already-selected target while it remains `ACTIVE` or `PRE_LEAVING`;
  source/target generations, batch epoch, topology version, a distinct source/target generation, and a `LEAVING`
  source remain fenced. New migration, redirect, rebalance, recovery, and primary target selection still excludes
  `PRE_LEAVING`.
- Business migration/recovery is invoked through one opaque task callback. `IKeyFilter` keeps token representation
  internal, while callbacks receive stable operation identity, deadline, and cooperative cancellation.
  `TopologyTaskExecutor` owns one mutex-protected state record per business operation; retry timing, attempt count,
  cancellation, progress-only retry, and ScaleIn stage facts cannot diverge across parallel maps. Sparse reverse indexes
  retain only operation IDs needed to scan scheduled retries without walking the full operation table and to determine
  when one source/batch metadata gate becomes ready.
- Scale-in execution is metadata-first. The first callback migrates source metadata and writes one metadata-done marker
  per task under the source/batch gate; only after all expected source markers exist does the executor re-enter the task
  to drain Worker-local data and prepare cleanup. The exiting master accepts fresh creates inserted before the
  one-shot metadata scan; a create whose route was evaluated before the batch reached the node and whose insert lands
  after the scan is a known residual (a dedicated follow-up adds a bounded barrier; the former fixed 20ms quiesce was
  removed from this change as an unbounded probability reduction). The worker create chain follows explicit redirect
  targets (the intent is kept, the hop budget is bounded and an unreachable chain answers `K_TRY_AGAIN`), while
  `UpdateMeta` on a missing record answers `K_NOT_FOUND` so the publish layer re-creates on the final-ring owner.
  Multi-hop loops terminate on the master side: a genuinely-new key whose batch-final ring home is the receiving member
  is created locally (`PlacementFacade::IsLocalBatchFinalOwner` gates `CreateMeta`/`CreateMultiMeta`), so a ScaleOut
  new-key redirect cannot bounce between the old owner and the committed-owner fallback. Because creates route to the
  committed owner first, `Set(NX)` and plain overwrite SET execute at the member holding the authoritative record
  (`CheckExistenceOpt` / `OverwriteBinaryMeta` with cache invalidation), and only missing keys reach the batch-final
  owner. An empty redirect-evaluation set (all keys locally final) skips the batch redirect check. `CreateMultiMeta`
  requests carry the redirect intent from the first hop, including the same-node partition (kept keys re-dispatch with
  `redirect=true` so the master re-evaluates ownership; a key migrated in between returns as redirect info and joins the
  bounded re-dispatch); a redirect answer aborts the whole sub-request by contract, so the dispatch layer re-partitions
  and re-dispatches that sub-request instead of recording unexecuted keys as successful. A chain that ends mid-flight
  (hop exhaustion, RPC failure) keeps keys already confirmed by completed sub-requests, so the attempt loop replays only
  unconfirmed keys and never re-sends a committed create. Retry requests map each pending position back to its original
  publish index, so per-key device blob sizes stay aligned with their key. Restart-recovery pushes route through the
  sender-side surviving-owner reroute (follow-up PR); stale pushes to an exiting owner remain a residual.
  Scale-in cleanup preparation only materializes the task scope. The
  final no-IO authorization runs under the same Snapshot publication lock used by topology installation; the bounded
  idempotent cleanup effect runs on the existing callback pool after releasing that lock and retains the original attempt
  deadline/cancellation. A stale fence therefore has no destructive effect. Authorization establishes that the old task
  was legal before a later Snapshot publication; Apply may finish afterward, remains idempotent under the preserved
  LEAVING/FAILED member fact, and must complete before ScaleIn progress allows final member removal. Worker callbacks
  install their remaining budget in the repository `ApiDeadline`; metadata-removal batches cap their thread-local RPC
  budget by that remaining deadline instead of restarting the default RPC timeout for every batch. Operationally,
  `CLUSTER_SCALE_IN action=metadata_done checkpoint_scope=task` describes one persisted task marker; `source_gate`
  distinguishes waiting from all-metadata-ready. Data drain is source-Worker scoped, so `target_role=trigger` marks the
  shared participant-scope `target` as the per-task trigger instead of implying that one target owns the whole drain.
- `WorkerOCServer` owns the `TopologyEngine` composition root, a fixed three-thread witness-probe pool with a bounded
  FIFO event queue and in-flight count, plus the Store/Proxy and callback resources borrowed by the Engine.
  Every Worker also owns its local metadata services at `worker_address`; `MetadataRouteResolver` and
  `MetadataRedirectHelper` resolve all owners and redirects from `PlacementFacade`, with no fixed-master fallback.
  `ConstructTopologyRuntime` sets classifier `nodeDeadTimeout` to
  `max(0, FLAGS_node_dead_timeout_s - FLAGS_node_timeout_s)` so confirmed failure tracks wall-clock
  `node_dead_timeout_s` after lease expiry (`node_timeout_s`), not a second full `node_timeout_s`. Its independent
  Coordinator-ready startup timeout uses the full `FLAGS_node_dead_timeout_s`; the Builder default is 10 seconds for
  non-production composition. A zero classifier budget confirms on the first successful membership-absence observation.
  Shutdown drains business RPC ingress, stops accepting
  probe events, clears pending probes, shuts down Engine ingress, waits for in-flight probe/report work, and only then
  destroys the joined probe pool. In ETCD mode Engine closes the shared watch and keepalive event sources once, drains
  Worker execution, stops the externally-fed Controller/Janitor, and fully shuts down the Store once. Coordinator mode
  unbinds ingress and preserves role-specific event-source shutdown. A deadline failure preserves Engine, probe pool,
  and every borrowed dependency for retry. Engine Start is one-shot;
  component destructors safely stop and join as a final fallback and never call `std::terminate`, detach a live thread,
  or kill the process. The process manager owns the outer hard termination bound.
- Coordinator exposes `GetClusterRawSnapshot` as a cold, read-only diagnostic RPC. The handler validates a logical
  cluster name, applies the same per-cluster Leader/recovery admission as ordinary RPCs, reads the exact topology key and
  membership prefix through the existing `CoordinatorStore::Range`, and returns only raw KV facts. It never decodes
  topology, derives health/ranges/routes, retries, or mutates state. Those operations belong to the dscli-local
  `client/cluster_query` layer.

## Persistence And Recovery

- Keyspace supports an optional cluster scope. A non-empty validated name uses
  `/datasystem/{cluster_name}/...`; an empty name uses `/datasystem/...` without an empty path segment. Multi-cluster
  deployments sharing one backend must use non-empty distinct names. Registered cluster paths are topology,
  tasks/migrate, tasks/delete, notify, probe, cluster membership, UB health, ScaleIn metadata-done markers, and control.
  Coordinator Service
  parses the physical start key and validates exact/prefix range boundaries before response-header admission or Store
  access, so unknown, malformed, or cross-keyspace requests have no recovery or Store side effect. Each probe PUT is a
  non-authoritative, overwriteable single-target event under `root/probe/<witness_address>`. Normal watch delivery handles
  each revision independently. The protocol does not require historical event recovery; Coordinator rewatch may redeliver
  the key's latest value as a duplicate event, which epoch/member/round fencing safely tolerates. Multiple witnesses provide
  best-effort redundancy, so probe delivery lowers but does not eliminate false-failure probability.
- `TopologyKeyHelper` is the only topology keyspace builder. It owns logical tables, the legacy-compatible ETCD
  membership prefix, and allocation-free physical watch-key classification across Coordinator and ETCD layouts.
  `EtcdStore::CreateTableWithExactPrefix`
  registers these paths without legacy `FLAGS_cluster_name` prefix rewriting. `TopologyEngine::Builder` owns
  registration for the shared ETCD Store; the Worker obtains the UB health table from the Engine-owned helper and
  registers that exact sidecar prefix. The eviction rollout store uses `TopologyKeyHelper::RolloutTable()` for the
  same empty- and named-cluster physical paths. `TopologyEngine` maps classified key kinds to Worker/Controller delivery
  policy.
- There is no persisted Worker-local topology authority. ETCD restart recovery reads the latest legal topology and
  reconstructs deterministic work. The in-memory Coordinator backend recovers only the latest topology from Workers;
  task/notify records are treated as absent and regenerated. Candidate arbitration is cluster-scoped and resource
  bounded. Each Coordinator Leader round snapshots `node_dead_timeout_s` into one fixed monotonic hard deadline; valid
  Store authority remains first priority, while unresolved missing reporters/evidence/payload, conflict, invalid or
  unavailable Store state, and failed installation converge to `READY` without replacing topology at that deadline.
  Discovery activity cannot slide the round deadline, and the current implementation does not vote among conflicting
  deadline candidates. If all memberships briefly disappear without a Coordinator restart, a later returning member
  reuses a legal topology already present in the current process Store as the local authority; Worker evidence cannot
  overwrite or block it.
- Coordinator-mode Worker startup opens recovery reporting before membership keepalive initialization. Once membership
  is ensured, the reporter can submit the current candidate or `NO_SNAPSHOT` while the Engine waits for that cluster's
  Coordinator admission to leave `RECOVERING`. Topology read, Watch registration, executor startup, state-thread startup,
  and Worker readiness continue only after the cluster is serving. This wait owns an absolute startup deadline equal to
  the independent Coordinator-ready timeout plus one topology-read RPC allowance; a transient recovering read no longer
  rolls back the Worker startup.
- Worker startup calls membership keepalive initialization, then its external Controller ranges membership at revision
  `R` and accepts an exact topology only when its modification revision is no newer than `R`. A concurrent newer
  topology causes a bounded retry. Unified topology/membership watches start from `R + 1`; a Worker exact-read
  `K_NOT_FOUND` or `K_NOT_READY` changes only its local-notify target to `WATCH_FROM_NOW`, preserving the historical
  startup wait behavior without weakening the Controller baseline. Before watch registration succeeds, the external
  Controller does not reconcile the baseline; Engine submits RESET after registration to exact-resync the read-watch
  window before enabling control decisions. Revision-bearing `GetAll` does not fall back to an ordinary read: a backend
  without a consistent snapshot revision returns `K_NOT_SUPPORTED`.
- UB health is a non-authoritative membership sidecar rather than topology state. Each URMA-enabled Worker periodically
  publishes one self-only summary under `/datasystem/ub_health/<worker_address>` or
  `/datasystem/<cluster_name>/ub_health/<worker_address>` using the active membership lease/TTL and consumes the bounded
  O(N) snapshot into `PeerUbAdmission`. Coordinator validates canonical addresses, allows same-table ranges, rejects
  collection-root mutations and cross-table ranges, and applies ordinary per-cluster recovery admission. Workers with
  URMA disabled do not start the lease-sidecar sync loop.
  `UbHealthKey` validates addresses independently of membership key semantics. Workers use Range polling for UB health;
  their Coordinator and unified-ETCD watch plans do not include the UB health table.
  Missing leased records clear global quarantine, malformed live records preserve the last accepted quarantine, and
  neither path erases process-local failure evidence. Topology membership and Failure
  planning remain the only authoritative ownership inputs.
  `PeerUbAdmission` emits an INFO `UB_HEALTH_SUMMARY action=global_summary_applied` record only after a summary snapshot
  passes membership/incarnation/epoch fencing and changes the operator-relevant admission view: incarnation, writable,
  reason, or last status. Publisher probe progress that changes only state, epoch, or backoff fields does not emit
  another INFO record. The record identifies the receiving Worker, target Worker, printable UUID prefix, epoch, writable
  state, failure fields, and one of
  `quarantine_applied`, `quarantine_updated`, `recovery_applied`, `incarnation_replaced`, or `summary_removed`.
  Identical or admission-equivalent periodic snapshots do not repeat the INFO record; their aggregate accepted/rejected
  counts are VLOG(1).
  Operators can confirm propagation on each receiving Worker with
  `grep 'UB_HEALTH_SUMMARY action=global_summary_applied.*target=<worker-address>' kvcache.INFO*.log*`.
  `recovery_applied` means the accepted global summary changed from non-writable to writable; local admission may still
  be `PROBING` and blocking data-plane access. Only `UB admission marked peer AVAILABLE` confirms that the local recovery
  probe committed `AVAILABLE`. The wire format intentionally folds `REMOTE_UNAVAILABLE_ERROR9` into
  `PORT_UNAVAILABLE_ERROR4`, so a receiver-side `reason_code` confirms hard-quarantine propagation but cannot distinguish
  error 9 from error 4; use the recovering Worker's `previousFailureClass` field for that distinction.
  A successful recovery probe that commits a hard-isolated peer from error 4 or error 9 back to local admission
  `AVAILABLE` emits `UB admission marked peer AVAILABLE` after releasing the admission mutex. SUSPECT/startup
  verification, rejected probes, stale tokens, and global-health-denied probes do not emit this recovery marker.
  Worker-to-Worker remote GET providers check the requester's UB write-target admission before both single-object and
  aggregate writeback. After authentication, network single-object and Batch requests make that decision before
  connection validation; Batch also decides before process-level URMA send-lane acquisition. Admission rejection pins
  the whole request to TCP when fallback is enabled, so synchronous single-object requests return the object through
  the RPC payload; with fallback disabled they return `K_URMA_WORKER_UNAVAILABLE`. The send-time checks remain as a race
  fence, and admission rejection does not issue an URMA write, fabricate a provider-side failure observation, or emit
  one `GatherWrite failed` ERROR per aggregate subgroup.
  - The Bazel `cluster_topology` target depends on the lightweight
    `//src/datasystem/common/object_cache:ub_health` target. Keep this boundary free of the full `common_object_cache`
    dependency so the coordinator does not inherit shared-memory and data-plane link requirements.
- Coordinator uses the same keepalive-init-then-single-reload-before-watch call order. Its watch descriptor revision
  remains zero because `WatchRange` ignores the field and returns `initial_kvs` plus a RESET doorbell.
  `K_NOT_FOUND` allows bootstrap waiting. Coordinator readiness waiting retries `K_NOT_READY` and
  `IsRetryableRpcError` failures with bounded backoff and cancellation; each read is capped by the remaining startup
  deadline. Other reload errors fail before any `WatchRange` call. A successful reload
  synchronously publishes the Snapshot before watches are registered.
- A Coordinator-mode Worker whose restart-fact exact read returns `K_NOT_READY` during initial Coordinator recovery is
  provisionally initialized as a fresh start so membership and recovery reporting can bootstrap. Simultaneous
  Coordinator recovery and restart of that same Worker is an explicit Phase 3 limitation; the initial version assumes
  surviving Workers reconnect and report topology rather than guaranteeing this combined-failure case.
- A real restarted Worker remains `RESTARTING`/`RECOVERING` while Object Cache reconciliation is enabled. The Worker
  binary and dscli defaults leave this global-reference reconciliation disabled for pure KVClient deployments, while
  Kubernetes Helm defaults explicitly enable it for backward compatibility. An ObjectClient deployment using global
  references must enable it explicitly. With reconciliation enabled, the Worker publishes
  `READY` only from reconciliation completion or the explicit give-up terminal path; reconciliation completion counts
  distinct source addresses that have succeeded for the current membership timestamp, commits the membership
  transition before publishing process health, and propagates synchronous master-to-Worker delivery failures so the
  same restart generation remains retryable. Fresh starts and configurations without that reconciliation requirement
  retain the direct startup transition.
- Unified-ETCD recovery reuses the normal exact topology reload. The membership lease recreates its key before
  `IsKeepAliveTimeout()` becomes false. A transient recovery ordering where another Controller still sees the key absent
  is covered by the same direct Worker liveness check; it cannot remove a responding member from topology.
- Graceful scale-in rejects client writes and RPC health checks at exit intent/`PRE_LEAVING`, while incoming migration
  admission stays open. The admitted ScaleIn callback closes incoming migration admission and drains in-flight requests
  before selecting local data. EXITING publication and authoritative topology
  removal share one bounded deadline: lock acquisition, the backend write, retry sleep, and topology polling consume the
  same remaining budget. A failed publication is retried, but the first successful publication stops repeated writes;
  the backend's terminal EXITING latch republishes that intent if later lease or Leader recovery occurs.
  A restarted Worker that observes its own authoritative state as `LEAVING` first claims the process-local exit fence,
  then restores the same local drain lifecycle and asynchronously republishes EXITING with bounded per-attempt RPC time
  and capped exponential retry backoff with per-Worker jitter. A helper-thread creation failure therefore remains
  fail-closed, the startup exact-snapshot pass propagates a persistent failure, and a later snapshot retries only the
  missing helper. Snapshot processing never waits for that RPC; local topology removal is a terminal publisher
  cancellation, so an older concurrent `LEAVING` callback cannot re-arm it, and wakes process shutdown exactly once. The
  Engine-RUNNING transition wakes an initial publication that raced synchronous startup Snapshot delivery, rather than
  letting that lifecycle race consume a normal backend-failure backoff interval. The
  recovered publisher has no independent give-up deadline: stopping retries before authoritative removal would leave the
  member permanently `LEAVING`; process shutdown remains its other terminal condition.
  After lease
  recreation publishes the local ACTIVE member as `RECOVERING`, only that Worker's ETCD Controller requests restoration
  to `READY`. `TopologyEngine` accepts the request only while RUNNING and after this process has already completed a
  successful admission/reconciliation READY publication. The Controller then forces an exact membership resync before
  making further control decisions; it never edits its fact cache optimistically. A not-yet-admitted local Worker does
  not block failure confirmation or unrelated topology batches. Recovery READY writes use a bounded background retry
  budget, the Engine gate is atomic, and no Engine lock is held across membership RPCs; backend mutation serialization
  and the monotonic EXITING intent own final write ordering.
  The query projector remains a truthful projection: an observed ACTIVE + RECOVERING member is reported as RECOVERING
  until this backend transition succeeds.
- Coordinator watches bind both `CoordinatorId` and `watch_id`. Watch registration uses a client registration ID so an
  ambiguous WatchRange result retries idempotently. Initial/recreated membership invalidates both Worker and Controller
  role plans using O(1) RESET doorbells; lease threads never wait for watch-registration RPCs.
- For every cluster-scoped request, a known follower returns `NOT_LEADER` without reading recovery state. A Leader,
  including a standalone no-election Coordinator, reads that cluster's published RPC admission state once through
  `TopologyRecoveryManager::GetRpcAdmissionState`: `READY` maps to `SERVING`, while
  `RECOVERING`, `INSTALLING`, and `BLOCKED` map to `RECOVERING`. Only membership `KeepAlive`,
  `EnsureLeaderMembership`, and topology recovery-candidate reporting are recovery-control RPCs. Ordinary `Put`,
  including membership `Put`, has no Store/reservation side effect while `RECOVERING`. An unseen cluster stays
  `RECOVERING` through the initial recovery window. In standalone mode only, it becomes `READY` after the fixed hard
  deadline so a missing membership prefix retains its legacy empty result; later membership activity creates a context
  and restores the recovery gate. Election rounds keep unseen clusters fail-closed after the deadline. The RPC view is
  a recovery-owned projection guarded by a bthread read-write lock, so concurrent brpc readers do not take the recovery
  lifecycle mutex or serialize with each other; `GetState` retains strict internal semantics for Control Host lifecycle.
- An ETCD canceled watch, including compaction cancellation, exits the producer and enters the existing whole-stream
  `WatchRun` recovery path. A RESET first makes both serialized consumers rebuild or retain last-good state; active
  compensation then reads current state, emits value-bearing fake PUT/DELETE events, advances every unified target
  revision, and rebuilds the stream as one unit rather than recreating an individual watcher. Passive compensation uses
  the same event path, with the abnormal retry interval selected after a failed compensation attempt.
- Task cleanup first CASes the exact task value to a repository-internal, versioned deletion tombstone, then performs
  physical deletion. Every cleanup attempt, including one that observes an old tombstone, must win the CAS to the next
  tombstone version, so Janitors holding the same observed token cannot both delete. The tombstone is invisible as a task
  and fences same-ID writes during that delete attempt. Because the frozen `ICoordinationBackend` has no compare-delete,
  this is deliberately not a cross-process transaction: an overlapping later cleanup may race derived-state
  rematerialization. Task/notify are non-authoritative and deterministic Controller reconciliation restores any such
  record; topology correctness never depends on Janitor success. The same pass removes stale ScaleIn metadata-done
  markers whose epoch is older than the active batch, or no newer than the final topology version when no batch is active.
- Confirmed Failure no longer restores Object Cache metadata from ETCD. The failure callback proceeds to fenced local
  object cleanup, while Stream Cache keeps its independent best-effort recovery path. Fast-restart recovery
  remains a separate workflow and are not changed by this failure-time policy.
- Failure task materialization groups owner-change ranges by failed member and sends the same complete scope to every
  `ACTIVE` member, including survivors that inherit none of those ranges. Each executor handles its own local copies;
  future metadata ownership does not restrict cache cleanup. Scopes retain the existing per-task range limit,
  deterministic task IDs, exact execution fences, and task/notify reconciliation. Object cleanup still checks the current
  master and object snapshot before deletion and retries failed metadata checks asynchronously; task completion records
  callback submission rather than completion of all asynchronous deletes. Stream metadata queries independently filter
  by the requesting master, so wider task scopes do not authorize recovery at a non-owner. `INITIAL`, `JOINING`,
  `PRE_LEAVING`, `LEAVING`, and `FAILED` members are not Failure task executors.
- Local Failure selection collects matching owned keys in a temporary deque while iterating the object table, then
  reserves the asynchronous request vector for the matched count and moves keys after releasing the table iterator's
  write lock. Queued requests no longer reserve space for the entire object table. Selection summaries report scanned
  and matched counts and elapsed time at most once every five seconds per process; each task still scans the table.
- Scale-out and scale-in callbacks use bounded retries. Exhausted scale-out removes the joining member so it can restart
  and re-enter as `INITIAL`; exhausted scale-in proceeds through external bounded termination and Failure handling.
  Callback window exhaustion advances the operation record's attempt count and re-arms its next-attempt deadline with
  bounded backoff rather than blindly resetting it through the due-operation preservation path; the operation stays
  pending so the controller's failure-confirmation / lease-expiry path can still finalize it.
  Object and stream callbacks treat per-item migration failures as retryable task failures, so a successful RPC status
  alone cannot advance the batch while selected metadata is still missing at the target. Object metadata success
  includes durable nested relationships and nested reference counts; target persistence failure keeps the source-side
  state authoritative for retry. A completed failed attempt also clears its source-side migrating marker after
  restoring source state, allowing the next bounded retry to serve the metadata from the source instead of reporting a
  stale moving state.
- Failure preempts an ordinary batch by fencing its old execution round, preserving `JOINING`/`LEAVING` facts, completing
  the Failure batch first, and replanning ordinary work from the latest topology. Business migration futures own the
  same cooperative cancellation state and absolute deadline as the outer callback. They recheck both before every
  destructive source-side metadata commit, so target acknowledgement cannot let a preempted old round continue deleting
  after its outer callback has returned.

## Key Entry Points

- Runtime: `src/datasystem/cluster/runtime/topology_engine.{h,cpp}`
- Controller composition: `src/datasystem/cluster/control/topology_controller_runtime.{h,cpp}`
- Control: `src/datasystem/cluster/control/topology_controller.{h,cpp}`
- Execution: `src/datasystem/cluster/executor/topology_task_executor.{h,cpp}`
- Persistence: `src/datasystem/cluster/repository/topology_repository.{h,cpp}`
- Routing: `src/datasystem/cluster/routing/placement_facade.{h,cpp}`
- Backend: `src/datasystem/cluster/coordination_backend/etcd_coordination_backend.{h,cpp}`
- Existing Coordinator transport: `src/datasystem/cluster/coordination_backend/ds_coordination_backend.{h,cpp}`
- Coordinator Store adapter: `src/datasystem/coordinator/coordinator_store_backend.{h,cpp}`
- Coordinator control host: `src/datasystem/coordinator/topology_control_host.{h,cpp}`
- Coordinator composition: `src/datasystem/coordinator/coordinator_service_impl.{h,cpp}`
- Worker composition: `src/datasystem/worker/data_worker.cpp`, `src/datasystem/worker/worker_oc_server.cpp`
- Worker metadata routing adapter: `src/datasystem/worker/metadata_route_resolver.{h,cpp}`
- Standalone observer (Coordinator conditional polling) consumer: `src/datasystem/client/router_client.cpp`
- Read-only operator query: `src/datasystem/client/cluster_query/*` and
  `src/datasystem/coordinator/coordinator_service_impl.cpp`

## Invariants And Risks

- Coordinator RPC state uses bthread-aware synchronization: service lifecycle and leader fences, recovery and
  Control Host state, Store/TTL/watch registry and dispatcher queues, and election/Raft lifecycle and configuration.
  Condition variables paired with those mutexes must also be bthread-aware. Registration may yield while scheduling
  a watch channel; contention must not consume the default bthread pool needed by Raft. Preserve the lock order leader fence -> membership/watch gate -> channel
  map -> channel -> dispatch group, and drain RPCs/recovery/watch tasks before destroying their locks.

- Do not reintroduce the deleted legacy topology module/schema, legacy ring keys, dual-read/write, fallback parsing, or
  local snapshot authority.
- Normal scale-out/scale-in must keep business traffic lossless. Data or metadata loss is accepted only after confirmed
  member Failure.
- The unified-ETCD traffic-preservation contract covers a topology-stable normal -> backend fault -> normal sequence.
  A Worker failure, scale operation, restart, active batch, or non-`ACTIVE` topology member during the backend fault is
  outside that contract: the Worker safely retains last-good routing and remains `CONTROL_DEGRADED`, but control-plane
  progress and automatic return to `NORMAL` are not guaranteed until the conflicting operation is resolved.
- The request-level zero-failure contract covers ordinary in-memory routing and RPC connection checks, including
  `NONE_L2_CACHE_EVICT` objects. Object Get never recovers metadata from ETCD, and L2 payload reads require
  authoritative object metadata from the metadata owner. A confirmed metadata miss does not trigger a raw key-only L2
  read; metadata-owner and route failures return their original error. When metadata exists but the selected data
  Worker is unavailable, the existing metadata-governed L2 fallback remains available for L2-backed write modes.
- Temporary endpoint observations stay process local. Only confirmed Failure enters the authoritative topology.
- Object metadata recovery has one active trigger: `NodeRestartEvent`. Surviving Workers report metadata owned by the
  restarted node through `RecoverMetadataOfRestartedWorkers`; confirmed Failure does not trigger metadata backfill.
- In Coordinator mode, membership TTL expiry creates a per-target, process-local witness probe round. For each selected
  witness, the Controller publishes one coordinator-ID-fenced single-target event under
  `root/probe/<witness_address>` through the existing watch channel. Each received PUT is admitted independently to a
  bounded FIFO queue; later target events do not cancel earlier events. Three fixed-concurrency loops probe targets with
  `GetClusterState` and report the target member identity, coordinator ID, probe round, and reachability with bounded
  best-effort attempts. One fresh reachable report from any invited witness gates `confirmedFailure` immediately before
  commit without rewriting membership or resetting the classifier's missing fact. Expired rounds without reachable
  evidence proceed through the existing Failure path; long Coordinator partitions remain protected only while successive
  rounds keep producing fresh reachable evidence. Probe delivery and reporting are not end-to-end guaranteed.
- Coordinator summary-driven active Failure commits exact-read the current membership collection together with its
  Store revision. Candidate and control-epoch revalidation precede a topology CAS that checks the same global revision
  atomically under the Store write lock. A membership replacement, expiry, or any other committed Store mutation in
  between preserves the old topology and retries reconciliation; keepalive renewal does not advance the Store revision.
- Worker startup selects the coordination backend once: a non-null `ICoordinatorDiscovery` selects Coordinator mode, while a null pointer selects ETCD. All Worker composition branches use that constructor-selected pointer instead of independently re-reading `coordinator_address`.
- At most one change type is active at a time; one batch may contain many members. Failure has highest priority and may
  preempt ordinary work. With no active batch, a READY ScaleOut candidate starts before pending ScaleIn candidates;
  ScaleIn then resumes after the replacement becomes `ACTIVE`. ScaleIn waits for an already-running ScaleOut batch, and
  an already-running ScaleIn batch is never preempted by a later ordinary ScaleOut candidate.
- Every Failure owner change must source from a member selected into that Failure batch, whose committed state becomes
  `FAILED`, and must target an `ACTIVE` member. Preserved `PRE_LEAVING`/`LEAVING` facts from preempted ordinary work
  must not become Failure task sources; `INITIAL`/`JOINING` crashes remain uncommitted-member cleanup.
- All callbacks must be deadline-aware, cooperatively cancellable, idempotent by operation ID, and safe under duplicate
  delivery. Process termination is supplied by Kubernetes or the process manager after bounded drain.
- Worker task notifications are derived, idempotent records. `TaskNotifyPb` carries the authoritative active-batch fence,
  exact task IDs, and Coordinator-mode restart timestamps. A notification observed after its active batch finalizes, or
  while a different batch is authoritative, is a stale no-op rather than a runtime failure. Restart effects execute
  after active tasks have been admitted, submit one pending generation batch to the Executor-owned callback pool,
  deduplicate successful timestamps in Worker memory, and retry failures from the next periodic exact own-notify read.
  The Worker Object Cache and metadata master each scan their local object/metadata table once per batch rather than once
  per restarted member. Accepted restart batches participate in the same shutdown drain as task callbacks. A slow
  restart cleanup therefore cannot consume the active batch's admission deadline.
- One derived generation owns one canonical restart-only notify suffix. Materialization encodes that shared map once,
  encodes each recipient's active-batch/task prefix independently, and appends the suffix before exact-byte CAS. This
  preserves canonical `TaskNotifyPb` bytes while avoiding repeated protobuf-map construction for every recipient; schema
  and parity tests fence the field-order assumption.
- The backend-neutral Janitor physically removes stale notify keys through a dedicated, versioned byte-matched
  tombstone. A concurrent rematerialization sees `K_TRY_AGAIN` while that tombstone remains; any later physical-delete
  race is healed by normal deterministic notify reconciliation. Legacy empty notify values are also cleanup candidates,
  so they cannot consume the scan prefix forever. Per-table rotating cursors ensure an undeletable sorted prefix cannot
  permanently starve later stale records; the current implementation still uses full-table `GetAll` before applying the
  bounded page and does not claim 10K-table scan efficiency.
- Background reconciliation must remain resource bounded and must always converge to a state that permits a later batch.
- Topology Engine watch-registration logs identify `start_mode` (`from_now` or `after_revision`) and
  `last_processed_revision` (`none` or the numeric revision).
- Coordinator-backed Worker topology watches set `skip_initial_kvs`; registration establishes the current revision
  boundary without materializing the snapshot. The post-registration `RESET` retains conditional topology/notify
  reconciliation, including rewatch gaps. Membership, notify, and probe watches retain their initial snapshots.
  The protobuf flag defaults to false, preserving existing callers and safe fallback to older Coordinators.
  Conditional reconciliation binds the cached revision to the snapshot's response CoordinatorId, not the proxy's
  latest observed identity. Equal revisions from a different Coordinator trigger a full read. Failed reads retain
  the old paired evidence for retry; topology and Watch values carry their exact source identity through publication.
  Same-version/same-digest publication updates changed authority evidence without replaying topology callbacks,
  retaining last-good hostIds when the membership read failed.

## Tests

- Main contract/component binary: `cluster_topology_contract_ut`.
- `CoordinatorServiceImplTest.*ContentionPreservesBthreadProgress` saturates lock waiters for membership/watch,
  watch channel/map, lifecycle, recovery/Control Host/Store/TTL/registry/queue dependencies, and leader-stop paths.
  It checks unrelated bthread progress before releasing the held lock.
- Coordinator host/adapter coverage: `CoordinatorStoreBackendTest` and `TopologyControlHostTest` in `ds_ut`.
- Coordinator admission/key-boundary coverage: `CoordinatorServiceImplTest` exercises per-cluster header mapping,
  typed control admission, and side-effect-free ordinary RPC rejection; `TopologyRecoveryManagerTest` covers the seven
  key kinds, default/named cluster parsing, malformed keys, and cross-keyspace ranges; `CoordinatorStoreTest` keeps the
  generic Store contract independent of ingress policy.
- Router/consumer coverage: `CoordinatorLeaderRouterTest` and `CoordinatorServiceProxyTest` cover follower redirects,
  ordinary `RECOVERING` bounded retry and preservation of accepted recovery status across terminal transport errors,
  recovery-control/`SERVING` route hits, business-status propagation, header
  validation, and identity fencing.
- Manual scale/performance coverage: `topology_control_perf_test`.
- Core CTest selection:
  - `ctest -R 'ClusterTopology|TopologyRepository|TopologyObserver|PlacementFacade'`
  - `ctest -R 'TopologyController|TopologyTaskExecutor|TopologyEngine|TopologyDfx|TopologyShutdown'`
- Bazel membership session, Coordinator Store, Store backend, and Proxy regression targets use static linking
  and include `common_rdma` to resolve the shared-memory allocator and transport dependencies. `common_rdma`
  retains its objects during static linking because shared-memory transport callbacks use a header-only dependency.
- Business adapter coverage lives in `ds_ut_object`, `ds_ut_stream`, and selected Worker/object/stream ST binaries.
- Operator-query coverage includes `CoordinatorStoreTest` raw RPC cases, `ClusterQueryProjectorTest`, Python
  `test_cli_query.py`, and a packaged-wheel real-backend smoke test.
- Failure-preemption coverage in `cluster_topology_contract_ut` exhausts unrelated member states and includes
  multi-crash scale-in, mixed scale-out/pending-scale-in, cascading Failure replans, and source/target diagnostics.
- Replacement ordering coverage includes all committed owners becoming `PRE_LEAVING` while a READY `INITIAL` Worker
  joins; the first batch must be ScaleOut, followed by ScaleIn after the replacement becomes `ACTIVE`.
- State machine, CAS/fence, crash points, retry, resource limits, and Shutdown belong in UT/LLT/component tests. ST only
  proves representative process, ETCD watch/lease, network, and real callback wiring.
- ETCD availability release validation uses a real three-member ETCD cluster and release-package Workers. A continuous
  client loop must observe zero failed `Set`/`Get`/`Del` requests while losing one member, losing write quorum (two
  members), losing all members, and after each restoration. Do not substitute Coordinator-backed Engine tests for this
  unified-ETCD path.

## Update Triggers

- Update this module when cluster topology schema, keyspace/watch scope, routing semantics, callback contract,
  controller/executor recovery, Worker ownership, or shutdown ordering changes.
- Update the quality context when test binary ownership, labels, or remote validation commands change.

### Executor fence snapshot reuse

`TopologyTaskExecutor::ValidateFence` reads the task and checks authoritative topology
on every call. It uses `TopologyReader::ReadIfChanged` with the published immutable
snapshot's authority revision and Coordinator identity; an unchanged response reuses
that snapshot. Missing/invalid authority evidence falls back to a full read, and read
errors propagate. Refreshed fence snapshots are not published into routing state.
Fence comparisons, progress CAS and cleanup publication authorization remain in place.
