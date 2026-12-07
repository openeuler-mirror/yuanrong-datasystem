#pragma once

#include "common/bthread_compat.h"
#include "common/config.h"
#include "common/thread_pool.h"
#include "metrics/metrics.h"
#include "peer_client.h"
#include "pipeline/pipeline.h"
#include <datasystem/kv_client.h>
#include <atomic>
#include <chrono>
#include <deque>
#include <mutex>
#include <string>
#include <unordered_map>
#include <utility>
#include <vector>
#include <thread>

class CacheReader;
class KVWorker;

// NotifyDispatcher owns the former httplib POST /notify handling logic:
// dispatching warmup_done / evict / normal notify_pipeline actions to the
// cache reader or the async notify pool. Extracted so both the httplib
// control server (cmake mode) and the brpc control server (bazel mode) share
// a single source of truth for the notify protocol semantics.
//
// Threading contract: DispatchNotify may submit work to an internal
// ThreadPool; callers (httplib handler thread, brpc bthread) must not hold
// the request lock while dispatching. The pool is bounded by the configured
// read concurrency and stopped explicitly via Stop() on server shutdown.
//
// mGet distribution mode: when cfg.mgetSizeDist.enabled, normal notify keys
// are buffered in a pending queue and dispatched in probability-sampled
// batches (95% single-key, 5% multi-key) rather than one pipeline per notify.
// This realizes the C2 non-blocking variant: no artificial waiting, actual
// batch = min(sampled target, queue depth). A dedicated mGetPool_ runs the
// sampled batches so notify reception never blocks on mGet execution.
//
// Append relay flow (docs/append-flow-design.md §3.4): a reader instance
// echoes the notify-pipeline result to the round's judge after the pipeline
// finishes (ok and failure alike — a silent failure would stall the barrier).
// The judge runs the barrier state machine instead of a notify pipeline: the
// writer's set-notify creates one pending entry per relayed keyB, reader
// echoes count against it, and the FIRST of three triggers — success >=
// fanout, unreachable (participants - failed < fanout), or the
// append_done.timeout_ms deadline — fires exactly one getAppendValue read
// and erases the entry. Early/late echoes find no entry and are dropped.
//
// Hybrid homogeneous mode (§2): every instance is writer + reader + rotating
// judge. "Is this round's judge" is decided PER NOTIFY, not by config: the
// writer names the judge in aggregator_instance_id and sends the set-notify
// only to the chosen readers + judge. A hybrid instance that receives a
// set-notify is either the judge (builds the entry, skips the pipeline) or a
// reader (runs the pipeline, echoes to the named judge).
class NotifyDispatcher {
public:
    NotifyDispatcher(const Config &cfg, std::shared_ptr<datasystem::KVClient> client,
                     MetricsCollector &metrics);

    // Stops the append-deadline scanner (if running) and joins it. The pools
    // themselves are stopped via Stop() by the server shutdown path; if they
    // were not, this destructor stops them too (queued tasks are discarded,
    // in-flight tasks finish first).
    ~NotifyDispatcher();

    void SetCacheReader(CacheReader *reader) { cacheReader_ = reader; }

    // Inject the cache-mode writer so version-bearing update broadcasts can be
    // routed to its per-key max-version map (a writer is also a reader of the
    // shared key space in the homogeneous-client model).
    void SetWorker(KVWorker *worker) { worker_ = worker; }

    // Dispatch a parsed notify request. action="warmup_done" takes the cache
    // warmup path; action="append_done" carries a reader echo to the append
    // barrier; an empty action takes the normal notify_pipeline path. version
    // (0 = none) carries the cache update version stamp. extra carries the
    // optional append-relay fields (empty = legacy notify).
    void DispatchNotify(const std::string &action, int sender,
                        const std::vector<std::string> &keys, uint64_t size,
                        uint64_t version, const NotifyFields &extra = NotifyFields());

    size_t QueueSize() { return notifyPool_.QueueSize(); }
    uint64_t DroppedCount() { return notifyPool_.DroppedCount(); }

    // Stop the internal notify pool. Must be called on server shutdown so
    // in-flight notify tasks drain before the client/metrics are torn down.
    // The append-deadline scanner is joined first so it stops touching the
    // pending map while the pools drain.
    void Stop();

    // Stop without draining: drop queued notify-pipeline tasks so no new Get
    // requests are issued from received notifies, and signal the cache reader
    // (if any) to stop its loops. Called from /stop so the control thread
    // replies at once; joins happen in Stop() on shutdown.
    void StopNow();

private:
    // Run one batched mGet over `keys` with pipeline `ops`. Records actual
    // batch size + degraded (target > actual) counters.
    void RunMgetBatch(const std::vector<std::string> &keys, uint64_t size, int sender);

    // ---- Append relay flow (judge barrier) ----

    // Writer's set-notify landed: create the pending entry for keyB. Fallbacks
    // for unset fields: suffixSize <- notify size, participants <- expected
    // reader count. Dropped (with a log) when participants is 0 or the entry
    // already exists (duplicate set-notify).
    void OnAppendSetNotify(const std::string &keyB, uint64_t suffixSize, uint32_t participants);

    // Reader echo landed. Unknown keyB (echo raced ahead of the set-notify, or
    // arrived after the entry was consumed) is dropped and counted; no
    // tombstone, no late counting. Fires the aggregate read when success >=
    // fanout or participants - failed < fanout (fanout unreachable).
    void OnAppendEcho(const std::string &keyB, bool ok);

    // Periodic deadline sweep (own thread, 200ms cadence — finer than the 3s
    // metrics loop so append_done.timeout_ms precision holds). Fires the
    // aggregate read for expired entries with whatever was collected.
    void ScanAppendDeadlines();

    // Build the aggregate PipelineContext (keyB + barrier snapshot) and run
    // getAppendValue on mgetPool_, so neither the notify-handler thread nor
    // the deadline scanner ever blocks on the aggregate Get.
    void SubmitAppendAggregate(const std::string &keyB, uint64_t suffixSize,
                               uint32_t participants, uint32_t success, const char *trigger);

    // Reader side: echo the notify-pipeline result (ok and failure alike) to
    // the round's judge, via mgetPool_ so notify workers stay free. targetSet
    // addresses the judge named in this round's set-notify via the nodes
    // table; unset (pure append load test) drops the echo — no barrier target.
    // An unroutable target (id not in nodes) drops the echo with a log — the
    // judge's deadline sweep still expires the entry.
    void SendAppendEcho(const std::string &keyB, uint64_t suffixSize, bool ok,
                        bool targetSet, uint32_t targetId);

    Config cfg_;
    std::shared_ptr<datasystem::KVClient> client_;
    MetricsCollector &metrics_;
    ThreadPool notifyPool_;
    // Dedicated pool for batched mGet in distribution mode; decouples notify
    // reception from mGet execution so a slow mGet never blocks notify recv.
    ThreadPool mgetPool_;
    std::vector<std::pair<std::string, OpFunc>> notifyOps_;
    bool notifyNeedsData_ = false;
    // Protects pregenData_ from concurrent notify-pipeline tasks. Acquired
    // inside notifyPool_ workers which are bthreads in bazel mode, so use
    // kvtest::mutex (bthread::Mutex) to avoid blocking a pthread on contention.
    kvtest::mutex pregenMutex_;
    std::unordered_map<std::string, std::string> pregenData_;
    CacheReader *cacheReader_ = nullptr;
    KVWorker *worker_ = nullptr;

    // Pending key queue for distribution mode. Each pending entry carries
    // the sender + size so a sampled mGet batch can mix keys from different
    // senders without losing per-key context.
    struct PendingKey {
        std::string key;
        int sender = 0;
        uint64_t size = 0;
    };
    kvtest::mutex pendingMutex_;
    std::deque<PendingKey> pendingQueue_;
    // per-worker RNG for SampleMgetBatchSize; index = worker id modulo size
    std::vector<std::mt19937> mgetRngs_;

    // ---- Append relay flow state ----
    // Aggregator-side barrier entry, keyed by keyB. Created only by the
    // writer's set-notify; consumed exactly once by whichever trigger fires
    // first (fanout / unreachable / deadline), then erased.
    struct AppendPendingEntry {
        std::chrono::steady_clock::time_point deadline;
        uint64_t suffixSize = 0;
        uint32_t participants = 0;
        uint32_t success = 0;  // ok echoes (failures never count here)
        uint32_t failed = 0;   // failure echoes (unreachability signal only)
        int fanout = 0;
    };
    kvtest::mutex appendMutex_;
    std::unordered_map<std::string, AppendPendingEntry> appendPending_;
    // True when the instance runs the homogeneous hybrid mode: writer +
    // reader + rotating judge. Judge duty is decided per notify via
    // NotifyFields::aggregatorId, not by this flag.
    bool hybridRole_ = false;
    // Hybrid echo routing: nodes table instance_id -> (control host, port).
    // The round's judge is addressed by the id the writer named.
    std::unordered_map<int, std::pair<std::string, int>> nodeIdAddrs_;
    // Expected reader instance ids excluding self; the judge's
    // segment-identity checks for getAppendValue.
    std::vector<int> readerIds_;
    // Aggregator-side op list: getAppendValue only, never notifyOps_.
    std::vector<std::pair<std::string, OpFunc>> appendAggOps_;
    // Echo/aggregate transport (fire-and-forget Notify RPCs).
    std::unique_ptr<PeerControlClient> peerClient_;
    // Deadline scanner thread; joined in Stop()/StopNow().
    std::thread scanThread_;
    std::atomic<bool> scanRunning_{false};
};
