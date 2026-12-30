#include "notify_dispatcher.h"

#include "pipeline/cache_reader.h"
#include "pipeline/data_pattern.h"
#include "pipeline/kv_worker.h"
#include "common/simple_log.h"
#include <utility>

using namespace datasystem;

namespace {
// Deadline sweep cadence. Finer than the 3s metrics/report loop so the
// append_done.timeout_ms precision holds at small values (default 2s).
constexpr int kAppendScanIntervalMs = 200;

// Parse "http://host:port" into (host, port); false when no port parses.
// Mirrors the peer_client.cpp SplitHostPort shape (kept local: that one lives
// in an anonymous namespace there).
bool SplitHostPort(const std::string &url, std::string &host, int &port) {
    std::string hostPort = url;
    if (hostPort.size() > 7 && hostPort.compare(0, 7, "http://") == 0) {
        hostPort = hostPort.substr(7);
    }
    auto colonPos = hostPort.find(':');
    if (colonPos == std::string::npos) return false;
    try {
        host = hostPort.substr(0, colonPos);
        port = std::stoi(hostPort.substr(colonPos + 1));
        return true;
    } catch (...) {
        return false;
    }
}
}  // namespace

NotifyDispatcher::NotifyDispatcher(const Config &cfg,
                                    std::shared_ptr<datasystem::KVClient> client,
                                    MetricsCollector &metrics)
    : cfg_(cfg), client_(std::move(client)), metrics_(metrics),
      notifyPool_(cfg.NumReadThreads(), cfg.notifyQueueMax),
      // mgetPool_ reuses the same read-thread count; its queue bound caps
      // in-flight mGet batches so a notify flood does not OOM pending tasks.
      mgetPool_(cfg.NumReadThreads(), cfg.notifyQueueMax),
      mgetRngs_(cfg.NumReadThreads()),
      peerClient_(MakePeerControlClient()) {
    for (size_t i = 0; i < mgetRngs_.size(); i++) {
        mgetRngs_[i].seed(static_cast<uint32_t>(i + 1));
    }
    for (auto &name : cfg_.notifyPipeline) {
        auto fn = GetOpFunc(name);
        if (!fn) {
            SLOG_WARN("Unknown notify_pipeline op: " << name << ", skipping");
            continue;
        }
        notifyOps_.emplace_back(name, fn);
        if (name == kOpSetStringView || name == kOpMemoryCopy) {
            notifyNeedsData_ = true;
        }
    }
    // Append relay flow setup (docs/append-flow-design.md §3.4). Hybrid
    // instances keep the notify pipeline (reader) AND arm the barrier state
    // machine (§2): judge duty is decided per notify, while every instance
    // can also be picked as a reader.
    hybridRole_ = (cfg_.role == "hybrid");
    if (hybridRole_) {
        // Echo routing for the rotating judge: the writer names an
        // instance_id in the set-notify, readers resolve it here.
        for (const auto &n : cfg_.nodes) {
            nodeIdAddrs_[n.instanceId] = {n.host, n.port};
        }
    }
    if (hybridRole_) {
        // Expected reader instance ids for the segment-identity checks: every
        // other instance (any peer can be picked as a reader).
        for (const auto &n : cfg_.nodes) {
            if (n.instanceId == cfg_.instanceId) continue;
            readerIds_.push_back(n.instanceId);
        }
        auto aggFn = GetOpFunc(kOpGetAppendValue);
        if (aggFn) {
            appendAggOps_.emplace_back(kOpGetAppendValue, aggFn);
        } else {
            SLOG_ERROR("hybrid role: getAppendValue op not found in the registry");
        }
        scanRunning_.store(true, std::memory_order_release);
        // Plain std::thread is deliberate: the sweep only touches the pending
        // map (kvtest::mutex is safe from pthreads) and submits to mgetPool_,
        // so it never needs bthread yielding.
        scanThread_ = std::thread([this]() {
            while (scanRunning_.load(std::memory_order_acquire)) {
                ScanAppendDeadlines();
                std::this_thread::sleep_for(std::chrono::milliseconds(kAppendScanIntervalMs));
            }
        });
        SLOG_INFO("Hybrid role: barrier armed, judge duty per notify; "
                  << "expected readers=" << readerIds_.size()
                  << ", fanout=" << (cfg_.appendDone.fanout > 0
                                         ? std::to_string(cfg_.appendDone.fanout)
                                         : "participants")
                  << ", timeout_ms=" << cfg_.appendDone.timeoutMs
                  << (appendAggOps_.empty() ? " (getAppendValue MISSING)" : ""));
    }
}

NotifyDispatcher::~NotifyDispatcher() {
    Stop();
}

void NotifyDispatcher::DispatchNotify(const std::string &action, int sender,
                                      const std::vector<std::string> &keys,
                                      uint64_t size, uint64_t version,
                                      const NotifyFields &extra) {
    // Readiness ping (docs/append-flow-design.md §8): a writer's startup
    // gate probes every peer before its first set fan-out. No state, no
    // pipeline — the transport-level ack (HTTP 200 / RPC OK) is the entire
    // answer. Old peers without this branch are safe too: a ping carries
    // no keys, so their empty-keys early-out drops it just the same.
    if (action == "ping") return;

    // Cache mode: warmup_done notification → build the shared key pool, either
    // on the cache reader or (homogeneous model) on the writer.
    if (action == "warmup_done") {
        if (cacheReader_) {
            cacheReader_->OnWarmupDone(sender, keys);
        } else if (cfg_.keyPoolSize > 0 && worker_) {
            worker_->OnWarmupDone(sender, keys);
        }
        return;
    }

    // Append relay: reader echo to the barrier (docs/append-flow-design.md
    // §3.4 step 4). Only a hybrid instance that is this round's judge (the
    // echo was addressed to it) consumes the echo; a misrouted echo finds no
    // entry and is dropped silently — there is no entry to count against.
    if (action == "append_done") {
        if (hybridRole_ && !keys.empty()) {
            // Absent ok field = success (legacy-friendly default).
            OnAppendEcho(keys.front(), extra.hasOk ? extra.ok : true);
        }
        return;
    }

    if (keys.empty()) return;

    // Append relay: the judge receives the writer's set-notify ONLY to create
    // the barrier entry; it never runs the notify pipeline. An instance is
    // the round's judge iff the writer named it in aggregator_instance_id
    // (presence-flagged: instance_id 0 is a legal assignment, so an unset
    // field must not match a 0-id instance).
    const bool roundJudge = extra.hasAggregatorId
        && extra.aggregatorId == static_cast<uint32_t>(cfg_.instanceId);
    if (roundJudge) {
        if (!extra.appendKey.empty() || extra.suffixSize > 0 || extra.participants > 0) {
            const std::string keyB = extra.appendKey.empty() ? keys.front() + "_apd"
                                                             : extra.appendKey;
            const uint64_t suffixSize = extra.suffixSize > 0 ? extra.suffixSize : size;
            OnAppendSetNotify(keyB, suffixSize, extra.participants);
        }
        return;
    }

    // Cache mode reader: version-bearing notify is an update broadcast;
    // otherwise the keys are plain backfill sync.
    if (cacheReader_) {
        if (version > 0) {
            cacheReader_->OnUpdateVersion(keys, version);
        } else {
            cacheReader_->OnEvictKeys(keys);
        }
        return;
    }

    // Cache mode writer (homogeneous read+write clients): version updates feed
    // the writer's max-version map; plain backfill/new-key sync feeds its
    // shared key pool. This also keeps these from falling through to the
    // pipeline-mode notify_pipeline (getBuffer) below.
    if (cfg_.keyPoolSize > 0 && worker_) {
        if (version > 0) {
            worker_->OnUpdateVersion(keys, version);
        } else {
            worker_->OnEvictKeys(keys);
        }
        return;
    }

    // Distribution mode: buffer keys into a pending queue, then trigger a
    // probability-sampled mGet batch on the mgetPool_. C2 non-blocking: the
    // sampled target batch is min(target, queue depth); no waiting for the
    // queue to fill. Each notify can trigger one sampled mGet batch, so the
    // mGet rate tracks the notify rate (with queue backlog as slack).
    if (cfg_.mgetSizeDist.enabled) {
        {
            std::lock_guard<kvtest::mutex> lock(pendingMutex_);
            size_t cap = cfg_.mgetSizeDist.pendingQueueMax;
            for (const auto &k : keys) {
                if (cap != 0 && pendingQueue_.size() >= cap) {
                    // Drop oldest to bound memory (matches notifyQueueMax
                    // fire-and-forget semantics).
                    pendingQueue_.pop_front();
                }
                pendingQueue_.push_back({k, sender, size});
            }
        }
        // Trigger one sampled mGet per notify. The worker picks its own RNG
        // by thread id (hash modulo) so no shared RNG contention.
        mgetPool_.Submit([this]() {
            std::mt19937 *rng = nullptr;
            {
                static std::hash<std::thread::id> h;
                // In bazel mode the std::thread::id of a bthread is still
                // well-defined and unique per worker; in cmake mode it is the
                // pthread id. Either way the modulo gives a stable index.
                // Fallback to 0 if NumReadThreads is 0 (degenerate config).
                auto idx = cfg_.NumReadThreads() > 0
                           ? h(std::this_thread::get_id()) % static_cast<size_t>(cfg_.NumReadThreads())
                           : 0;
                if (idx < mgetRngs_.size()) rng = &mgetRngs_[idx];
            }
            int target = 1;
            if (rng) target = SampleMgetBatchSize(cfg_.mgetSizeDist, *rng);
            std::vector<PendingKey> batch;
            batch.reserve(target);
            uint64_t batchSize = 0;
            int batchSender = 0;
            {
                std::lock_guard<kvtest::mutex> lock(pendingMutex_);
                int actual = std::min(target, static_cast<int>(pendingQueue_.size()));
                for (int i = 0; i < actual; i++) {
                    batch.push_back(std::move(pendingQueue_.front()));
                    pendingQueue_.pop_front();
                }
                batchSize = batch.empty() ? 0 : batch.front().size;
                batchSender = batch.empty() ? 0 : batch.front().sender;
            }
            if (batch.empty()) return;
            std::vector<std::string> batchKeys;
            batchKeys.reserve(batch.size());
            for (auto &p : batch) batchKeys.push_back(std::move(p.key));
            bool degraded = target > static_cast<int>(batchKeys.size());
            RunMgetBatch(batchKeys, batchSize, batchSender);
            if (degraded) {
                metrics_.Record("mget_degraded", 0, 0, 0);
            }
            metrics_.Record("mget_actual_batch_size", 0, 0, batchKeys.size());
        });
        return;
    }

    // Non-distribution mode: original notifyPipeline logic
    notifyPool_.Submit([this, keys = std::move(keys), sender, expectedSize = size, extra]() {
        PipelineContext ctx;
        ctx.key = keys[0];
        ctx.batchKeys = keys;
        ctx.size = expectedSize;
        ctx.senderId = sender;
        if (notifyNeedsData_) {
            auto cacheKey = std::to_string(expectedSize) + "_" + std::to_string(sender);
            {
                std::lock_guard<kvtest::mutex> lock(pregenMutex_);
                auto it = pregenData_.find(cacheKey);
                if (it != pregenData_.end()) {
                    ctx.data = it->second;
                } else {
                    ctx.data = GeneratePatternData(expectedSize, sender);
                    pregenData_[cacheKey] = ctx.data;
                }
            }
        }
        // Append relay (docs/append-flow-design.md §3.4 step 2): the relay
        // target and params ride on ctx; keyA's key/size stay untouched so
        // getBuffer verification is unaffected. The stamp id is the LOCAL
        // instance id (not the notify sender).
        if (cfg_.appendFlowEnabled) {
            ctx.appendKey = extra.appendKey.empty() ? keys[0] + "_apd" : extra.appendKey;
            ctx.appendSuffixSize = extra.suffixSize > 0 ? extra.suffixSize : expectedSize;
            ctx.appendParam = BuildAppendParam(cfg_);
            ctx.appendInstanceId = cfg_.instanceId;
            ctx.appendInstanceIdSet = true;
        }
        ctx.client = client_;
        ctx.param.writeMode = WriteMode::NONE_L2_CACHE_EVICT;
        ctx.param.ttlSecond = cfg_.ttlSeconds;
        ctx.verifyFailCount = &metrics_.VerifyFailCounter();
        ctx.verifyCfg = BuildVerifyConfig(cfg_.verifyLevel, cfg_.verifySampleBytes,
                                          cfg_.verifySampleStepBytes, cfg_.verifyFailOp);

        bool allOk = ExecutePipeline(notifyOps_, ctx, metrics_,
                                     metrics_.VerifyFailCounter(), cfg_.instanceId);

        // Echo ALWAYS — success and failure alike. The judge's entry waits
        // for every participant, so a silently failed reader would stall the
        // barrier to the deadline. ok=false keeps the failure out of the
        // fanout count and only feeds the unreachability signal. Hybrid mode
        // echoes to the judge the writer named; static mode fans out to all.
        if (cfg_.appendFlowEnabled) {
            SendAppendEcho(ctx.appendKey, ctx.appendSuffixSize, allOk,
                           extra.hasAggregatorId, extra.aggregatorId);
        }
    });
}

void NotifyDispatcher::RunMgetBatch(const std::vector<std::string> &keys, uint64_t size,
                                     int sender) {
    PipelineContext ctx;
    ctx.key = keys[0];
    ctx.batchKeys = keys;
    ctx.size = size;
    ctx.senderId = sender;
    if (notifyNeedsData_) {
        auto cacheKey = std::to_string(size) + "_" + std::to_string(sender);
        {
            std::lock_guard<kvtest::mutex> lock(pregenMutex_);
            auto it = pregenData_.find(cacheKey);
            if (it != pregenData_.end()) {
                ctx.data = it->second;
            } else {
                ctx.data = GeneratePatternData(size, sender);
                pregenData_[cacheKey] = ctx.data;
            }
        }
    }
    ctx.client = client_;
    ctx.param.writeMode = WriteMode::NONE_L2_CACHE_EVICT;
    ctx.param.ttlSecond = cfg_.ttlSeconds;
    ctx.verifyFailCount = &metrics_.VerifyFailCounter();
    ctx.verifyCfg = BuildVerifyConfig(cfg_.verifyLevel, cfg_.verifySampleBytes,
                                      cfg_.verifySampleStepBytes, cfg_.verifyFailOp);
    ExecutePipeline(notifyOps_, ctx, metrics_,
                    metrics_.VerifyFailCounter(), cfg_.instanceId);
}

void NotifyDispatcher::OnAppendSetNotify(const std::string &keyB, uint64_t suffixSize,
                                         uint32_t participants) {
    // Fallback when the writer did not fill participants (legacy notify
    // shape): every expected reader of this judge.
    if (participants == 0) {
        participants = static_cast<uint32_t>(readerIds_.size());
    }
    if (participants == 0) {
        SLOG_WARN("Append set-notify dropped: no readers known, key=" << keyB);
        metrics_.Record("append_set_dropped", 0, 0, 0);
        return;
    }
    int fanout = cfg_.appendDone.fanout > 0 ? static_cast<int>(cfg_.appendDone.fanout)
                                            : static_cast<int>(participants);
    // Clamp a drifted runtime fanout (config validated it at load; nodes can
    // still change between generation and run) so the barrier resolves
    // instead of hanging (> participants) or firing on nothing (< 1).
    if (fanout < 1) {
        SLOG_WARN("Append barrier fanout clamped 1 (was " << fanout << "), key=" << keyB);
        fanout = 1;
    }
    if (fanout > static_cast<int>(participants)) {
        SLOG_WARN("Append barrier fanout " << fanout << " > participants " << participants
                << ", clamped, key=" << keyB);
        fanout = static_cast<int>(participants);
    }
    {
        std::lock_guard<kvtest::mutex> lock(appendMutex_);
        if (appendPending_.count(keyB) > 0) {
            // Duplicate set-notify (writer retry / notify replay): the round
            // it describes is already in flight; keep the first entry.
            SLOG_WARN("Append set-notify duplicate dropped, key=" << keyB);
            metrics_.Record("append_set_dropped", 0, 0, 0);
            return;
        }
        AppendPendingEntry entry;
        entry.deadline = std::chrono::steady_clock::now()
                         + std::chrono::milliseconds(cfg_.appendDone.timeoutMs);
        entry.suffixSize = suffixSize;
        entry.participants = participants;
        entry.fanout = fanout;
        appendPending_.emplace(keyB, entry);
    }
    metrics_.Record("append_barrier_created", 0, 0, 0);
}

void NotifyDispatcher::OnAppendEcho(const std::string &keyB, bool ok) {
    bool fire = false;
    const char *trigger = nullptr;
    AppendPendingEntry snapshot;
    {
        std::lock_guard<kvtest::mutex> lock(appendMutex_);
        auto it = appendPending_.find(keyB);
        if (it == appendPending_.end()) {
            // Echo raced ahead of the set-notify or landed after the entry was
            // consumed: no round to attach it to, drop without counting.
            metrics_.Record("append_echo_dropped", 0, 0, 0);
            return;
        }
        auto &e = it->second;
        if (ok) {
            e.success++;
        } else {
            e.failed++;
            metrics_.Record("append_echo_failed", 0, 0, 0);
        }
        // Saturate the failed side so a duplicated/replayed echo can never
        // push it past participants and underflow the unsigned unreachability
        // test below (participants - failed < fanout).
        if (e.failed > e.participants) e.failed = e.participants;
        if (e.success >= static_cast<uint32_t>(e.fanout)) {
            trigger = "fanout_triggered";
            fire = true;
        } else if (e.participants - e.failed < static_cast<uint32_t>(e.fanout)) {
            // Even every remaining reader succeeding cannot reach fanout.
            trigger = "fail_triggered";
            fire = true;
        }
        if (fire) {
            snapshot = e;
            appendPending_.erase(it);
        }
    }
    if (fire) {
        SubmitAppendAggregate(keyB, snapshot.suffixSize, snapshot.participants, snapshot.success,
                              trigger);
    }
}

void NotifyDispatcher::ScanAppendDeadlines() {
    const auto now = std::chrono::steady_clock::now();
    std::vector<std::pair<std::string, AppendPendingEntry>> expired;
    {
        std::lock_guard<kvtest::mutex> lock(appendMutex_);
        for (auto it = appendPending_.begin(); it != appendPending_.end();) {
            if (it->second.deadline <= now) {
                expired.emplace_back(it->first, it->second);
                it = appendPending_.erase(it);
            } else {
                ++it;
            }
        }
    }
    // Outside the lock: the aggregate read goes through mgetPool_, and the
    // metrics calls may take their own lock.
    for (auto &kv : expired) {
        // Timeout fires the one-shot read with whatever was collected —
        // zero, partial, or even success echoes the trigger race missed.
        metrics_.Record("append_timeout_success", 0, 0, kv.second.success);
        SubmitAppendAggregate(kv.first, kv.second.suffixSize, kv.second.participants,
                              kv.second.success, "timeout_triggered");
    }
}

void NotifyDispatcher::SubmitAppendAggregate(const std::string &keyB, uint64_t suffixSize,
                                             uint32_t participants, uint32_t success,
                                             const char *trigger) {
    metrics_.Record(trigger, 0, 0, 0);
    if (appendAggOps_.empty()) {
        // getAppendValue missing from the op registry: nothing to read.
        SLOG_WARN("Append aggregate skipped: getAppendValue op unavailable, key=" << keyB);
        return;
    }
    mgetPool_.Submit([this, keyB, suffixSize, participants, success]() {
        PipelineContext ctx;
        ctx.key = keyB;
        ctx.size = suffixSize;
        ctx.appendKey = keyB;
        ctx.appendSuffixSize = suffixSize;
        ctx.appendParticipants = participants;
        ctx.appendSuccess = success;
        ctx.appendReaderIds = readerIds_;
        ctx.client = client_;
        ctx.verifyFailCount = &metrics_.VerifyFailCounter();
        ctx.verifyCfg = BuildVerifyConfig(cfg_.verifyLevel, cfg_.verifySampleBytes,
                                          cfg_.verifySampleStepBytes, cfg_.verifyFailOp);
        ExecutePipeline(appendAggOps_, ctx, metrics_,
                        metrics_.VerifyFailCounter(), cfg_.instanceId);
    });
}

void NotifyDispatcher::SendAppendEcho(const std::string &keyB, uint64_t suffixSize, bool ok,
                                      bool targetSet, uint32_t targetId) {
    if (keyB.empty()) return;
    // Resolve the echo destination on this thread (cfg_-derived tables are
    // immutable after construction), then fire-and-forget from mgetPool_ so
    // the notify worker returns to its queue at once.
    // Pure append load test (no judge assigned this round): no barrier target,
    // drop the echo — the set-notify still carried the relay fields, readers
    // still appended; only the aggregate read side is absent.
    if (!targetSet) return;
    // Address exactly the judge the writer named this round (id 0 is legal).
    // An unknown id (hand-written peers not in nodes) drops the echo with a
    // log — the judge's deadline sweep still expires the entry.
    auto it = nodeIdAddrs_.find(static_cast<int>(targetId));
    if (it == nodeIdAddrs_.end()) {
        SLOG_WARN("Append echo dropped: judge id " << targetId
                  << " not found in nodes, key=" << keyB);
        return;
    }
    // Copy, not move: it->second lives in nodeIdAddrs_ and is reused by every
    // reader that echoes to this judge in the same round. Moving it would
    // leave the stored host empty, so the 2nd+ echo to the same judge calls
    // Notify("", port) → brpc `Invalid address=''` and a permanent backoff loop.
    mgetPool_.Submit([this, keyB, suffixSize, ok, target = it->second]() {
        NotifyFields extra;
        if (!ok) {
            extra.hasOk = true;
            extra.ok = false;  // success leaves ok absent (wire default)
        }
        // Design §3.3 step 4: echo carries keys=[keyB], size=S on success
        // (0 on failure); version unused.
        peerClient_->Notify(target.first, target.second, "append_done", cfg_.instanceId,
                            { keyB }, ok ? suffixSize : 0, 0, extra);
    });
}

void NotifyDispatcher::Stop() {
    // Scanner first: it must stop touching appendPending_ / mgetPool_ while
    // the pools drain in-flight work.
    if (scanRunning_.exchange(false, std::memory_order_acq_rel)) {
        if (scanThread_.joinable()) {
            scanThread_.join();
        }
    }
    notifyPool_.Stop();
    mgetPool_.Stop();
}

void NotifyDispatcher::StopNow() {
    // Same scanner-first ordering: stop scheduling new aggregate reads
    // before dropping the queued pool tasks.
    if (scanRunning_.exchange(false, std::memory_order_acq_rel)) {
        if (scanThread_.joinable()) {
            scanThread_.join();
        }
    }
    notifyPool_.StopNow();
    mgetPool_.StopNow();
    if (cacheReader_) cacheReader_->RequestStop();
}
