#include "common/config.h"
#include "common/client_config.h"
#include "common/jemalloc_prof.h"
#include "common/jf_service_discovery.h"
#include "common/simple_log.h"
#include "common/cpu_affinity.h"
#include "metrics/metrics.h"
#include "pipeline/pipeline.h"
#include "pipeline/kv_worker.h"
#include "pipeline/cache_reader.h"
#include "pipeline/stop.h"
#include "pipeline/cpu_load.h"
using kvtest::DynamicCpuLoader;
#include "benchmark/benchmark_runner.h"
#include "benchmark/interface_benchmark.h"
#include "benchmark/kv_client_adapter.h"
#include "benchmark/subprocess.h"

// Control-plane transport: bazel mode (KVTEST_USE_BRPC) serves brpc RPCs;
// cmake mode keeps the httplib HTTP endpoints. Both share NotifyDispatcher so
// the notify protocol semantics are identical. Select at compile time to keep
// the rest of main.cpp transport-agnostic.
#ifdef KVTEST_USE_BRPC
#include "rpc/brpc_server.h"
using ControlServer = BrpcControlServer;
#else
#include "rpc/http_server.h"
using ControlServer = HttpServer;
#endif

// BUILD_VERSION / BUILD_COMMIT are provided by CMake as -D compile flags. When
// building under Bazel (tests/kvtest/BUILD.bazel) the generated build_info.h is
// on the include path instead; pick it up conditionally so both build systems
// keep the same source without redefining the macros. Mirrors the pattern used
// by src/datasystem/common/util/version.h for git_version_def.h.
#if __has_include("build_info.h")
#include "build_info.h"
#endif

#include <datasystem/kv_client.h>
#include <datasystem/utils/connection.h>
#include <datasystem/utils/service_discovery.h>

#include <iostream>
#include <string>
#include <atomic>
#include <csignal>
#include <cstdio>
#include <cstdlib>
#include <fstream>
#include <memory>
#include <thread>
#include <algorithm>
#include <cmath>

using namespace datasystem;

static std::atomic<bool> gRunning{ true };
// Set alongside gRunning when the stop came from SIGTERM/SIGINT (vs the HTTP
// /stop RPC which applies its own immediate stops). Read by main's shutdown
// path so the TERM path mirrors /stop's semantics (see the pipeline-mode
// shutdown sequence); only atomics may be touched in the handler.
static std::atomic<bool> gStopRequested{ false };

static void SignalHandler(int sig)
{
    std::cerr << "Received signal " << sig << ", shutting down..." << std::endl;
    gRunning = false;
    gStopRequested = true;
}

static int RunBenchmarkMode(Config &cfg, const std::string &configPath)
{
    SLOG_INFO("Benchmark mode: test_mode=" << static_cast<int>(cfg.testMode));
    std::signal(SIGTERM, SignalHandler);
    std::signal(SIGINT, SignalHandler);
    signal(SIGPIPE, SIG_IGN);

    // Calculate params before forking (no KVClient/SD needed)
    uint64_t dataSize = cfg.dataSizes[0];
    int keysPerRound = CalcKeysPerRound(cfg.workerMemoryMb, dataSize);
    int numThreads = cfg.numThreads;
    bool isGetMode = IsGetMode(cfg.testMode);
    bool isMixedMode = IsMixedMode(cfg.testMode);
    bool isMSetMode = IsMSetMode(cfg.testMode);
    bool isMGetMode = IsMGetMode(cfg.testMode);
    int numSetThreads = cfg.numThreads;
    int numGetThreads = 0;
    if (isMixedMode) {
        if (cfg.numThreads < 2) {
            SLOG_ERROR("Mixed mode requires num_threads >= 2, got " << cfg.numThreads);
            return 1;
        }
        numSetThreads = std::max(1, static_cast<int>(std::round(cfg.setRatio * cfg.numThreads)));
        numSetThreads = std::min(numSetThreads, cfg.numThreads - 1);
        numGetThreads = cfg.numThreads - numSetThreads;
        SLOG_INFO("Mixed mode: set_ratio=" << cfg.setRatio << " -> " << numSetThreads << " set threads, "
                                           << numGetThreads << " get threads"
                                           << " (strategy=" << static_cast<int>(cfg.mixedKeyStrategy) << ")");
    }

    SLOG_INFO("Benchmark config: keys_per_round="
              << keysPerRound << ", threads=" << numThreads << ", data_size=" << dataSize << ", set_api=" << cfg.setApi
              << ", cleanup=" << cfg.cleanupMethod << ", is_get_mode=" << isGetMode << ", is_mixed_mode=" << isMixedMode
              << ", is_mset_mode=" << isMSetMode << ", is_mget_mode=" << isMGetMode);

    // --- Spawn child processes ---
    // children[0] = setChild, children[1] = getChild (optional), children[2] = delChild (optional)
    // Reserve to avoid reallocation (ChildProcess has pipe fds that must stay valid)
    std::vector<ChildProcess> children;
    children.reserve(3);
    size_t setChildIdx = 0;
    size_t getChildIdx = SIZE_MAX;  // invalid if not needed
    size_t delChildIdx = SIZE_MAX;

    // setChild: always needed
    children.push_back(SpawnChild(cfg, ROLE_SET, configPath));
    if (children.back().pid <= 0) {
        SLOG_ERROR("Failed to spawn setChild");
        return 1;
    }
    setChildIdx = children.size() - 1;

    // getChild: only if setClient != getClient (cross-node modes)
    if ((isGetMode || isMixedMode || isMGetMode) && NeedsSeparateGetChild(cfg.testMode)) {
        children.push_back(SpawnChild(cfg, ROLE_GET, configPath));
        if (children.back().pid <= 0) {
            SLOG_ERROR("Failed to spawn getChild");
            KillAllChildren(children);
            return 1;
        }
        getChildIdx = children.size() - 1;
    }

    // delChild: only if cleanup method is "del"
    if (cfg.cleanupMethod == "del") {
        children.push_back(SpawnChild(cfg, ROLE_DEL, configPath));
        if (children.back().pid <= 0) {
            SLOG_ERROR("Failed to spawn delChild");
            KillAllChildren(children);
            return 1;
        }
        delChildIdx = children.size() - 1;
    }

    // Wait for all children to initialize
    for (auto &cp : children) {
        if (!WaitForInit(cp)) {
            SLOG_ERROR("Child init failed, killing all children");
            KillAllChildren(children);
            return 1;
        }
    }
    SLOG_INFO("All " << children.size() << " child processes initialized");

    // --- Round loop ---
    BenchmarkStats stats;
    BenchmarkMetrics benchMetrics(cfg.outputDir);
    int64_t maxDurationMs = static_cast<int64_t>(cfg.durationSeconds) * 1000;
    auto benchStart = std::chrono::steady_clock::now();

    // Pre-populate get key space for independent strategy
    if (isMixedMode && cfg.mixedKeyStrategy == MixedKeyStrategy::INDEPENDENT) {
        SLOG_INFO("Pre-populating get keys (round 0)...");
        ResultMsg preRes{};
        if (!SendCommand(children[setChildIdx], CMD_RUN_SET, 0) || !RecvResult(children[setChildIdx], preRes)) {
            SLOG_ERROR("Pre-population failed");
            KillAllChildren(children);
            return 1;
        }
        SLOG_INFO("Pre-populated " << preRes.successCount << " get keys");
    }

    int startRound = 0;
    if (isMixedMode && cfg.mixedKeyStrategy == MixedKeyStrategy::INDEPENDENT) {
        startRound = 1;  // round 0 is pre-populated, skip deletion
    }

    for (int round = startRound; cfg.totalRounds == 0 || round < startRound + cfg.totalRounds; round++) {
        if (!gRunning)
            break;

        if (maxDurationMs > 0) {
            auto elapsed =
                std::chrono::duration_cast<std::chrono::milliseconds>(std::chrono::steady_clock::now() - benchStart)
                    .count();
            if (elapsed >= maxDurationMs)
                break;
        }

        SLOG_INFO("Round " << round << " starting");

        ResultMsg setRes{};
        ResultMsg getRes{};
        ResultMsg delRes{};
        double setPhaseMs = 0;
        double getPhaseMs = 0;
        double delPhaseMs = 0;

        if (isMixedMode) {
            // --- Mixed mode: concurrent set+get via dual child processes ---
            int getRound = GetRoundForGet(cfg.mixedKeyStrategy, round);
            bool skipGet = (getRound < 0);

            // Send Set command
            if (!SendCommand(children[setChildIdx], CMD_RUN_SET, round, numSetThreads)) {
                SLOG_ERROR("Set command failed (pipe error) in round " << round);
                break;
            }

            // Send Get command (skip for read_prev round 0)
            if (!skipGet) {
                if (!SendCommand(children[getChildIdx], CMD_RUN_GET, getRound, numGetThreads)) {
                    SLOG_ERROR("Get command failed (pipe error) in round " << round);
                    break;
                }
            }

            // Collect results — measure concurrent phase elapsed time
            auto mixedStart = std::chrono::steady_clock::now();
            if (!RecvResult(children[setChildIdx], setRes)) {
                SLOG_ERROR("Set result failed (pipe error) in round " << round);
                break;
            }
            if (!skipGet) {
                if (!RecvResult(children[getChildIdx], getRes)) {
                    SLOG_ERROR("Get result failed (pipe error) in round " << round);
                    break;
                }
            }
            auto mixedEnd = std::chrono::steady_clock::now();
            double mixedMs = std::chrono::duration<double, std::milli>(mixedEnd - mixedStart).count();
            setPhaseMs = mixedMs;
            if (!skipGet)
                getPhaseMs = mixedMs;

            stats.totalSet += setRes.successCount;
            stats.totalGet += getRes.successCount;
        } else if (isMGetMode) {
            // --- MGet mode: sequential MSet -> MGet (matching GET_* pattern) ---
            // MSet phase (write data first)
            auto msetStart = std::chrono::steady_clock::now();
            if (!SendCommand(children[setChildIdx], CMD_RUN_MSET, round, numSetThreads)
                || !RecvResult(children[setChildIdx], setRes)) {
                SLOG_ERROR("MSet phase failed (pipe error) in round " << round);
                break;
            }
            auto msetEnd = std::chrono::steady_clock::now();
            setPhaseMs = std::chrono::duration<double, std::milli>(msetEnd - msetStart).count();
            stats.totalSet += setRes.successCount;

            // MGet phase (read after write completes)
            auto mgetStart = std::chrono::steady_clock::now();
            if (!SendCommand(children[getChildIdx], CMD_RUN_MGET, round, numGetThreads)
                || !RecvResult(children[getChildIdx], getRes)) {
                SLOG_ERROR("MGet phase failed (pipe error) in round " << round);
                break;
            }
            auto mgetEnd = std::chrono::steady_clock::now();
            getPhaseMs = std::chrono::duration<double, std::milli>(mgetEnd - mgetStart).count();
            stats.totalGet += getRes.successCount;
        } else if (isMSetMode) {
            // --- MSet mode: MSet only (write-only, no get phase) ---
            auto msetStart = std::chrono::steady_clock::now();
            if (!SendCommand(children[setChildIdx], CMD_RUN_MSET, round)
                || !RecvResult(children[setChildIdx], setRes)) {
                SLOG_ERROR("MSet phase failed (pipe error) in round " << round);
                break;
            }
            auto msetEnd = std::chrono::steady_clock::now();
            setPhaseMs = std::chrono::duration<double, std::milli>(msetEnd - msetStart).count();
            stats.totalSet += setRes.successCount;
        } else {
            // --- Sequential mode: set -> get -> del ---
            // Set phase
            auto setStart = std::chrono::steady_clock::now();
            if (!SendCommand(children[setChildIdx], CMD_RUN_SET, round) || !RecvResult(children[setChildIdx], setRes)) {
                SLOG_ERROR("Set phase failed (pipe error) in round " << round);
                break;
            }
            auto setEnd = std::chrono::steady_clock::now();
            setPhaseMs = std::chrono::duration<double, std::milli>(setEnd - setStart).count();
            stats.totalSet += setRes.successCount;

            // Get phase
            if (isGetMode) {
                size_t getIdx = (getChildIdx != SIZE_MAX) ? getChildIdx : setChildIdx;
                auto getStart = std::chrono::steady_clock::now();
                if (!SendCommand(children[getIdx], CMD_RUN_GET, round) || !RecvResult(children[getIdx], getRes)) {
                    SLOG_ERROR("Get phase failed (pipe error) in round " << round);
                    break;
                }
                auto getEnd = std::chrono::steady_clock::now();
                getPhaseMs = std::chrono::duration<double, std::milli>(getEnd - getStart).count();
                stats.totalGet += getRes.successCount;
            }
        }

        // Del phase
        if (delChildIdx != SIZE_MAX) {
            // For read_prev: delay deletion by one round so get threads can read
            // the previous round's keys before they're deleted. Round N deletes
            // round N-1 (which was read by round N's get threads).
            int delRound = round;
            if (isMixedMode && cfg.mixedKeyStrategy == MixedKeyStrategy::READ_PREV) {
                delRound = round - 1;  // delete previous round's keys
            }
            if (delRound >= startRound) {
                auto delStart = std::chrono::steady_clock::now();
                if (!SendCommand(children[delChildIdx], CMD_RUN_DEL, delRound)
                    || !RecvResult(children[delChildIdx], delRes)) {
                    SLOG_ERROR("Del phase failed (pipe error) in round " << round);
                    break;
                }
                auto delEnd = std::chrono::steady_clock::now();
                delPhaseMs = std::chrono::duration<double, std::milli>(delEnd - delStart).count();
                stats.totalDel += delRes.successCount;
            }
        }

        double dataSizeBytes = static_cast<double>(dataSize);

        // Record set metrics
        {
            double qps = setPhaseMs > 0 ? setRes.successCount * 1000.0 / setPhaseMs : 0;
            double mbps = setPhaseMs > 0 ? (setRes.successCount * dataSizeBytes) / (setPhaseMs * 1024.0) : 0;
            benchMetrics.RecordPhase(round, "set", setRes.successCount, setRes.failureCount, setRes.avgMs, setRes.minMs,
                                     setRes.p50Ms, setRes.p90Ms, setRes.p99Ms, setRes.p999Ms, setRes.p9999Ms,
                                     setRes.maxMs, setRes.totalLatMs, setPhaseMs, qps, mbps);
        }

        // Record get metrics (mixed mode always has get; sequential only if isGetMode)
        if (isMixedMode || isGetMode) {
            double qps = getPhaseMs > 0 ? getRes.successCount * 1000.0 / getPhaseMs : 0;
            double mbps = getPhaseMs > 0 ? (getRes.successCount * dataSizeBytes) / (getPhaseMs * 1024.0) : 0;
            benchMetrics.RecordPhase(round, "get", getRes.successCount, getRes.failureCount, getRes.avgMs, getRes.minMs,
                                     getRes.p50Ms, getRes.p90Ms, getRes.p99Ms, getRes.p999Ms, getRes.p9999Ms,
                                     getRes.maxMs, getRes.totalLatMs, getPhaseMs, qps, mbps);
        }

        // Record del metrics
        if (cfg.cleanupMethod == "del") {
            double qps = delPhaseMs > 0 ? delRes.successCount * 1000.0 / delPhaseMs : 0;
            double mbps = delPhaseMs > 0 ? (delRes.successCount * dataSizeBytes) / (delPhaseMs * 1024.0) : 0;
            benchMetrics.RecordPhase(round, "del", delRes.successCount, delRes.failureCount, delRes.avgMs, delRes.minMs,
                                     delRes.p50Ms, delRes.p90Ms, delRes.p99Ms, delRes.p999Ms, delRes.p9999Ms,
                                     delRes.maxMs, delRes.totalLatMs, delPhaseMs, qps, mbps);
        }

        stats.roundsCompleted++;

        if (cfg.cleanupMethod == "ttl" && cfg.ttlSeconds > 0) {
            SLOG_INFO("Waiting for TTL " << cfg.ttlSeconds << "s...");
            std::this_thread::sleep_for(std::chrono::seconds(cfg.ttlSeconds));
        }

        SLOG_INFO("Round " << round << " complete: set=" << setRes.successCount << " get=" << getRes.successCount
                           << " del=" << delRes.successCount << " setMs=" << setPhaseMs << " getMs=" << getPhaseMs
                           << " delMs=" << delPhaseMs);

        bool hasMoreRounds = cfg.totalRounds == 0 || stats.roundsCompleted.load() < cfg.totalRounds;
        if (cfg.cleanupMethod == "del" && hasMoreRounds && gRunning) {
            auto elapsedMs =
                std::chrono::duration_cast<std::chrono::milliseconds>(std::chrono::steady_clock::now() - benchStart)
                    .count();
            int64_t waitMs = CalcRoundCleanupWaitMs(cfg.roundCleanupWaitMs, maxDurationMs, elapsedMs);
            if (waitMs > 0) {
                SLOG_INFO("Waiting " << waitMs << "ms after round cleanup...");
                std::this_thread::sleep_for(std::chrono::milliseconds(waitMs));
            }
        }
    }

    // --- Final cleanup for delayed-deletion strategies ---
    if (gRunning && delChildIdx != SIZE_MAX) {
        // read_prev: delete the last round's keys (skipped by delayed deletion)
        if (isMixedMode && cfg.mixedKeyStrategy == MixedKeyStrategy::READ_PREV && stats.roundsCompleted > 0) {
            int lastRound = startRound + stats.roundsCompleted - 1;
            ResultMsg finalDelRes{};
            SLOG_INFO("read_prev final cleanup: deleting round " << lastRound);
            if (SendCommand(children[delChildIdx], CMD_RUN_DEL, lastRound)) {
                if (!RecvResult(children[delChildIdx], finalDelRes)) {
                    SLOG_ERROR("read_prev final cleanup del phase failed (pipe error)");
                } else {
                    stats.totalDel += finalDelRes.successCount;
                }
            }
        }
        // independent: delete pre-populated round 0 keys
        if (isMixedMode && cfg.mixedKeyStrategy == MixedKeyStrategy::INDEPENDENT) {
            ResultMsg finalDelRes{};
            SLOG_INFO("independent final cleanup: deleting pre-populated round 0");
            if (SendCommand(children[delChildIdx], CMD_RUN_DEL, 0)) {
                if (!RecvResult(children[delChildIdx], finalDelRes)) {
                    SLOG_ERROR("independent final cleanup del phase failed (pipe error)");
                } else {
                    stats.totalDel += finalDelRes.successCount;
                }
            }
        }
    }

    // --- Shutdown children ---
    SLOG_INFO("Shutting down " << children.size() << " child processes");
    for (auto &cp : children) {
        ShutdownChild(cp);
    }

    benchMetrics.Flush();

    SLOG_INFO("Benchmark finished: rounds=" << stats.roundsCompleted.load() << ", set=" << stats.totalSet.load()
                                            << ", get=" << stats.totalGet.load() << ", del=" << stats.totalDel.load());
    return 0;
}

static bool WaitAfterClientInit(const Config &cfg)
{
    if (cfg.runMode != RunMode::PIPELINE || cfg.cuda.clientInitWaitSeconds == 0) return gRunning.load();
    SLOG_INFO("Waiting " << cfg.cuda.clientInitWaitSeconds
              << "s after KVClient init before starting metrics and pipeline requests");
    const auto deadline = std::chrono::steady_clock::now()
        + std::chrono::seconds(cfg.cuda.clientInitWaitSeconds);
    while (gRunning && std::chrono::steady_clock::now() < deadline) {
        std::this_thread::sleep_for(std::chrono::milliseconds(100));
    }
    SLOG_INFO("Client init wait " << (gRunning ? "completed" : "interrupted"));
    return gRunning.load();
}

static int RunServerMode(const Config &cfg)
{
    SetKvtestClientInitialized(false);
    SLOG_INFO("kvtest v" << BUILD_VERSION << " (commit: " << BUILD_COMMIT << ")");
    SLOG_INFO("Output directory: " << cfg.outputDir);

    // Apply CPU/NUMA affinity before creating any threads
    ApplyAffinityFromConfig(cfg.cpuAffinity, cfg.numaNode, cfg.randomNumaNode);

    const Status cudaStatus = kvtest::InitCudaWorkload(cfg);
    if (!cudaStatus.IsOk()) {
        SLOG_ERROR("CUDA workload init failed: " << cudaStatus.GetMsg());
        return 1;
    }
    // Destroy after server/workers/client; callbacks and libcudart stay loaded.
    const auto closeCuda = [](void *) { kvtest::CloseCudaWorkload(); };
    std::unique_ptr<void, decltype(closeCuda)> cudaCleanup(reinterpret_cast<void *>(1), closeCuda);

    SLOG_INFO("Initializing ServiceDiscovery...");

    auto sd = CreateBenchmarkServiceDiscovery(cfg);
    if (!sd) {
        return 1;
    }

    ConnectOptions connOpts;
    connOpts.serviceDiscovery = sd;
    connOpts.connectTimeoutMs = cfg.connectTimeoutMs;
    connOpts.requestTimeoutMs = cfg.requestTimeoutMs;
    connOpts.enableLocalCache = cfg.enableLocalCache;
    connOpts.dataPlacementPolicy = cfg.dataPlacementPolicy;
    connOpts.fastTransportMemSize = cfg.fastTransportMemSize;

    auto client = std::make_shared<KVClient>(connOpts);
    auto rc = InitKvtestClient(cfg, *client);
    if (!rc.IsOk()) {
        SLOG_ERROR("KVClient init failed: " << rc.GetMsg());
        return 1;
    }
    SLOG_INFO("KVClient initialized");
    SetKvtestClientInitialized(true);

    std::signal(SIGTERM, SignalHandler);
    std::signal(SIGINT, SignalHandler);
    std::signal(SIGPIPE, SIG_IGN);
    if (!WaitAfterClientInit(cfg)) return 0;
    rc = WarmupCudaPipeline(cfg, client);
    if (!rc.IsOk()) {
        SLOG_ERROR("CUDA pipeline warmup failed: " << rc.ToString());
        return 1;
    }
    if (!gRunning.load()) return 0;

    bool cacheMode = cfg.keyPoolSize > 0;
    MetricsCollector metrics(cfg.instanceId, cfg.metricsIntervalMs, cfg.outputDir, cacheMode, cfg.metricsFile);
    if (cfg.cuda.transferEnabled) metrics.EnableCudaMetrics();
    if (!cfg.targetQpsStages.empty()) {
        metrics.SetQpsStages(cfg.targetQpsStages, cfg.stageDurationSeconds);
    }
    metrics.Start();

    if (cacheMode) {
        SLOG_INFO("==== cache 模式日志字段说明 ====");
        SLOG_INFO("速率段(/s): cacheGetOrCreate=writer缓存Get(未命中则回填), "
                  << "getBuffer=单key Get(未启用mget), mGet=批量Get(启用mget), "
                  << "createBuffer/memoryCopy/setBuffer=未命中回填三步, "
                  << "cacheSetUpdate=命中时按概率re-Set");
        SLOG_INFO("速率段(reader): cacheGetOrFill_hit=命中, cacheGetOrFill_miss=未命中, "
                  << "cacheExist=未命中Exist检查, cacheSetFill=未命中回填Set");
        SLOG_INFO("队列段: out_q/in_q=notify出/入队深度, dropped=队列满丢弃, "
                  << "suppressed=生产者抑制, peer_cooldown_skipped/probe_skipped=peer冷却/探测跳过, "
                  << "cooling_peers=当前冷却窗口内的peer数(append流选reader/裁判时跳过它们)");
        SLOG_INFO("缓存段: pool=writer池大小, read_pool=reader池大小, "
                  << "max_seen=最大版本数(NX模式为0), hit_rate=窗口命中率, "
                  << "qps=当前目标QPS(动态QPS时)");
    }

    // Append relay flow (docs/append-flow-design.md §6): explain the periodic
    // INFO line once at startup so the metrics are self-describing in run.log.
    // Printed for writer, reader and hybrid — each emits a subset of these
    // counters.
    if (cfg.appendFlowEnabled) {
        SLOG_INFO("==== append 接力流日志字段说明 ====");
        SLOG_INFO("数据面(/s,有延迟分位): setStringView=本机writer写keyA(KVClient::Set), "
                  << "getBuffer=本机reader收到set-notify后读keyA(GetBuffer), "
                  << "append=reader读后向keyB追加suffix_size后缀(KVClient::Append, PR#2732), "
                  << "getAppendValue=judge收齐回音后对keyB聚合读并校验段数/段身份/内容(GetAppendValue)");
        SLOG_INFO("屏障级(/s,事件计数,延迟恒0): append_barrier_created=本机被指为裁判建屏障的轮数, "
                  << "fanout_triggered/fail_triggered/timeout_triggered=屏障三类触发"
                  << "(收齐fanout个成功回音/失败回音使fanout不可达/超时兜底), "
                  << "append_echo_failed=reader的get或append失败后发出的失败回音, "
                  << "append_echo_dropped=早于set-notify到达或屏障已消费的回音(丢弃不计), "
                  << "append_segments=每轮聚合读校验出的append段数(CSV中value列=total/S)");
        SLOG_INFO("节奏核对: 1个setStringView(一轮keyA) 对 notify_count个getBuffer+append(reader侧) "
                  << "对 1个getAppendValue(judge侧聚合读); append_barrier_created应约等于本机"
                  << "setStringView速率(裁判按轮均匀轮转), 明显偏高偏低=指派或回音链路异常; "
                  << "timeout_triggered占比高=成败回音丢失, 从notify dropped/cooldown计数排查");
        SLOG_INFO("队列段: out_q/in_q=notify出/入队深度, dropped=队列满丢弃, "
                  << "suppressed=生产者抑制, peer_cooldown_skipped/probe_skipped=peer冷却/探测跳过, "
                  << "cooling_peers=当前冷却窗口内的peer数(append流选reader/裁判时跳过它们)");
    }

    ControlServer server(cfg, client, metrics, gRunning);

    // Background CPU load (uneven-load testing): burns a controlled fraction
    // of the pod's CPU capacity for the whole run — runs in every mode; the
    // loader is inert without the bg_cpu_load config block.
    std::unique_ptr<DynamicCpuLoader> cpuLoader;
    if (cfg.bgCpuLoad.present) {
        cpuLoader = std::make_unique<DynamicCpuLoader>(cfg.bgCpuLoad.threadCount,
                                                       cfg.bgCpuLoad.cpuPercent);
    }

    // Cache mode: create CacheReader before the server starts accepting connections
    std::unique_ptr<CacheReader> cacheReader;
    if (cfg.keyPoolSize > 0 && cfg.role == "reader") {
        cacheReader = std::make_unique<CacheReader>(cfg, client, metrics);
        server.SetCacheReader(cacheReader.get());
    }

    server.Start();

    if (cpuLoader) {
        cpuLoader->Start();
    }

    if (cacheReader) {
        cacheReader->Start();
    }

    std::unique_ptr<KVWorker> worker;
    // Hybrid (docs/append-flow-design.md §2) runs the full KVWorker like a
    // writer; the NotifyDispatcher's barrier is armed and judge duty is
    // decided per set-notify (aggregator_instance_id), not here.
    if (cfg.role == "writer" || cfg.role == "hybrid") {
        worker = std::make_unique<KVWorker>(cfg, client, metrics);
        // Set the worker before Start (warmup) so that notify broadcasts that
        // arrive during warmup route to worker_->OnUpdateVersion instead of
        // falling through to the pipeline-mode notify_pipeline (getBuffer).
        server.SetWorker(worker.get());
        worker->Start();
    } else {
        SLOG_INFO("Reader mode: waiting for notifications...");
    }

    std::vector<uint64_t> prevCounts;
    auto prevTime = std::chrono::steady_clock::now();
    auto lastReport = prevTime;

    // 200ms sleep granularity so a SIGTERM stop is observed promptly (the
    // /stop RPC path reacts immediately; without this the TERM path would
    // keep the pipeline running for up to one 3s reporting interval).
    // Reporting/pool-adjust cadence stays at 3s.
    while (gRunning) {
        std::this_thread::sleep_for(std::chrono::milliseconds(200));
        auto now = std::chrono::steady_clock::now();
        // QPS stage / random-QPS resample is time-idempotent (only acts when
        // the configured interval has elapsed), so tick it on the 200ms loop
        // rather than the 3s reporting cadence for finer granularity.
        if (!cfg.targetQpsStages.empty()
            || (cfg.targetQpsMin > 0 && cfg.targetQpsMax > 0)) {
            if (worker) worker->AdvanceStage();
            if (cacheReader) cacheReader->AdvanceStage();
        }
        if (std::chrono::duration<double>(now - lastReport).count() < 3.0) {
            continue;
        }
        lastReport = now;
        double elapsedSec = std::chrono::duration<double>(now - prevTime).count();
        prevTime = now;

        auto snap = metrics.SnapshotCounts();
        if (prevCounts.size() != snap.size()) {
            prevCounts.resize(snap.size(), 0);
        }

        std::string rates;
        for (size_t i = 0; i < snap.size(); i++) {
            uint64_t delta = snap[i].count - prevCounts[i];
            double rate = elapsedSec > 0 ? delta / elapsedSec : 0;
            if (!rates.empty())
                rates += ", ";
            rates += snap[i].name + "=" + std::to_string(static_cast<int>(rate)) + "/s";
            prevCounts[i] = snap[i].count;
        }

        // Queue depths and notify loss
        size_t notifyOutQ = 0, notifyInQ = 0;
        uint64_t notifySuppressed = 0, notifyDropped = 0;
        size_t coolingPeers = 0;
        PeerNotifySkipCounts peerSkipped;
        if (worker) {
            notifyOutQ = worker->NotifyQueueSize();
            notifySuppressed = worker->NotifySuppressedCount();
            coolingPeers = worker->NotifyCoolingPeerCount();
            peerSkipped = worker->NotifyPeerSkipCounts();
        }
        notifyInQ = server.NotifyQueueSize();
        notifyDropped = server.NotifyDroppedCount();

        if (notifyOutQ > 1000) {
            SLOG_WARN("notify out queue backlog: " << notifyOutQ);
        }
        if (notifyInQ > 1000) {
            SLOG_WARN("notify in queue backlog: " << notifyInQ);
        }
        if (notifySuppressed > 0 || notifyDropped > 0 ||
            peerSkipped.cooldown > 0 || peerSkipped.recoveryProbe > 0) {
            SLOG_WARN("notify lost: suppressed=" << notifySuppressed
                      << " (producer skipped fan-out) dropped=" << notifyDropped
                      << " (queue bound hit) peer_cooldown_skipped=" << peerSkipped.cooldown
                      << " peer_probe_skipped=" << peerSkipped.recoveryProbe
                      << " (per-target ordinary notify) now_cooling_peers=" << coolingPeers
                      << " — receivers see less load than configured");
        }

        SLOG_INFO("[" << rates << "] "
                      << "[out_q=" << notifyOutQ << ", in_q=" << notifyInQ
                      << ", dropped=" << notifyDropped
                      << ", suppressed=" << notifySuppressed
                      << ", peer_cooldown_skipped=" << peerSkipped.cooldown
                      << ", peer_probe_skipped=" << peerSkipped.recoveryProbe
                      << ", cooling_peers=" << coolingPeers << "]"
                      << (cacheMode ? (" [pool=" + std::to_string(worker ? worker->CurrentPoolSize() : 0)
                                       + ", read_pool=" + std::to_string(cacheReader ? cacheReader->KeyPoolSize()
                                                                                   : (worker ? worker->KeyPoolSize() : 0))
                                       + ", max_seen=" + std::to_string(cacheReader ? cacheReader->MaxSeenVersionSize()
                                                                                   : (worker ? worker->MaxSeenVersionSize() : 0))
                                       + ", hit_rate=" + std::to_string(metrics.RecentHitRate()) + "]")
                                    : "")
                      << ((!cfg.targetQpsStages.empty()
                           || (cfg.targetQpsMin > 0 && cfg.targetQpsMax > 0))
                              ? (" [qps=" + std::to_string(
                                     worker ? worker->CurrentTargetQps()
                                            : (cacheReader ? cacheReader->CurrentTargetQps() : 0)) + "]")
                              : ""));

        if (worker && cfg.targetHitRate > 0.0) {
            worker->AdjustPoolSize();
        }
    }

    SLOG_INFO("Shutting down...");

    // SIGTERM stop: apply the same immediate stops the /stop handler would
    // have done (drop queued notify tasks + flip the writer/cache loop
    // flags), on the main thread — the signal handler only flips atomics
    // because StopNow/RequestStop take mutexes and are not
    // async-signal-safe. Without this the TERM path keeps issuing Set/Get
    // through the 3s pre-drain window that the /stop path skips.
    if (gStopRequested) {
        if (cacheReader)
            cacheReader->RequestStop();
        if (worker)
            worker->RequestStop();
        server.StopNow();
    }

    // The /stop handler already flipped every stop flag and dropped queued
    // tasks, so no new Set/Get is issued. Teardown order:
    //   0) metrics first, before the pre-drain wait: MetricsCollector::Stop()
    //      joins the flush thread, which can be mid-sleep for up to one
    //      interval (3s), and run_summary.txt / the last CSV segment must be
    //      on disk before the supervisor's SIGKILL (--stop-timeout default
    //      5s) — joined here they land at worst ~3.2s after TERM. Trade-off:
    //      in-flight RPCs that only complete during the drain below no
    //      longer count into the summary / last CSV segment (near-zero at
    //      the default request_timeout_ms=20ms; large-timeout configs lose
    //      those few seconds of tail) — the trade for the summary always
    //      landing.
    //   1) pre-join wait: let in-flight RPCs finish naturally (each returns
    //      within request_timeout_ms) so Stop() joins an already-exited set
    //      of threads instead of blocking on mid-flight RPCs;
    //   2) post-join wait: after client teardown, give the worker side /
    //      SDK connections a grace window to observe the close before the
    //      process exits.
    constexpr int kPreStopDelaySeconds = 3;
    constexpr int kPostStopDelaySeconds = 2;
    metrics.Stop();
    if (cpuLoader) {
        // Stop the background load before the pre-drain wait so in-flight
        // RPCs finish (and the final flush window runs) on a quiet CPU.
        cpuLoader->Stop();
    }
    SLOG_INFO("Waiting " << kPreStopDelaySeconds
              << "s for in-flight operations to complete before join...");
    std::this_thread::sleep_for(std::chrono::seconds(kPreStopDelaySeconds));

    if (cacheReader)
        cacheReader->Stop();
    if (worker)
        worker->Stop();
    if (worker && worker->StuckPipelineThreads() > 0) {
        // A pipeline thread is wedged mid-RPC and was detached by Stop():
        // it still touches the worker's members (cfg_/client_/key pool) —
        // and metrics_, which is a reference into main()'s stack frame.
        // Destroying the KVWorker now would be a use-after-free, and
        // leaking the worker alone is not enough: the detached thread also
        // reaches the stack-allocated MetricsCollector. Drop ownership on
        // purpose and terminate with _Exit, which skips every further
        // destructor — worker heap AND the stack below — the same outcome
        // the supervisor's SIGKILL would produce, only immediately and
        // without freeing memory the in-flight RPC still uses. Flush
        // logs first: _Exit skips stream/static-destructor flushing and
        // the cout/cerr buffers may still hold partial lines.
        SLOG_WARN(worker->StuckPipelineThreads()
                  << " pipeline thread(s) stuck in an in-flight RPC; "
                     "leaking the worker and exiting without teardown");
        (void)worker.release();
        std::cout.flush();
        std::cerr.flush();
        std::fflush(nullptr);
        std::_Exit(0);
    }
    server.Stop();

    SLOG_INFO("Waiting " << kPostStopDelaySeconds
              << "s after teardown for connection cleanup...");
    std::this_thread::sleep_for(std::chrono::seconds(kPostStopDelaySeconds));

    SLOG_INFO("Shutdown complete");
    return 0;
}

static int StopMode(const Config &cfg)
{
    if (cfg.peers.empty()) {
        std::cerr << "No peers in config" << std::endl;
        return 1;
    }
    int ok = StopAllPeers(cfg.peers);
    return (ok == static_cast<int>(cfg.peers.size())) ? 0 : 1;
}

int main(int argc, char *argv[])
{
    if (IsBenchmarkChildInvocation(argc, argv)) {
        return RunBenchmarkChild(argc, argv);
    }

    for (int i = 1; i < argc; i++) {
        std::string arg = argv[i];
        if (arg == "--version" || arg == "-v") {
            std::cout << "kvtest " << BUILD_VERSION << " (commit: " << BUILD_COMMIT << ")" << std::endl;
            std::cout << "jemalloc_prof_supported=" << (JemallocProfSupported() ? "true" : "false") << std::endl;
            return 0;
        }
    }

    if (argc < 2) {
        std::cerr << "Usage: " << argv[0] << " [--stop|--version] <config.json>\n";
        return 1;
    }

    bool stopMode = false;
    std::string configPath;

    for (int i = 1; i < argc; i++) {
        std::string arg = argv[i];
        if (arg == "--stop") {
            stopMode = true;
        } else if (arg != "--version" && arg != "-v") {
            configPath = arg;
        }
    }

    Config cfg;
    if (!LoadConfig(configPath, cfg)) {
        return 1;
    }

    if (stopMode) {
        return StopMode(cfg);
    }

    // Redirect std::cout/std::cerr into outputDir/run.log via rdbuf
    // dup2/freopen don't work reliably with libstdc++ buffered streams.
    // Using a static ofstream ensures the object outlives main's scope.
    static std::ofstream logStream(cfg.outputDir + "/run.log", std::ios::app);
    if (logStream.is_open()) {
        std::cout.rdbuf(logStream.rdbuf());
        std::cerr.rdbuf(logStream.rdbuf());
    }

    std::cout << "jemalloc_prof_supported=" << (JemallocProfSupported() ? "true" : "false") << std::endl;

    if (cfg.runMode == RunMode::BENCHMARK) {
        // Log to terminal BEFORE redirect takes effect for SLOG (SLOG uses std::cout)
        // This printf goes to the original fd 1, not the redirected rdbuf
        fprintf(stderr, "[INFO] Entering benchmark mode, detailed logs: %s/run.log\n", cfg.outputDir.c_str());
        if (IsInterfaceBenchmarkMode(cfg.testMode)) {
            std::signal(SIGTERM, SignalHandler);
            std::signal(SIGINT, SignalHandler);
            signal(SIGPIPE, SIG_IGN);
            return RunInterfaceBenchmark(cfg, configPath, gRunning);
        }
        return RunBenchmarkMode(cfg, configPath);
    }

    return RunServerMode(cfg);
}
