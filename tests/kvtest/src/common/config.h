#pragma once

#include <string>
#include <vector>
#include <cstdint>
#include <optional>

#include <datasystem/utils/connection.h>

struct NodeInfo {
    std::string host;
    int port = 9000;
    int instanceId = 0;
    std::string role;  // "writer", "reader" or "hybrid", empty = same as local role
};

// Look up a node's instance_id by its control address (host + listen port).
// Returns -1 when the nodes list has no such entry (e.g. a hand-written peers
// URL that is not in nodes); callers treat that as "cannot assign".
inline int FindInstanceId(const std::vector<NodeInfo> &nodes, const std::string &host, int port)
{
    for (const auto &n : nodes) {
        if (n.port == port && n.host == host) {
            return n.instanceId;
        }
    }
    return -1;
}

enum class TestMode {
    NONE = 0,
    SET_LOCAL,
    SET_REMOTE,
    GET_LOCAL,
    GET_CROSS_NODE,
    GET_REMOTE_DIRECT,
    GET_REMOTE_CROSS,
    MIXED_LOCAL_SET_GET,
    MIXED_REMOTE_SET_GET,
    MIXED_LOCAL_SET_CROSS_GET,
    MIXED_REMOTE_SET_REMOTE_CROSS_GET,
    MSET_LOCAL,
    MSET_REMOTE,
    MGET_LOCAL,
    MGET_CROSS_NODE,
    MGET_REMOTE_DIRECT,
    MGET_REMOTE_CROSS,
};

enum class MixedKeyStrategy { SAME_KEYS = 0, READ_PREV = 1, INDEPENDENT = 2 };

enum class RunMode { PIPELINE, CACHE, BENCHMARK };

constexpr int DEFAULT_ROUND_CLEANUP_WAIT_MS = 3000;

// Default cap for the key-pool size — both the writer's monotonic growth and
// the reader's present-key pool. Configurable via max_key_pool_size; this is
// the temporary default while observing the real working-set size.
inline constexpr uint64_t kMaxPoolSize = 5000000;

TestMode ParseTestMode(const std::string &s);
bool NeedsRemoteWorker(TestMode mode);
bool IsGetMode(TestMode mode);
bool IsMixedMode(TestMode mode);
bool IsMSetMode(TestMode mode);
bool IsMGetMode(TestMode mode);
std::optional<MixedKeyStrategy> ParseMixedKeyStrategy(const std::string &s);
std::optional<RunMode> ParseRunMode(const std::string &s);

struct Config {
    struct CudaOptions {
        bool transferEnabled = false;
        bool pin = true;
        int deviceId = 0;
        int clientInitWaitSeconds = 0;
        std::string runtimeLibrary;
    } cuda;
    RunMode runMode = RunMode::PIPELINE;
    int instanceId = 0;
    int listenPort = 9000;
    std::string coordinatorAddress;
    std::string jfAddress;                          // JF mock address, when set use JF discovery
    std::string jfService = "kvcache_coordinator";  // JF service name
    std::string clusterName = "";
    std::string hostIdEnvName = "HOST_IP";
    int32_t connectTimeoutMs = 1000;
    int32_t requestTimeoutMs = 20;
    uint64_t fastTransportMemSize = 512ULL * 1024 * 1024;  // 512MB default
    std::vector<uint64_t> dataSizes;                       // parsed bytes
    uint32_t ttlSeconds = 0;                               // from set_param.ttl_second, 0 = no expiry
    int targetQps = 100;                                   // 0 = unlimited
    std::vector<int> targetQpsStages;                      // QPS stages (empty = single fixed QPS)
    int stageDurationSeconds = 0;                          // seconds per stage, 0 = disabled
    int targetQpsMin = 0;                                  // random QPS lower bound (0 = disabled)
    int targetQpsMax = 0;                                  // random QPS upper bound (0 = disabled)
    int randomQpsIntervalSeconds = 1;                      // re-sample random QPS every N seconds
    int numThreads = 4;        // write threads in pipeline mode
    int numTotalThreads = 16;  // total read and write threads in pipeline mode
    int notifyCount = 10;
    int notifyIntervalUs = 0;               // delay between peer notifications in microseconds, 0 = parallel
    size_t notifyQueueMax = 65536;          // cap on pending notify tasks per pool, 0 = unbounded
    bool enableJitter = true;               // randomize sleep to stagger requests
    bool enableLocalCache = false;          // enable SDK client local cache, default false
    std::optional<uint32_t> urmaSendLaneCountPerPeer;
    std::optional<uint32_t> urmaWrTokenCapacity;
    std::optional<uint32_t> urmaWrTokenWaitUs;
    std::optional<uint32_t> urmaWrTokenRecoveryTimeoutMs;
    datasystem::DataPlacementPolicy dataPlacementPolicy = datasystem::DataPlacementPolicy::PREFERRED_META_OWNER;
    int batchKeysCount = 1;  // batch 操作的 key 数量，1 = 单 key 兼容
    int msetBatchSize = 8;   // keys per MSet call
    int mgetBatchSize = 8;   // keys per MGet call

    // Probabilistic mGet batch sizing. When enabled (singleProb < 1.0), a Get
    // samples a target batch size: with probability singleProb it is 1, otherwise
    // uniformly drawn from [minBatch, maxBatch]. Used by cache-mode Get (writer
    // + reader, which sample a batch of keys directly) and by the pipeline
    // reader-side notify-driven mGet (C2 non-blocking variant, where the actual
    // batch is min(target, pending queue depth)). Defaults preserve legacy
    // behavior (always 1).
    struct MgetSizeDistribution {
        bool enabled = false;
        double singleProb = 1.0;
        int minBatch = 2;
        int maxBatch = 5;
        size_t pendingQueueMax = 65536;  // 0 = unbounded
    } mgetSizeDist;
    int metricsIntervalMs = 3000;
    std::string metricsFile;  // resolved in LoadConfig: outputDir_/latency_timeseries.csv
    std::string outputDir;    // e.g. metrics_192.168.1.10_20260519_171440
    std::vector<NodeInfo> nodes;
    std::vector<std::string> peers;  // from config or auto-generated from nodes
    // Pipeline fields
    // writer | reader | hybrid. hybrid = homogeneous append deployment: every
    // instance runs KVWorker (writer), the notify pipeline (reader) and the
    // rotating judge assigned per round by the writer's set-notify
    // (docs/append-flow-design.md §2).
    std::string role = "writer";
    std::vector<std::string> pipeline = { "setStringView" };
    std::vector<std::string> notifyPipeline = { "getBuffer" };
    // ---- Append relay flow (docs/append-flow-design.md §5.1) ----
    // Reader-side Append parameters; writer only reads suffix_size to fill the
    // set-notify. present=false (block absent) keeps the flow fully disabled.
    struct AppendParamCfg {
        uint64_t suffixSize = 0;         // 0 = use the notify size (keyA size)
        uint32_t ttlSecond = 0;          // 0 = inherit set_param.ttl_second
        bool isUpdateTtl = false;
        // NONE_L2_CACHE | NONE_L2_CACHE_EVICT. Defaults to EVICT to match the
        // writer-side Set paths (WarmupSet/notify pipelines hard-code it);
        // configure "NONE_L2_CACHE" for the non-evictable legacy behavior.
        std::string writeMode = "NONE_L2_CACHE_EVICT";
        uint32_t initialCapacityBytes = 0;
        uint64_t maxTotalSizeBytes = 0;  // 0 = SDK built-in default
        bool present = false;
    } appendParam;
    // Aggregator-side barrier settings. fanout=0 (unset) means participants =
    // the number of notified readers, i.e. the strict barrier.
    struct AppendDoneCfg {
        uint32_t fanout = 0;
        uint32_t timeoutMs = 2000;
        bool present = false;
    } appendDone;
    // Background CPU load (uneven-load testing): a DynamicCpuLoader burns
    // cpuPercent of the pod's CPU capacity with threadCount worker threads
    // for the whole run. present=false (block absent) keeps the loader
    // inert — legacy configs are unaffected.
    struct BgCpuLoadCfg {
        int threadCount = 0;
        double cpuPercent = 0.0;
        bool present = false;
    } bgCpuLoad;
    // notify_pipeline contains the "append" op → the relay flow is engaged.
    bool appendFlowEnabled = false;
    std::string cpuAffinity;  // optional, e.g. "0-7" or "0,2,4,6", empty = auto-detect
    int numaNode = -1;        // NUMA node to bind, -1 = disabled, non-negative = bind to that node
    bool randomNumaNode =
        false;  // true = let kvtest pick a NUMA node at random at startup; mutually exclusive with numaNode >= 0
    // Cache mode fields
    int keyPoolSize = 0;             // 0 = disabled (normal pipeline mode)
    int inferenceDelayMs = 0;        // simulate inference delay on cache miss
    int warmupRetryCount = 3;        // retries per warmup key
    int warmupRetryDelayMs = 1000;   // delay between retries
    int warmupTimeoutSeconds = 300;  // Reader wait timeout for all Writer warmups
    int maxKeyPoolSize = 0;          // 0 = auto (kMaxPoolSize = 5M); shared by writer growth + reader pool
    double targetHitRate = 0.8;      // target cache hit rate; 0 = fixed pool, 0.01-1.0 = auto-adjust
    double cacheUpdateProb = 0.1;    // probability to re-Set a versioned value on cache hit, [0.0, 1.0]
    // Cache mode: use SetParam.existence = NX (write only when absent; a
    // repeated Set of an existing key is a no-op that keeps the value). With NX
    // the version stamp no longer proves a write took effect, so the version
    // check / update broadcast are skipped. Default true.
    bool setNx = true;
    double hotKeyRatio = 0.0;        // hot-set fraction of the key pool, (0.0, 1.0], 0 = uniform (disabled)
    double hotAccessProb = 0.0;      // probability to draw from the hot set, [0.0, 1.0], 0 = uniform (disabled)
    // Benchmark mode fields (test_mode != NONE)
    TestMode testMode = TestMode::NONE;
    int workerMemoryMb = 0;
    int numClients = 1;
    int durationSeconds = 0;
    int totalRounds = 0;
    int roundCleanupWaitMs = DEFAULT_ROUND_CLEANUP_WAIT_MS;
    std::string setApi = "string_view";
    std::string cleanupMethod = "del";
    struct {
        std::string host;
        int port = 31501;
    } remoteWorker;
    // Mixed workload fields
    double setRatio = 0.5;
    MixedKeyStrategy mixedKeyStrategy = MixedKeyStrategy::SAME_KEYS;
    // Data verification (pipeline/cache get paths). Default preserves legacy
    // behavior: size-only check that does not fail the op.
    std::string verifyLevel = "size";              // off | size | sample | full
    uint64_t verifySampleBytes = 4096;             // per-segment sample length
    uint64_t verifySampleStepBytes = 1024 * 1024;  // distance between sample segment starts
    bool verifyFailOp = false;                     // true = verify failure fails the op

    int NumReadThreads() const { return numTotalThreads - numThreads; }

    /** @brief Whether get_remote_direct should discover its worker dynamically. */
    bool ShouldUseServiceDiscoveryForRemoteDirect() const
    {
        return testMode == TestMode::GET_REMOTE_DIRECT && remoteWorker.host.empty();
    }

    /**
     * @brief Whether set_remote should discover and pin one remote Worker.
     * @return True when no explicit remote Worker is configured.
     */
    bool ShouldDiscoverRemoteWorkerForSet() const
    {
        return testMode == TestMode::SET_REMOTE && remoteWorker.host.empty();
    }
};

// Parse "8MB" -> 8388608, "512KB" -> 524288, "1024" -> 1024
uint64_t ParseSize(const std::string &str);

/**
 * @brief Load kvtest configuration from a JSON file.
 * @param[in] path Configuration file path.
 * @param[out] cfg Parsed configuration.
 * @param[in] outputDirOverride Optional resolved output directory inherited by a benchmark child.
 * @return True on success.
 */
bool LoadConfig(const std::string &path, Config &cfg, const std::string &outputDirOverride = "");

bool ValidateCudaConfig(const Config &cfg, std::string &error);
