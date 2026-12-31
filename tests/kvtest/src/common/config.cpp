#include "config.h"
#include "vendor/nlohmann_json.hpp"
#include <algorithm>
#include <fstream>
#include <sstream>
#include <cstring>
#include <filesystem>
#include <iomanip>
#include <chrono>
#include <limits>
#include "simple_log.h"

using json = nlohmann::json;

TestMode ParseTestMode(const std::string &s)
{
    if (s == "set_local")
        return TestMode::SET_LOCAL;
    if (s == "set_remote")
        return TestMode::SET_REMOTE;
    if (s == "get_local")
        return TestMode::GET_LOCAL;
    if (s == "get_cross_node")
        return TestMode::GET_CROSS_NODE;
    if (s == "get_remote_direct")
        return TestMode::GET_REMOTE_DIRECT;
    if (s == "get_remote_cross")
        return TestMode::GET_REMOTE_CROSS;
    if (s == "mixed_local_set_get")
        return TestMode::MIXED_LOCAL_SET_GET;
    if (s == "mixed_remote_set_get")
        return TestMode::MIXED_REMOTE_SET_GET;
    if (s == "mixed_local_set_cross_get")
        return TestMode::MIXED_LOCAL_SET_CROSS_GET;
    if (s == "mixed_remote_set_remote_cross_get")
        return TestMode::MIXED_REMOTE_SET_REMOTE_CROSS_GET;
    if (s == "mset_local")
        return TestMode::MSET_LOCAL;
    if (s == "mset_remote")
        return TestMode::MSET_REMOTE;
    if (s == "mget_local")
        return TestMode::MGET_LOCAL;
    if (s == "mget_cross_node")
        return TestMode::MGET_CROSS_NODE;
    if (s == "mget_remote_direct")
        return TestMode::MGET_REMOTE_DIRECT;
    if (s == "mget_remote_cross")
        return TestMode::MGET_REMOTE_CROSS;
    return TestMode::NONE;
}

bool NeedsRemoteWorker(TestMode mode)
{
    return mode == TestMode::GET_CROSS_NODE || mode == TestMode::GET_REMOTE_CROSS
           || mode == TestMode::MIXED_REMOTE_SET_GET
           || mode == TestMode::MIXED_LOCAL_SET_CROSS_GET || mode == TestMode::MIXED_REMOTE_SET_REMOTE_CROSS_GET
           || mode == TestMode::MSET_REMOTE || mode == TestMode::MGET_CROSS_NODE || mode == TestMode::MGET_REMOTE_DIRECT
           || mode == TestMode::MGET_REMOTE_CROSS;
}

bool IsGetMode(TestMode mode)
{
    return mode == TestMode::GET_LOCAL || mode == TestMode::GET_CROSS_NODE || mode == TestMode::GET_REMOTE_DIRECT
           || mode == TestMode::GET_REMOTE_CROSS || mode == TestMode::MGET_LOCAL || mode == TestMode::MGET_CROSS_NODE
           || mode == TestMode::MGET_REMOTE_DIRECT || mode == TestMode::MGET_REMOTE_CROSS;
}

bool IsMixedMode(TestMode mode)
{
    return mode == TestMode::MIXED_LOCAL_SET_GET || mode == TestMode::MIXED_REMOTE_SET_GET
           || mode == TestMode::MIXED_LOCAL_SET_CROSS_GET || mode == TestMode::MIXED_REMOTE_SET_REMOTE_CROSS_GET;
}

bool IsMSetMode(TestMode mode)
{
    return mode == TestMode::MSET_LOCAL || mode == TestMode::MSET_REMOTE;
}

bool IsMGetMode(TestMode mode)
{
    return mode == TestMode::MGET_LOCAL || mode == TestMode::MGET_CROSS_NODE || mode == TestMode::MGET_REMOTE_DIRECT
           || mode == TestMode::MGET_REMOTE_CROSS;
}

std::optional<MixedKeyStrategy> ParseMixedKeyStrategy(const std::string &s)
{
    if (s == "same_keys")
        return MixedKeyStrategy::SAME_KEYS;
    if (s == "read_prev")
        return MixedKeyStrategy::READ_PREV;
    if (s == "independent")
        return MixedKeyStrategy::INDEPENDENT;
    return std::nullopt;
}

std::optional<RunMode> ParseRunMode(const std::string &s)
{
    if (s == "pipeline")
        return RunMode::PIPELINE;
    if (s == "cache")
        return RunMode::CACHE;
    if (s == "benchmark")
        return RunMode::BENCHMARK;
    return std::nullopt;
}

std::optional<datasystem::DataPlacementPolicy> ParseDataPlacementPolicy(const std::string &s)
{
    if (s == "PREFERRED_SAME_NODE")
        return datasystem::DataPlacementPolicy::PREFERRED_SAME_NODE;
    if (s == "REQUIRED_SAME_NODE")
        return datasystem::DataPlacementPolicy::REQUIRED_SAME_NODE;
    if (s == "PREFERRED_META_OWNER")
        return datasystem::DataPlacementPolicy::PREFERRED_META_OWNER;
    return std::nullopt;
}

uint64_t ParseSize(const std::string &str)
{
    if (str.empty())
        return 0;

    char *end = nullptr;
    double val = std::strtod(str.c_str(), &end);
    if (end == str.c_str())
        return 0;
    if (val < 0 || val == HUGE_VAL || val == -HUGE_VAL) {
        SLOG_WARN("ParseSize: invalid value '" << str << "', treating as 0");
        return 0;
    }

    std::string unit(end);
    uint64_t multiplier = 1;
    if (unit == "GB" || unit == "gb")
        multiplier = 1024ULL * 1024 * 1024;
    else if (unit == "MB" || unit == "mb")
        multiplier = 1024ULL * 1024;
    else if (unit == "KB" || unit == "kb")
        multiplier = 1024ULL;
    else if (unit == "B" || unit == "b" || unit.empty())
        multiplier = 1;

    return static_cast<uint64_t>(val * multiplier);
}

bool LoadConfig(const std::string &path, Config &cfg, const std::string &outputDirOverride)
{
    std::ifstream f(path);
    if (!f.is_open()) {
        SLOG_ERROR("Cannot open config file: " << path);
        return false;
    }

    bool numThreadsExplicit = false;
    bool numTotalThreadsExplicit = false;
    try {
        json j = json::parse(f);

        if (j.contains("instance_id"))
            cfg.instanceId = j["instance_id"];
        if (j.contains("listen_port"))
            cfg.listenPort = j["listen_port"];
        if (j.contains("coordinator_address"))
            cfg.coordinatorAddress = j["coordinator_address"];
        if (j.contains("jf_address"))
            cfg.jfAddress = j["jf_address"];
        if (j.contains("jf_service"))
            cfg.jfService = j["jf_service"].get<std::string>();
        if (j.contains("cluster_name"))
            cfg.clusterName = j["cluster_name"];
        if (j.contains("host_id_env_name"))
            cfg.hostIdEnvName = j["host_id_env_name"];
        if (j.contains("connect_timeout_ms"))
            cfg.connectTimeoutMs = j["connect_timeout_ms"];
        if (j.contains("fast_transport_mem_size")) {
            const auto &ftm = j["fast_transport_mem_size"];
            cfg.fastTransportMemSize = ftm.is_string() ? ParseSize(ftm.get<std::string>()) : ftm.get<uint64_t>();
        }
        if (j.contains("target_qps")) {
            if (j["target_qps"].is_array()) {
                for (auto &v : j["target_qps"]) {
                    cfg.targetQpsStages.push_back(v.get<int>());
                }
                if (!cfg.targetQpsStages.empty()) {
                    cfg.targetQps = cfg.targetQpsStages[0];
                }
            } else {
                cfg.targetQps = j["target_qps"].get<int>();
            }
        }
        if (j.contains("stage_duration_seconds")) {
            cfg.stageDurationSeconds = j["stage_duration_seconds"];
        }
        if (j.contains("target_qps_min")) {
            cfg.targetQpsMin = j["target_qps_min"].get<int>();
        }
        if (j.contains("target_qps_max")) {
            cfg.targetQpsMax = j["target_qps_max"].get<int>();
        }
        if (j.contains("random_qps_interval_seconds")) {
            cfg.randomQpsIntervalSeconds = j["random_qps_interval_seconds"].get<int>();
        }
        numThreadsExplicit = j.contains("num_threads");
        numTotalThreadsExplicit = j.contains("num_total_threads");
        if (numThreadsExplicit)
            cfg.numThreads = j["num_threads"];
        if (numTotalThreadsExplicit)
            cfg.numTotalThreads = j["num_total_threads"];
        if (j.contains("notify_count"))
            cfg.notifyCount = j["notify_count"];
        if (j.contains("notify_interval_us"))
            cfg.notifyIntervalUs = j["notify_interval_us"];
        if (j.contains("notify_queue_max"))
            cfg.notifyQueueMax = j["notify_queue_max"];
        if (j.contains("enable_jitter"))
            cfg.enableJitter = j["enable_jitter"];
        if (j.contains("batch_keys_count"))
            cfg.batchKeysCount = j["batch_keys_count"];
        if (j.contains("mset_batch_size"))
            cfg.msetBatchSize = j["mset_batch_size"];
        if (j.contains("mget_batch_size"))
            cfg.mgetBatchSize = j["mget_batch_size"];
        if (j.contains("mget_size_distribution")) {
            const auto &d = j["mget_size_distribution"];
            if (!d.is_object()) {
                SLOG_ERROR("mget_size_distribution must be an object");
                return false;
            }
            if (d.contains("single_prob"))
                cfg.mgetSizeDist.singleProb = d["single_prob"].get<double>();
            if (d.contains("min_batch"))
                cfg.mgetSizeDist.minBatch = d["min_batch"].get<int>();
            if (d.contains("max_batch"))
                cfg.mgetSizeDist.maxBatch = d["max_batch"].get<int>();
            if (d.contains("pending_queue_max"))
                cfg.mgetSizeDist.pendingQueueMax = d["pending_queue_max"].get<size_t>();
            // enabled is derived: any non-trivial probability activates it
            cfg.mgetSizeDist.enabled = cfg.mgetSizeDist.singleProb < 1.0;
        }
        if (j.contains("cpu_affinity"))
            cfg.cpuAffinity = j["cpu_affinity"].get<std::string>();
        if (j.contains("numa_node"))
            cfg.numaNode = j["numa_node"].get<int>();
        if (j.contains("random_numa_node"))
            cfg.randomNumaNode = j["random_numa_node"].get<bool>();
        if (j.contains("key_pool_size"))
            cfg.keyPoolSize = j["key_pool_size"];
        if (j.contains("inference_delay_ms"))
            cfg.inferenceDelayMs = j["inference_delay_ms"];
        if (j.contains("warmup_retry_count"))
            cfg.warmupRetryCount = j["warmup_retry_count"];
        if (j.contains("warmup_retry_delay_ms"))
            cfg.warmupRetryDelayMs = j["warmup_retry_delay_ms"];
        if (j.contains("warmup_timeout_seconds"))
            cfg.warmupTimeoutSeconds = j["warmup_timeout_seconds"];
        if (j.contains("max_key_pool_size"))
            cfg.maxKeyPoolSize = j["max_key_pool_size"];
        if (j.contains("target_hit_rate"))
            cfg.targetHitRate = j["target_hit_rate"];
        if (j.contains("cache_update_prob"))
            cfg.cacheUpdateProb = j["cache_update_prob"].get<double>();
        if (j.contains("set_nx"))
            cfg.setNx = j["set_nx"].get<bool>();
        if (j.contains("hot_key_ratio"))
            cfg.hotKeyRatio = j["hot_key_ratio"].get<double>();
        if (j.contains("hot_access_prob"))
            cfg.hotAccessProb = j["hot_access_prob"].get<double>();
        if (j.contains("metrics_interval_ms"))
            cfg.metricsIntervalMs = j["metrics_interval_ms"];
        if (j.contains("metrics_file"))
            cfg.metricsFile = j["metrics_file"];
        if (j.contains("output_dir"))
            cfg.outputDir = j["output_dir"].get<std::string>();
        if (j.contains("client_config")) {
            const auto &clientConfig = j["client_config"];
            if (!clientConfig.is_object()) {
                SLOG_ERROR("client_config must be an object");
                return false;
            }
            if (clientConfig.contains("urma_send_lane_count_per_peer")) {
                const auto &laneCount = clientConfig["urma_send_lane_count_per_peer"];
                if (!laneCount.is_number_unsigned()) {
                    SLOG_ERROR("client_config.urma_send_lane_count_per_peer must be a positive integer");
                    return false;
                }
                const auto value = laneCount.get<uint64_t>();
                if (value == 0 || value > std::numeric_limits<uint32_t>::max()) {
                    SLOG_ERROR("client_config.urma_send_lane_count_per_peer is outside the uint32 range");
                    return false;
                }
                cfg.urmaSendLaneCountPerPeer = static_cast<uint32_t>(value);
            }
            if (clientConfig.contains("urma_wr_token_capacity")) {
                const auto &capacity = clientConfig["urma_wr_token_capacity"];
                if (!capacity.is_number_unsigned()) {
                    SLOG_ERROR("client_config.urma_wr_token_capacity must be a non-negative integer");
                    return false;
                }
                const auto value = capacity.get<uint64_t>();
                if (value > 65536) {
                    SLOG_ERROR("client_config.urma_wr_token_capacity is outside the range [0, 65536]");
                    return false;
                }
                cfg.urmaWrTokenCapacity = static_cast<uint32_t>(value);
            }
            if (clientConfig.contains("urma_wr_token_wait_us")) {
                const auto &waitUs = clientConfig["urma_wr_token_wait_us"];
                if (!waitUs.is_number_unsigned()) {
                    SLOG_ERROR("client_config.urma_wr_token_wait_us must be a non-negative integer");
                    return false;
                }
                const auto value = waitUs.get<uint64_t>();
                if (value > 60000) {
                    SLOG_ERROR("client_config.urma_wr_token_wait_us is outside the range [0, 60000]");
                    return false;
                }
                cfg.urmaWrTokenWaitUs = static_cast<uint32_t>(value);
            }
            if (clientConfig.contains("urma_wr_token_recovery_timeout_ms")) {
                const auto &recoveryMs = clientConfig["urma_wr_token_recovery_timeout_ms"];
                if (!recoveryMs.is_number_unsigned()) {
                    SLOG_ERROR("client_config.urma_wr_token_recovery_timeout_ms must be a positive integer");
                    return false;
                }
                const auto value = recoveryMs.get<uint64_t>();
                if (value == 0 || value > 60000) {
                    SLOG_ERROR("client_config.urma_wr_token_recovery_timeout_ms is outside the range [1, 60000]");
                    return false;
                }
                cfg.urmaWrTokenRecoveryTimeoutMs = static_cast<uint32_t>(value);
            }
        }

        if (j.contains("data_sizes")) {
            for (auto &s : j["data_sizes"]) {
                cfg.dataSizes.push_back(ParseSize(s.get<std::string>()));
            }
        }
        if (cfg.dataSizes.empty()) {
            cfg.dataSizes.push_back(8 * 1024 * 1024);  // default 8MB
        }

        if (j.contains("peers")) {
            for (auto &p : j["peers"]) {
                cfg.peers.push_back(p.get<std::string>());
            }
        }

        if (j.contains("nodes")) {
            for (auto &n : j["nodes"]) {
                NodeInfo ni;
                ni.host = n.value("host", "");
                ni.port = n.value("port", 9000);
                ni.instanceId = n.value("instance_id", 0);
                ni.role = n.value("role", "");
                cfg.nodes.push_back(ni);
            }
        }

        // Auto-generate peers from nodes if peers not explicitly set
        if (cfg.peers.empty() && !cfg.nodes.empty()) {
            for (auto &n : cfg.nodes) {
                if (n.instanceId == cfg.instanceId)
                    continue;
                cfg.peers.push_back("http://" + n.host + ":" + std::to_string(n.port));
            }
        }

        if (j.contains("role"))
            cfg.role = j["role"].get<std::string>();
        // Cache mode: Writer notifies Readers (or, with no readers, all other
        // writers in the homogeneous model so every client's key pool stays in sync).
        if (cfg.keyPoolSize > 0 && cfg.role == "writer" && !cfg.nodes.empty()) {
            std::vector<std::string> filteredPeers;
            for (auto &n : cfg.nodes) {
                if (n.instanceId == cfg.instanceId)
                    continue;
                if (n.role == "reader") {
                    filteredPeers.push_back("http://" + n.host + ":" + std::to_string(n.port));
                }
            }
            if (!filteredPeers.empty()) {
                cfg.peers = std::move(filteredPeers);
                cfg.notifyCount = static_cast<int>(cfg.peers.size());
            } else if (!cfg.peers.empty()) {
                // No readers: broadcast to all peers so warmup/expand/backfill
                // keys reach every client.
                cfg.notifyCount = static_cast<int>(cfg.peers.size());
            }
        }
        // Cache mode: Reader only notifies other Readers (update-version broadcasts).
        if (cfg.keyPoolSize > 0 && cfg.role == "reader" && !cfg.nodes.empty()) {
            std::vector<std::string> filteredPeers;
            for (auto &n : cfg.nodes) {
                if (n.instanceId == cfg.instanceId)
                    continue;
                if (n.role == "reader") {
                    filteredPeers.push_back("http://" + n.host + ":" + std::to_string(n.port));
                }
            }
            if (!filteredPeers.empty()) {
                cfg.peers = std::move(filteredPeers);
                cfg.notifyCount = static_cast<int>(cfg.peers.size());
            }
        }
        if (j.contains("pipeline")) {
            cfg.pipeline.clear();
            for (auto &s : j["pipeline"]) {
                cfg.pipeline.push_back(s.get<std::string>());
            }
        }
        if (j.contains("notify_pipeline")) {
            cfg.notifyPipeline.clear();
            for (auto &s : j["notify_pipeline"]) {
                cfg.notifyPipeline.push_back(s.get<std::string>());
            }
        }

        // Append relay flow derivation (docs/append-flow-design.md §2/§5).
        // "append" literal matches the kOpAppend op name registered in
        // pipeline.h (config.cpp does not include pipeline.h).
        cfg.appendFlowEnabled = std::find(cfg.notifyPipeline.begin(), cfg.notifyPipeline.end(),
                                          "append") != cfg.notifyPipeline.end();

        if (j.contains("cuda")) {
            const auto &cuda = j.at("cuda");
            cfg.cuda.transferEnabled = cuda.value("transfer_enabled", false);
            cfg.cuda.pin = cuda.value("pin", true);
            cfg.cuda.deviceId = cuda.value("device_id", 0);
            cfg.cuda.clientInitWaitSeconds = cuda.value("client_init_wait_seconds", 0);
            cfg.cuda.runtimeLibrary = cuda.value("runtime_library", std::string());
        }

        // Benchmark mode fields
        if (j.contains("test_mode"))
            cfg.testMode = ParseTestMode(j["test_mode"].get<std::string>());
        if (j.contains("worker_memory_mb"))
            cfg.workerMemoryMb = j["worker_memory_mb"];
        if (j.contains("num_clients"))
            cfg.numClients = j["num_clients"];
        if (j.contains("duration_seconds"))
            cfg.durationSeconds = j["duration_seconds"];
        if (j.contains("total_rounds"))
            cfg.totalRounds = j["total_rounds"];
        if (j.contains("round_cleanup_wait_ms"))
            cfg.roundCleanupWaitMs = j["round_cleanup_wait_ms"];
        if (j.contains("set_api"))
            cfg.setApi = j["set_api"].get<std::string>();
        if (j.contains("cleanup_method"))
            cfg.cleanupMethod = j["cleanup_method"].get<std::string>();
        if (j.contains("remote_worker") && j["remote_worker"].is_object()) {
            const auto &rw = j["remote_worker"];
            if (rw.contains("host"))
                cfg.remoteWorker.host = rw["host"].get<std::string>();
            if (rw.contains("port"))
                cfg.remoteWorker.port = rw["port"];
        }
        if (j.contains("connect_options") && j["connect_options"].is_object()) {
            const auto &co = j["connect_options"];
            if (co.contains("connect_timeout_ms"))
                cfg.connectTimeoutMs = co["connect_timeout_ms"];
            if (co.contains("request_timeout_ms"))
                cfg.requestTimeoutMs = co["request_timeout_ms"];
            if (co.contains("enable_local_cache"))
                cfg.enableLocalCache = co["enable_local_cache"];
            if (co.contains("data_placement_policy")) {
                auto policy = ParseDataPlacementPolicy(co["data_placement_policy"].get<std::string>());
                if (!policy.has_value()) {
                    SLOG_ERROR("Invalid connect_options.data_placement_policy");
                    return false;
                }
                cfg.dataPlacementPolicy = policy.value();
            }
            if (co.contains("fast_transport_mem_size")) {
                const auto &ftm = co["fast_transport_mem_size"];
                cfg.fastTransportMemSize = ftm.is_string() ? ParseSize(ftm.get<std::string>()) : ftm.get<uint64_t>();
            }
        }
        if (j.contains("set_param") && j["set_param"].is_object()) {
            const auto &sp = j["set_param"];
            if (sp.contains("ttl_second")) {
                cfg.ttlSeconds = sp["ttl_second"];
            }
        }
        if (j.contains("append_param") && j["append_param"].is_object()) {
            const auto &ap = j["append_param"];
            cfg.appendParam.present = true;
            if (ap.contains("suffix_size")) {
                const auto &ss = ap["suffix_size"];
                cfg.appendParam.suffixSize = ss.is_string() ? ParseSize(ss.get<std::string>())
                                                            : ss.get<uint64_t>();
            }
            if (ap.contains("ttl_second")) {
                cfg.appendParam.ttlSecond = ap["ttl_second"];
            }
            if (ap.contains("is_update_ttl")) {
                cfg.appendParam.isUpdateTtl = ap["is_update_ttl"].get<bool>();
            }
            if (ap.contains("write_mode")) {
                cfg.appendParam.writeMode = ap["write_mode"].get<std::string>();
            }
            if (ap.contains("initial_capacity_bytes")) {
                const auto &ic = ap["initial_capacity_bytes"];
                cfg.appendParam.initialCapacityBytes = ic.is_string()
                    ? ParseSize(ic.get<std::string>()) : static_cast<uint32_t>(ic.get<uint64_t>());
            }
            if (ap.contains("max_total_size_bytes")) {
                const auto &mt = ap["max_total_size_bytes"];
                cfg.appendParam.maxTotalSizeBytes = mt.is_string() ? ParseSize(mt.get<std::string>())
                                                                   : mt.get<uint64_t>();
            }
        }
        if (j.contains("append_done") && j["append_done"].is_object()) {
            const auto &ad = j["append_done"];
            cfg.appendDone.present = true;
            if (ad.contains("fanout")) {
                cfg.appendDone.fanout = ad["fanout"];
            }
            if (ad.contains("timeout_ms")) {
                cfg.appendDone.timeoutMs = ad["timeout_ms"];
            }
        }
        if (j.contains("bg_cpu_load") && j["bg_cpu_load"].is_object()) {
            const auto &bl = j["bg_cpu_load"];
            cfg.bgCpuLoad.present = true;
            if (bl.contains("bg_thread_count")) {
                cfg.bgCpuLoad.threadCount = bl["bg_thread_count"];
            }
            if (bl.contains("bg_cpu_percent")) {
                cfg.bgCpuLoad.cpuPercent = bl["bg_cpu_percent"];
            }
        }
        if (j.contains("verify") && j["verify"].is_object()) {
            const auto &v = j["verify"];
            if (v.contains("level")) {
                cfg.verifyLevel = v["level"].get<std::string>();
            }
            if (v.contains("sample_bytes")) {
                const auto &sb = v["sample_bytes"];
                cfg.verifySampleBytes = sb.is_string() ? ParseSize(sb.get<std::string>()) : sb.get<uint64_t>();
            }
            if (v.contains("sample_step")) {
                const auto &ss = v["sample_step"];
                cfg.verifySampleStepBytes = ss.is_string() ? ParseSize(ss.get<std::string>()) : ss.get<uint64_t>();
            }
            if (v.contains("fail_op")) {
                cfg.verifyFailOp = v["fail_op"].get<bool>();
            }
        }
        if (j.contains("set_ratio")) {
            cfg.setRatio = j["set_ratio"].get<double>();
        }
        if (j.contains("mixed_key_strategy")) {
            auto parsed = ParseMixedKeyStrategy(j["mixed_key_strategy"].get<std::string>());
            if (!parsed.has_value()) {
                SLOG_ERROR("Unknown mixed_key_strategy '" << j["mixed_key_strategy"].get<std::string>()
                                                          << "', must be same_keys/read_prev/independent");
                return false;
            }
            cfg.mixedKeyStrategy = parsed.value();
        }

        if (!outputDirOverride.empty()) {
            cfg.outputDir = outputDirOverride;
        }

        // Generate output directory: metrics_{ip}_{timestamp}
        if (cfg.outputDir.empty()) {
            std::string ip = cfg.coordinatorAddress;
            auto colonPos = ip.find(':');
            if (colonPos != std::string::npos)
                ip = ip.substr(0, colonPos);
            auto now = std::chrono::system_clock::now();
            auto nowT = std::chrono::system_clock::to_time_t(now);
            std::tm tmBuf;
            localtime_r(&nowT, &tmBuf);
            std::ostringstream ts;
            ts << std::put_time(&tmBuf, "%Y%m%d_%H%M%S");
            cfg.outputDir = "metrics_" + ip + "_" + ts.str();
        }
        std::filesystem::create_directories(cfg.outputDir);

        // If user set metrics_file explicitly, place it inside outputDir;
        // otherwise use the default name.
        if (cfg.metricsFile.empty() || cfg.metricsFile.find("{instance_id}") != std::string::npos) {
            cfg.metricsFile = cfg.outputDir + "/latency_timeseries.csv";
        } else if (cfg.metricsFile.find('/') == std::string::npos) {
            // Simple filename without path → place inside outputDir
            cfg.metricsFile = cfg.outputDir + "/" + cfg.metricsFile;
        }
        // else: absolute or relative path with directory → use as-is

        if (cfg.maxKeyPoolSize == 0 && cfg.keyPoolSize > 0) {
            cfg.maxKeyPoolSize = static_cast<int>(kMaxPoolSize);
        }

        // Mode: explicit or auto-infer
        bool modeExplicit = false;
        if (j.contains("mode") && j["mode"].is_string()) {
            auto parsed = ParseRunMode(j["mode"].get<std::string>());
            if (!parsed.has_value()) {
                SLOG_ERROR("Unknown mode '" << j["mode"].get<std::string>() << "', must be pipeline/cache/benchmark");
                return false;
            }
            cfg.runMode = parsed.value();
            modeExplicit = true;
        }
        if (!modeExplicit) {
            if (cfg.testMode != TestMode::NONE) {
                cfg.runMode = RunMode::BENCHMARK;
            } else if (cfg.keyPoolSize > 0) {
                cfg.runMode = RunMode::CACHE;
            } else {
                cfg.runMode = RunMode::PIPELINE;
            }
        }

    } catch (const std::exception &e) {
        SLOG_ERROR("Parse config failed: " << e.what());
        return false;
    }

    if (cfg.coordinatorAddress.empty() && cfg.jfAddress.empty()) {
        SLOG_ERROR("either coordinator_address or jf_address is required");
        return false;
    }
    if (cfg.listenPort <= 0 || cfg.listenPort > 65535) {
        SLOG_ERROR("Invalid listen_port: " << cfg.listenPort);
        return false;
    }
    if (cfg.numThreads <= 0) {
        SLOG_ERROR("num_threads must be > 0, got " << cfg.numThreads);
        return false;
    }
    if (cfg.runMode == RunMode::PIPELINE && numThreadsExplicit && !numTotalThreadsExplicit) {
        if (cfg.numThreads > std::numeric_limits<int>::max() / 2) {
            SLOG_ERROR("num_threads is too large to derive num_total_threads: " << cfg.numThreads);
            return false;
        }
        cfg.numTotalThreads = cfg.numThreads * 2;
    }
    if (cfg.runMode == RunMode::PIPELINE && cfg.numTotalThreads <= cfg.numThreads) {
        SLOG_ERROR("num_total_threads must be greater than num_threads, got total="
                   << cfg.numTotalThreads << ", write=" << cfg.numThreads);
        return false;
    }
    if (cfg.targetQps < 0) {
        SLOG_ERROR("target_qps must be >= 0, got " << cfg.targetQps);
        return false;
    }
    if (!cfg.targetQpsStages.empty() && cfg.stageDurationSeconds <= 0) {
        SLOG_ERROR("stage_duration_seconds required when target_qps is an array");
        return false;
    }
    for (auto qps : cfg.targetQpsStages) {
        if (qps < 0) {
            SLOG_ERROR("target_qps stage values must be >= 0, got " << qps);
            return false;
        }
    }
    if (cfg.targetQpsMin > 0 || cfg.targetQpsMax > 0) {
        if (cfg.targetQpsMin <= 0 || cfg.targetQpsMax <= 0) {
            SLOG_ERROR("target_qps_min and target_qps_max must both be > 0 for random QPS, got min="
                       << cfg.targetQpsMin << ", max=" << cfg.targetQpsMax);
            return false;
        }
        if (cfg.targetQpsMin > cfg.targetQpsMax) {
            SLOG_ERROR("target_qps_min must be <= target_qps_max, got min="
                       << cfg.targetQpsMin << ", max=" << cfg.targetQpsMax);
            return false;
        }
        if (!cfg.targetQpsStages.empty()) {
            SLOG_ERROR("target_qps_min/max (random QPS) is mutually exclusive with target_qps array (stages)");
            return false;
        }
        if (cfg.randomQpsIntervalSeconds <= 0) {
            SLOG_ERROR("random_qps_interval_seconds must be > 0, got " << cfg.randomQpsIntervalSeconds);
            return false;
        }
    }
    for (auto sz : cfg.dataSizes) {
        if (sz == 0) {
            SLOG_ERROR("data_sizes contains a zero-size entry");
            return false;
        }
    }
    if (cfg.batchKeysCount < 1) {
        SLOG_ERROR("batch_keys_count must be >= 1, got " << cfg.batchKeysCount);
        return false;
    }
    if ((IsMSetMode(cfg.testMode) || IsMGetMode(cfg.testMode)) && cfg.msetBatchSize < 1) {
        SLOG_ERROR("mset_batch_size must be >= 1 for MSet/MGet modes, got " << cfg.msetBatchSize);
        return false;
    }
    if (IsMGetMode(cfg.testMode) && cfg.mgetBatchSize < 1) {
        SLOG_ERROR("mget_batch_size must be >= 1 for MGet modes, got " << cfg.mgetBatchSize);
        return false;
    }
    if (cfg.mgetSizeDist.enabled) {
        if (cfg.mgetSizeDist.singleProb < 0.0 || cfg.mgetSizeDist.singleProb > 1.0) {
            SLOG_ERROR("mget_size_distribution.single_prob must be in [0.0, 1.0], got "
                       << cfg.mgetSizeDist.singleProb);
            return false;
        }
        if (cfg.mgetSizeDist.minBatch < 2) {
            SLOG_ERROR("mget_size_distribution.min_batch must be >= 2, got "
                       << cfg.mgetSizeDist.minBatch);
            return false;
        }
        if (cfg.mgetSizeDist.maxBatch < cfg.mgetSizeDist.minBatch) {
            SLOG_ERROR("mget_size_distribution.max_batch (" << cfg.mgetSizeDist.maxBatch
                       << ") must be >= min_batch (" << cfg.mgetSizeDist.minBatch << ")");
            return false;
        }
    }
    if (cfg.connectTimeoutMs <= 0) {
        SLOG_ERROR("connect_timeout_ms must be > 0, got " << cfg.connectTimeoutMs);
        return false;
    }
    if (cfg.requestTimeoutMs < 0) {
        SLOG_ERROR("request_timeout_ms must be >= 0, got " << cfg.requestTimeoutMs);
        return false;
    }
    if (cfg.metricsIntervalMs <= 0) {
        SLOG_ERROR("metrics_interval_ms must be > 0, got " << cfg.metricsIntervalMs);
        return false;
    }
    if (cfg.ttlSeconds == 0 && cfg.keyPoolSize == 0) {
        SLOG_INFO("TTL is 0, data will not expire");
    }
    if (cfg.verifyLevel != "off" && cfg.verifyLevel != "size" && cfg.verifyLevel != "sample"
        && cfg.verifyLevel != "full") {
        SLOG_ERROR("verify.level must be one of off/size/sample/full, got '" << cfg.verifyLevel << "'");
        return false;
    }
    if (cfg.verifySampleBytes == 0) {
        SLOG_ERROR("verify.sample_bytes must be > 0");
        return false;
    }
    if (cfg.verifySampleStepBytes == 0) {
        SLOG_ERROR("verify.sample_step must be > 0");
        return false;
    }
    if (cfg.maxKeyPoolSize > 0 && cfg.maxKeyPoolSize < static_cast<uint64_t>(cfg.keyPoolSize)) {
        SLOG_ERROR("max_key_pool_size (" << cfg.maxKeyPoolSize << ") must be >= key_pool_size (" << cfg.keyPoolSize
                                         << ")");
        return false;
    }

    // Mode-specific validation
    if (cfg.runMode == RunMode::PIPELINE || cfg.runMode == RunMode::CACHE) {
        if (cfg.role != "writer" && cfg.role != "reader" && cfg.role != "hybrid") {
            SLOG_ERROR("role must be 'writer', 'reader' or 'hybrid', got '"
                       << cfg.role << "'");
            return false;
        }
        if (cfg.pipeline.empty()) {
            SLOG_ERROR("pipeline must not be empty");
            return false;
        }
    }
    if (cfg.runMode == RunMode::CACHE) {
        if (cfg.keyPoolSize <= 0) {
            SLOG_ERROR("key_pool_size must be > 0 for cache mode");
            return false;
        }
        if (cfg.targetHitRate < 0.0 || cfg.targetHitRate > 1.0) {
            SLOG_ERROR("target_hit_rate must be in [0, 1.0], got " << cfg.targetHitRate);
            return false;
        }
        if (cfg.cacheUpdateProb < 0.0 || cfg.cacheUpdateProb > 1.0) {
            SLOG_ERROR("cache_update_prob must be in [0.0, 1.0], got " << cfg.cacheUpdateProb);
            return false;
        }
        if ((cfg.hotKeyRatio > 0.0) != (cfg.hotAccessProb > 0.0)) {
            SLOG_ERROR("hot_key_ratio and hot_access_prob must both be 0 (disabled) or both > 0, got ratio="
                       << cfg.hotKeyRatio << ", prob=" << cfg.hotAccessProb);
            return false;
        }
        if (cfg.hotKeyRatio > 0.0
            && (cfg.hotKeyRatio > 1.0 || cfg.hotAccessProb < 0.0 || cfg.hotAccessProb > 1.0)) {
            SLOG_ERROR("hot_key_ratio must be in (0.0, 1.0] and hot_access_prob in [0.0, 1.0], got ratio="
                       << cfg.hotKeyRatio << ", prob=" << cfg.hotAccessProb);
            return false;
        }
    }
    // Implicit hybrid promotion (docs/append-flow-design.md §2.2): a
    // homogeneous writer/reader deployment — all-writer (the classic webui
    // / hand-written shape) or a partial writer/reader split — that enables
    // the append relay wants every instance to run all
    // three roles. With an append_done block the barrier is wanted too —
    // normalize the whole deployment to hybrid (local role + every node) so
    // the dispatcher / worker / main assembly take the hybrid paths
    // unchanged. Without append_done it is the pure append load-test shape:
    // readers still run get+append, but echoes have no target and no
    // aggregate read happens.
    if (cfg.appendFlowEnabled && (cfg.role == "writer" || cfg.role == "reader")
        && !cfg.nodes.empty() && cfg.runMode == RunMode::PIPELINE) {
        bool writerReaderNodes = true;
        for (const auto &n : cfg.nodes) {
            if (n.role != "writer" && n.role != "reader") {
                writerReaderNodes = false;
                break;
            }
        }
        if (writerReaderNodes) {
            if (cfg.appendDone.present) {
                cfg.role = "hybrid";
                for (auto &n : cfg.nodes) {
                    n.role = "hybrid";
                }
                SLOG_INFO("Writer/reader deployment with append_done: promoted to hybrid "
                          "(writer + reader + rotating judge, docs §2.2); set role=hybrid "
                          "explicitly to skip this promotion");
            } else {
                SLOG_INFO("Writer/reader deployment without append_done: pure append load "
                          "test (no barrier, no aggregate read)");
            }
        }
    }
    // Append relay flow validation (docs/append-flow-design.md §5.2 rules 1-9).
    // Hybrid homogeneous deployment (docs/append-flow-design.md §2): every
    // instance is writer + reader + rotating judge; the writer names the
    // round's judge in the set-notify (aggregator_instance_id). Deployment is
    // all-hybrid or not at all — mixed routing would be ambiguous.
    const bool hybridRole = (cfg.role == "hybrid");
    bool hasHybridNode = false;
    for (const auto &n : cfg.nodes) {
        if (n.role == "hybrid") hasHybridNode = true;
    }
    if (hybridRole || hasHybridNode) {
        if (!hybridRole) {
            SLOG_ERROR("nodes with role=hybrid require this instance's role to be 'hybrid' too; "
                       "mixed role deployment is not supported");
            return false;
        }
        if (!cfg.appendFlowEnabled) {
            SLOG_ERROR("role=hybrid requires notify_pipeline containing 'append' "
                       "(the relay flow is the point of the homogeneous mode)");
            return false;
        }
        for (const auto &n : cfg.nodes) {
            if (!n.role.empty() && n.role != "hybrid") {
                SLOG_ERROR("hybrid deployment requires every node role to be 'hybrid' (or empty), "
                           "got '" << n.role << "'");
                return false;
            }
        }
        if (cfg.nodes.size() < 4) {
            SLOG_ERROR("hybrid deployment needs at least 4 nodes "
                       "(1 writer + >=2 readers + 1 judge), got " << cfg.nodes.size());
            return false;
        }
        if (cfg.notifyCount > static_cast<int>(cfg.nodes.size()) - 2) {
            SLOG_ERROR("hybrid notify_count (" << cfg.notifyCount
                       << ") must keep 1 judge slot besides the writer: <= nodes-2 = "
                       << (static_cast<int>(cfg.nodes.size()) - 2));
            return false;
        }
    }
    if (cfg.appendFlowEnabled || hybridRole) {
        if (cfg.runMode != RunMode::PIPELINE) {
            SLOG_ERROR("append relay flow is supported only in pipeline mode (mode=pipeline)");
            return false;
        }
    }
    // Append relay is homogeneous (hybrid — explicit or promoted — or the
    // all-writer pure-append shape): the reader pool is every OTHER instance,
    // since any peer can be picked as reader or judge.
    const int readerPoolCount = static_cast<int>(cfg.nodes.size()) - 1;
    if (cfg.appendFlowEnabled) {
        if (cfg.enableLocalCache) {
            SLOG_ERROR("append relay flow requires connect_options.enable_local_cache=false (routed mode)");
            return false;
        }
        for (const auto &op : cfg.notifyPipeline) {
            if (op == "setStringView" || op == "createBuffer" || op == "setBuffer"
                || op == "mCreate" || op == "mSet") {
                SLOG_ERROR("notify_pipeline must not contain '" << op
                           << "' together with 'append': Set and Append key creation is mutually exclusive");
                return false;
            }
        }
        if (cfg.batchKeysCount != 1) {
            SLOG_ERROR("append relay flow rotates one key per round, requires batch_keys_count=1, got "
                       << cfg.batchKeysCount);
            return false;
        }
        if (cfg.mgetSizeDist.enabled) {
            SLOG_ERROR("mget_size_distribution is mutually exclusive with the append relay flow (single-key relay)");
            return false;
        }
        if (cfg.nodes.empty()) {
            SLOG_ERROR("append relay flow requires the nodes list");
            return false;
        }
        if (readerPoolCount < 2) {
            SLOG_ERROR("append relay flow requires at least 2 peer instances (readers), got "
                       << readerPoolCount);
            return false;
        }
        // Rule 8 (fallback S): when suffix_size is unset, S falls back to the
        // notified keyA size — the writer picks a data_sizes element at random
        // each round, so EVERY element must be >= 9 and non-zero, or ReadVersion
        // returns 0 (< 8 bytes) and that round's segments all fail identity.
        if (cfg.appendParam.suffixSize == 0) {
            for (auto sz : cfg.dataSizes) {
                if (sz < 9) {
                    SLOG_ERROR("append relay fallback suffix size must be >= 9 when "
                               << "append_param.suffix_size is unset (data_sizes value = "
                               << sz << ")");
                    return false;
                }
            }
        }
        if (cfg.appendParam.present) {
            if (cfg.appendParam.suffixSize > 0 && cfg.appendParam.suffixSize < 9) {
                SLOG_ERROR("append_param.suffix_size must be >= 9 (8-byte stamp + pattern), got "
                           << cfg.appendParam.suffixSize);
                return false;
            }
            if (cfg.appendParam.writeMode != "NONE_L2_CACHE"
                && cfg.appendParam.writeMode != "NONE_L2_CACHE_EVICT") {
                SLOG_ERROR("append_param.write_mode must be NONE_L2_CACHE or NONE_L2_CACHE_EVICT, got '"
                           << cfg.appendParam.writeMode << "'");
                return false;
            }
            if (cfg.appendParam.maxTotalSizeBytes > 0
                && cfg.appendParam.initialCapacityBytes > cfg.appendParam.maxTotalSizeBytes) {
                SLOG_ERROR("append_param.initial_capacity_bytes (" << cfg.appendParam.initialCapacityBytes
                           << ") must be <= max_total_size_bytes (" << cfg.appendParam.maxTotalSizeBytes << ")");
                return false;
            }
        }
    }
    if (hybridRole) {
        // Rule 7 is role-scoped: hybrid instances (everyone takes a turn as the
        // rotating judge) consume append_done. A minimal hand-written
        // writer/reader shares the same nodes array and must not be forced to
        // carry the block; a shared template (§5.1) still validates its
        // contents everywhere.
        if (!cfg.appendDone.present) {
            SLOG_ERROR("role=hybrid instances require an append_done config block (fanout/timeout_ms)");
            return false;
        }
        if (cfg.appendDone.timeoutMs == 0) {
            SLOG_ERROR("append_done.timeout_ms must be > 0, got " << cfg.appendDone.timeoutMs);
            return false;
        }
        if (cfg.appendDone.fanout > 0) {
            if (cfg.appendDone.fanout < 2) {
                SLOG_ERROR("append_done.fanout must be >= 2, got " << cfg.appendDone.fanout);
                return false;
            }
            if (static_cast<int>(cfg.appendDone.fanout) > readerPoolCount) {
                SLOG_ERROR("append_done.fanout (" << cfg.appendDone.fanout
                           << ") must be <= the worker-reader count (" << readerPoolCount << ")");
                return false;
            }
        } else if (readerPoolCount < 2) {
            // fanout unset = participants (strict barrier), which needs >= 2 readers.
            SLOG_ERROR("append_done.fanout unset (strict barrier = participants) requires at least 2 "
                       "worker-readers, got " << readerPoolCount);
            return false;
        }
    }
    if (cfg.bgCpuLoad.present) {
        if (cfg.bgCpuLoad.threadCount <= 0 || cfg.bgCpuLoad.cpuPercent <= 0.0
            || cfg.bgCpuLoad.cpuPercent > 100.0) {
            SLOG_ERROR("bg_cpu_load requires bg_thread_count > 0 and 0 < bg_cpu_percent <= 100, "
                       "got threads=" << cfg.bgCpuLoad.threadCount
                       << " percent=" << cfg.bgCpuLoad.cpuPercent);
            return false;
        }
    }
    if (cfg.runMode == RunMode::BENCHMARK) {
        if (cfg.testMode == TestMode::NONE) {
            SLOG_ERROR("test_mode is required for benchmark mode");
            return false;
        }
        if (cfg.workerMemoryMb <= 0) {
            SLOG_ERROR("worker_memory_mb required for benchmark mode");
            return false;
        }
        if (cfg.numClients <= 0) {
            SLOG_ERROR("num_clients must be > 0 for benchmark mode, got " << cfg.numClients);
            return false;
        }
        if (cfg.numThreads > std::numeric_limits<int>::max() / cfg.numClients) {
            SLOG_ERROR("num_clients * num_threads exceeds the supported concurrency range");
            return false;
        }
        if (cfg.durationSeconds < 0 || cfg.totalRounds < 0) {
            SLOG_ERROR("duration_seconds and total_rounds must be >= 0");
            return false;
        }
        const bool interfaceMode = cfg.testMode == TestMode::SET_LOCAL || cfg.testMode == TestMode::SET_REMOTE
                                   || cfg.testMode == TestMode::GET_LOCAL
                                   || cfg.testMode == TestMode::GET_REMOTE_DIRECT;
        if (!interfaceMode && cfg.numClients != 1) {
            SLOG_ERROR("num_clients is supported only by set_local, set_remote, get_local, and get_remote_direct");
            return false;
        }
        if (NeedsRemoteWorker(cfg.testMode) && cfg.remoteWorker.host.empty()) {
            SLOG_ERROR("remote_worker required for test_mode " << static_cast<int>(cfg.testMode));
            return false;
        }
        if (cfg.setApi != "string_view" && cfg.setApi != "create_buffer" && cfg.setApi != "create_buffer_raw") {
            SLOG_ERROR("set_api must be 'string_view', 'create_buffer', or 'create_buffer_raw'");
            return false;
        }
        if (cfg.cleanupMethod != "del" && cfg.cleanupMethod != "ttl" && cfg.cleanupMethod != "none") {
            SLOG_ERROR("cleanup_method must be 'del', 'ttl', or 'none'");
            return false;
        }
        if (cfg.cleanupMethod == "ttl" && cfg.ttlSeconds == 0) {
            SLOG_ERROR("set_param.ttl_second must be > 0 when cleanup_method=ttl");
            return false;
        }
        const bool continuousSetMode = cfg.testMode == TestMode::SET_LOCAL || cfg.testMode == TestMode::SET_REMOTE;
        if (cfg.cleanupMethod == "none" && !continuousSetMode) {
            SLOG_ERROR("cleanup_method=none is supported only by set_local and set_remote");
            return false;
        }
        if (cfg.cleanupMethod == "none" && cfg.ttlSeconds != 0) {
            SLOG_ERROR("set_param.ttl_second must be 0 when cleanup_method=none");
            return false;
        }
        if (cfg.roundCleanupWaitMs < 0) {
            SLOG_ERROR("round_cleanup_wait_ms must be >= 0, got " << cfg.roundCleanupWaitMs);
            return false;
        }
        if (IsMixedMode(cfg.testMode)) {
            if (cfg.numThreads < 2) {
                SLOG_ERROR("Mixed mode requires num_threads >= 2, got " << cfg.numThreads);
                return false;
            }
            if (cfg.setRatio <= 0.0 || cfg.setRatio >= 1.0) {
                SLOG_ERROR("set_ratio must be in (0.0, 1.0) for mixed mode, got " << cfg.setRatio);
                return false;
            }
            if (cfg.mixedKeyStrategy == MixedKeyStrategy::INDEPENDENT && cfg.cleanupMethod == "ttl") {
                SLOG_ERROR(
                    "independent strategy is incompatible with cleanup_method=ttl "
                    "(pre-populated keys would expire before benchmark reads them)");
                return false;
            }
        }
    }

    if (cfg.randomNumaNode && cfg.numaNode >= 0) {
        SLOG_ERROR("random_numa_node and numa_node are mutually exclusive, got "
                   << "random_numa_node=true and numa_node=" << cfg.numaNode);
        return false;
    }

    auto joinStr = [](const std::vector<std::string> &v) -> std::string {
        std::string r;
        for (size_t i = 0; i < v.size(); i++) {
            if (i > 0)
                r += ",";
            r += v[i];
        }
        return r;
    };

    std::ostringstream log;
    const char *runModeNames[] = { "pipeline", "cache", "benchmark" };
    log << "Config loaded: mode=" << runModeNames[static_cast<int>(cfg.runMode)] << ", instance_id=" << cfg.instanceId
        << ", port=" << cfg.listenPort << ", coordinator=" << cfg.coordinatorAddress;
    if (cfg.testMode != TestMode::NONE) {
        const char *modeNames[] = {
            "none",
            "set_local",
            "set_remote",
            "get_local",
            "get_cross_node",
            "get_remote_direct",
            "get_remote_cross",
            "mixed_local_set_get",
            "mixed_remote_set_get",
            "mixed_local_set_cross_get",
            "mixed_remote_set_remote_cross_get",
            "mset_local",
            "mset_remote",
            "mget_local",
            "mget_cross_node",
            "mget_remote_direct",
            "mget_remote_cross",
        };
        static_assert(sizeof(modeNames) / sizeof(modeNames[0]) == static_cast<int>(TestMode::MGET_REMOTE_CROSS) + 1,
                      "modeNames must cover all TestMode values");
        log << ", test_mode=" << modeNames[static_cast<int>(cfg.testMode)]
            << ", worker_memory_mb=" << cfg.workerMemoryMb << ", num_clients=" << cfg.numClients
            << ", threads_per_client=" << cfg.numThreads
            << ", total_rounds=" << cfg.totalRounds << ", duration_seconds=" << cfg.durationSeconds
            << ", round_cleanup_wait_ms=" << cfg.roundCleanupWaitMs << ", set_api=" << cfg.setApi
            << ", cleanup_method=" << cfg.cleanupMethod;
        if (cfg.ShouldDiscoverRemoteWorkerForSet()) {
            log << ", remote_client=service_discovery_remote_only";
        } else if (cfg.ShouldUseServiceDiscoveryForRemoteDirect()) {
            log << ", remote_client=service_discovery";
        } else if (NeedsRemoteWorker(cfg.testMode) || !cfg.remoteWorker.host.empty()) {
            log << ", remote_worker=" << cfg.remoteWorker.host << ":" << cfg.remoteWorker.port;
        }
    } else {
        log << ", role=" << cfg.role << ", pipeline=[" << joinStr(cfg.pipeline) << "]"
            << ", notify_pipeline=[" << joinStr(cfg.notifyPipeline) << "]"
            << ", nodes=" << cfg.nodes.size() << ", peers=" << cfg.peers.size() << ", target_qps=" << cfg.targetQps
            << (cfg.targetQpsStages.empty() ? ""
                                            : " [" + std::to_string(cfg.targetQpsStages.size()) + " stages x "
                                                  + std::to_string(cfg.stageDurationSeconds) + "s]")
            << ", write_threads=" << cfg.numThreads << ", read_threads=" << cfg.NumReadThreads()
            << ", total_threads=" << cfg.numTotalThreads << ", batch_keys_count=" << cfg.batchKeysCount
            << ", key_pool_size=" << cfg.keyPoolSize;
        if (cfg.mgetSizeDist.enabled) {
            log << ", mget_size_distribution={single_prob=" << cfg.mgetSizeDist.singleProb
                << ", batch=[" << cfg.mgetSizeDist.minBatch << ".." << cfg.mgetSizeDist.maxBatch
                << "], pending_queue_max=" << cfg.mgetSizeDist.pendingQueueMax << "}";
        }
        log << ", cache_update_prob=" << cfg.cacheUpdateProb;
        log << ", set_nx=" << (cfg.setNx ? "true" : "false");
        if (cfg.hotKeyRatio > 0.0) {
            log << ", hot_key_ratio=" << cfg.hotKeyRatio << ", hot_access_prob=" << cfg.hotAccessProb;
        }
        if (cfg.appendFlowEnabled) {
            log << ", append_flow=" << (cfg.appendFlowEnabled ? "on" : "off")
                << ", append_fanout=" << (cfg.appendDone.fanout > 0
                                            ? std::to_string(cfg.appendDone.fanout)
                                            : "participants")
                << ", append_timeout_ms=" << cfg.appendDone.timeoutMs;
        }
        if (cfg.bgCpuLoad.present) {
            log << ", bg_cpu_load=on(threads=" << cfg.bgCpuLoad.threadCount
                << ", percent=" << cfg.bgCpuLoad.cpuPercent << ")";
        }
    }
    if (cfg.urmaSendLaneCountPerPeer.has_value()) {
        log << ", client_urma_send_lane_count_per_peer=" << cfg.urmaSendLaneCountPerPeer.value();
    }
    if (cfg.urmaWrTokenCapacity.has_value()) {
        log << ", client_urma_wr_token_capacity=" << cfg.urmaWrTokenCapacity.value();
    }
    if (cfg.urmaWrTokenWaitUs.has_value()) {
        log << ", client_urma_wr_token_wait_us=" << cfg.urmaWrTokenWaitUs.value();
    }
    if (cfg.urmaWrTokenRecoveryTimeoutMs.has_value()) {
        log << ", client_urma_wr_token_recovery_timeout_ms=" << cfg.urmaWrTokenRecoveryTimeoutMs.value();
    }
    log << ", data_sizes_count=" << cfg.dataSizes.size() << ", output_dir=" << cfg.outputDir;
    log << ", verify=" << cfg.verifyLevel << (cfg.verifyFailOp ? "+fail" : "")
        << ", sample_bytes=" << cfg.verifySampleBytes << ", sample_step=" << cfg.verifySampleStepBytes;
    SLOG_INFO(log.str());
    std::string cudaError;
    if (!ValidateCudaConfig(cfg, cudaError)) {
        SLOG_ERROR(cudaError);
        return false;
    }
    return true;
}

namespace {
bool ValidateCudaPipeline(const std::vector<std::string> &ops, bool enabled, std::string &error)
{
    bool created = false, batchCreated = false, filled = false, batchFilled = false;
    bool fetched = false, batchFetched = false;
    for (const auto &op : ops) {
        const bool gpu = op == "d2h" || op == "h2d" || op == "mD2h" || op == "mH2d";
        if (gpu && !enabled) { error = "CUDA pipeline ops require cuda.transfer_enabled=true"; return false; }
        if (!enabled) continue;
        if (op == "createBuffer") { created = true; filled = false; }
        else if (op == "mCreate") { batchCreated = true; batchFilled = false; }
        else if (op == "getBuffer") fetched = true;
        else if (op == "mGet") batchFetched = true;
        else if (op == "d2h" && created) filled = true;
        else if (op == "mD2h" && batchCreated) batchFilled = true;
        else if ((op == "h2d" && fetched) || (op == "mH2d" && batchFetched)) continue;
        else if ((op == "setBuffer" && filled) || (op == "mSet" && batchFilled)) continue;
        else if (op == "setStringView" || op == "exist") continue;
        // Append-relay ops never touch CUDA buffers; accept them so an append
        // pipeline does not trip the CUDA-order validation.
        else if (op == "append" || op == "getAppendValue") continue;
        else { error = "Invalid CUDA pipeline order or unsupported op: " + op; return false; }
    }
    return true;
}
}

bool ValidateCudaConfig(const Config &cfg, std::string &error)
{
    if (cfg.cuda.clientInitWaitSeconds < 0) {
        error = "cuda.client_init_wait_seconds must be non-negative";
        return false;
    }
    if (cfg.cuda.deviceId < 0) { error = "cuda.device_id must be non-negative"; return false; }
    if (cfg.cuda.transferEnabled && (cfg.runMode != RunMode::PIPELINE || cfg.keyPoolSize != 0)) {
        error = "CUDA transfers support pipeline mode without key_pool_size only";
        return false;
    }
    return ValidateCudaPipeline(cfg.pipeline, cfg.cuda.transferEnabled, error)
        && ValidateCudaPipeline(cfg.notifyPipeline, cfg.cuda.transferEnabled, error);
}
