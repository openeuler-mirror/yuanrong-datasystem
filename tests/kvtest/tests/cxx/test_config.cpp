#include "test_harness.h"
#include "common/config.h"
#include <cstdio>
#include <filesystem>
#include <fstream>
#include <string>
#include <unistd.h>

static std::string WriteTempConfig(const std::string &json) {
    static int idx = 0;
    std::string path = "/tmp/kvtest_config_" + std::to_string(getpid()) + "_" + std::to_string(idx++) + ".json";
    std::ofstream f(path);
    f << json;
    f.close();
    return path;
}

static void CleanupDir(const std::string &dir) {
    std::filesystem::remove_all(dir);
}

// --- ParseSize tests ---

TEST(CudaConfig_DefaultsAndDisabledOps) {
    Config cfg;
    std::string error;
    ASSERT_FALSE(cfg.cuda.transferEnabled);
    ASSERT_TRUE(cfg.cuda.pin);
    ASSERT_EQ(cfg.cuda.clientInitWaitSeconds, 0);
    ASSERT_TRUE(ValidateCudaConfig(cfg, error));
    cfg.pipeline = {"createBuffer", "d2h", "setBuffer"};
    ASSERT_FALSE(ValidateCudaConfig(cfg, error));
}

TEST(CudaConfig_OrderAndModes) {
    Config cfg;
    std::string error;
    cfg.cuda.transferEnabled = true;
    cfg.pipeline = {"mCreate", "mD2h", "mSet", "mGet", "mH2d"};
    cfg.notifyPipeline = {"getBuffer", "h2d"};
    ASSERT_TRUE(ValidateCudaConfig(cfg, error));
    cfg.pipeline = {"mCreate", "mSet", "mD2h"};
    ASSERT_FALSE(ValidateCudaConfig(cfg, error));
    cfg.pipeline = {"h2d", "getBuffer"};
    ASSERT_FALSE(ValidateCudaConfig(cfg, error));
    cfg.pipeline = {"getBuffer", "h2d"};
    cfg.runMode = RunMode::CACHE;
    ASSERT_FALSE(ValidateCudaConfig(cfg, error));
}

TEST(CudaConfig_Json) {
    const auto path = WriteTempConfig(R"({"coordinator_address":"127.0.0.1:31511","data_sizes":["1KB"],
        "cuda":{"transfer_enabled":true,"pin":false,"device_id":1,"runtime_library":"/opt/cuda/libcudart.so",
                "client_init_wait_seconds":60},
        "pipeline":["createBuffer","d2h","setBuffer"],"notify_pipeline":["getBuffer","h2d"]})");
    Config cfg;
    ASSERT_TRUE(LoadConfig(path, cfg));
    ASSERT_TRUE(cfg.cuda.transferEnabled);
    ASSERT_FALSE(cfg.cuda.pin);
    ASSERT_EQ(cfg.cuda.deviceId, 1);
    ASSERT_EQ(cfg.cuda.clientInitWaitSeconds, 60);
    ASSERT_EQ(cfg.cuda.runtimeLibrary, "/opt/cuda/libcudart.so");
    std::remove(path.c_str());
    CleanupDir(cfg.outputDir);
}

TEST(CudaConfig_ClientInitWaitValidation) {
    Config cfg;
    std::string error;
    cfg.cuda.clientInitWaitSeconds = -1;
    ASSERT_FALSE(ValidateCudaConfig(cfg, error));
    cfg.cuda.clientInitWaitSeconds = 60;
    ASSERT_TRUE(ValidateCudaConfig(cfg, error));
}

TEST(ParseSize_MB) {
    ASSERT_EQ(ParseSize("8MB"), 8ULL * 1024 * 1024);
}

TEST(ParseSize_KB) {
    ASSERT_EQ(ParseSize("512KB"), 512ULL * 1024);
}

TEST(ParseSize_GB) {
    ASSERT_EQ(ParseSize("2GB"), 2ULL * 1024 * 1024 * 1024);
}

TEST(ParseSize_Bytes) {
    ASSERT_EQ(ParseSize("1024"), 1024ULL);
}

TEST(ParseSize_ExplicitB) {
    ASSERT_EQ(ParseSize("4096B"), 4096ULL);
}

TEST(ParseSize_Lowercase) {
    ASSERT_EQ(ParseSize("8mb"), 8ULL * 1024 * 1024);
}

TEST(ParseSize_Empty) {
    ASSERT_EQ(ParseSize(""), 0ULL);
}

TEST(ParseSize_Invalid) {
    ASSERT_EQ(ParseSize("abc"), 0ULL);
}

TEST(ParseSize_Zero) {
    ASSERT_EQ(ParseSize("0MB"), 0ULL);
}

TEST(ParseSize_Fractional) {
    ASSERT_EQ(ParseSize("1.5MB"), static_cast<uint64_t>(1.5 * 1024 * 1024));
}

// --- LoadConfig tests ---

TEST(LoadConfig_Minimal) {
    auto path = WriteTempConfig(R"({"coordinator_address":"127.0.0.1:31511","listen_port":9000})");
    Config cfg;
    ASSERT_TRUE(LoadConfig(path, cfg));
    ASSERT_EQ(cfg.coordinatorAddress, "127.0.0.1:31511");
    ASSERT_EQ(cfg.listenPort, 9000);
    ASSERT_EQ(cfg.dataSizes.size(), 1u);
    ASSERT_EQ(cfg.dataSizes[0], 8ULL * 1024 * 1024);
    ASSERT_EQ(cfg.hostIdEnvName, "HOST_IP");
    ASSERT_FALSE(cfg.urmaSendLaneCountPerPeer.has_value());
    CleanupDir(cfg.outputDir);
    std::remove(path.c_str());
}

TEST(LoadConfig_ClientUrmaSendLaneCountPerPeer) {
    auto path = WriteTempConfig(R"({
        "coordinator_address":"x:1","listen_port":9000,
        "client_config":{"urma_send_lane_count_per_peer":16}
    })");
    Config cfg;
    ASSERT_TRUE(LoadConfig(path, cfg));
    ASSERT_TRUE(cfg.urmaSendLaneCountPerPeer.has_value());
    ASSERT_EQ(cfg.urmaSendLaneCountPerPeer.value(), 16u);
    CleanupDir(cfg.outputDir);
    std::remove(path.c_str());
}

TEST(LoadConfig_ClientUrmaWrToken) {
    auto path = WriteTempConfig(R"({
        "coordinator_address":"x:1","listen_port":9000,
        "client_config":{
            "urma_wr_token_capacity":150,
            "urma_wr_token_wait_us":2000,
            "urma_wr_token_recovery_timeout_ms":10000
        }
    })");
    Config cfg;
    ASSERT_TRUE(LoadConfig(path, cfg));
    ASSERT_TRUE(cfg.urmaWrTokenCapacity.has_value());
    ASSERT_EQ(cfg.urmaWrTokenCapacity.value(), 150u);
    ASSERT_TRUE(cfg.urmaWrTokenWaitUs.has_value());
    ASSERT_EQ(cfg.urmaWrTokenWaitUs.value(), 2000u);
    ASSERT_TRUE(cfg.urmaWrTokenRecoveryTimeoutMs.has_value());
    ASSERT_EQ(cfg.urmaWrTokenRecoveryTimeoutMs.value(), 10000u);
    CleanupDir(cfg.outputDir);
    std::remove(path.c_str());
}

TEST(LoadConfig_RejectsInvalidClientUrmaWrToken) {
    for (const auto &clientConfig : { R"({"urma_wr_token_capacity":65537})",
                                      R"({"urma_wr_token_wait_us":60001})",
                                      R"({"urma_wr_token_recovery_timeout_ms":0})",
                                      R"({"urma_wr_token_capacity":-1})",
                                      R"({"urma_wr_token_capacity":"100"})" }) {
        auto path = WriteTempConfig("{\"etcd_address\":\"x:1\",\"listen_port\":9000,\"client_config\":"
                                    + std::string(clientConfig) + "}");
        Config cfg;
        ASSERT_FALSE(LoadConfig(path, cfg));
        std::remove(path.c_str());
    }
}

TEST(LoadConfig_RejectsInvalidClientConfig) {
    for (const auto &clientConfig : { "[]", R"({"urma_send_lane_count_per_peer":0})",
                                      R"({"urma_send_lane_count_per_peer":-1})",
                                      R"({"urma_send_lane_count_per_peer":"8"})" }) {
        auto path = WriteTempConfig("{\"coordinator_address\":\"x:1\",\"listen_port\":9000,\"client_config\":"
                                    + std::string(clientConfig) + "}");
        Config cfg;
        ASSERT_FALSE(LoadConfig(path, cfg));
        std::remove(path.c_str());
    }
}

TEST(LoadConfig_DataSizes) {
    auto path = WriteTempConfig(R"({"coordinator_address":"x:1","listen_port":9000,"data_sizes":["8MB","512KB"]})");
    Config cfg;
    ASSERT_TRUE(LoadConfig(path, cfg));
    ASSERT_EQ(cfg.dataSizes.size(), 2u);
    ASSERT_EQ(cfg.dataSizes[0], 8ULL * 1024 * 1024);
    ASSERT_EQ(cfg.dataSizes[1], 512ULL * 1024);
    CleanupDir(cfg.outputDir);
    std::remove(path.c_str());
}

TEST(LoadConfig_MissingCoordinatorAddress) {
    auto path = WriteTempConfig(R"({"listen_port":9000})");
    Config cfg;
    ASSERT_FALSE(LoadConfig(path, cfg));
    std::remove(path.c_str());
}

TEST(LoadConfig_InvalidPort) {
    auto path = WriteTempConfig(R"({"coordinator_address":"x:1","listen_port":99999})");
    Config cfg;
    ASSERT_FALSE(LoadConfig(path, cfg));
    std::remove(path.c_str());
}

TEST(LoadConfig_NegativeThreads) {
    auto path = WriteTempConfig(R"({"coordinator_address":"x:1","listen_port":9000,"num_threads":0})");
    Config cfg;
    ASSERT_FALSE(LoadConfig(path, cfg));
    std::remove(path.c_str());
}

TEST(LoadConfig_TotalThreadsDerivesReadThreads) {
    auto path = WriteTempConfig(
        R"({"coordinator_address":"x:1","listen_port":9000,"num_threads":2,"num_total_threads":5})");
    Config cfg;
    ASSERT_TRUE(LoadConfig(path, cfg));
    ASSERT_EQ(cfg.numTotalThreads, 5);
    ASSERT_EQ(cfg.NumReadThreads(), 3);
    CleanupDir(cfg.outputDir);
    std::remove(path.c_str());
}

TEST(LoadConfig_TotalThreadsMustExceedWriteThreads) {
    auto path = WriteTempConfig(
        R"({"coordinator_address":"x:1","listen_port":9000,"num_threads":2,"num_total_threads":2})");
    Config cfg;
    ASSERT_FALSE(LoadConfig(path, cfg));
    std::remove(path.c_str());
}

TEST(LoadConfig_DefaultThreadCounts) {
    auto path = WriteTempConfig(R"({"coordinator_address":"x:1","listen_port":9000})");
    Config cfg;
    ASSERT_TRUE(LoadConfig(path, cfg));
    ASSERT_EQ(cfg.numThreads, 4);
    ASSERT_EQ(cfg.numTotalThreads, 16);
    ASSERT_EQ(cfg.NumReadThreads(), 12);
    CleanupDir(cfg.outputDir);
    std::remove(path.c_str());
}

TEST(LoadConfig_BenchmarkThreadsIgnorePipelineTotalDefault) {
    auto path = WriteTempConfig(R"({
        "coordinator_address":"x:1","listen_port":9000,"mode":"benchmark",
        "test_mode":"set_local","worker_memory_mb":4096,"num_threads":16
    })");
    Config cfg;
    ASSERT_TRUE(LoadConfig(path, cfg));
    ASSERT_EQ(cfg.numThreads, 16);
    ASSERT_EQ(cfg.numTotalThreads, 16);
    CleanupDir(cfg.outputDir);
    std::remove(path.c_str());
}

TEST(LoadConfig_PipelineWriteOnlyDoublesTotalThreads) {
    auto path = WriteTempConfig(R"({
        "coordinator_address":"x:1","listen_port":9000,"mode":"pipeline","num_threads":16
    })");
    Config cfg;
    ASSERT_TRUE(LoadConfig(path, cfg));
    ASSERT_EQ(cfg.numThreads, 16);
    ASSERT_EQ(cfg.numTotalThreads, 32);
    ASSERT_EQ(cfg.NumReadThreads(), 16);
    CleanupDir(cfg.outputDir);
    std::remove(path.c_str());
}

TEST(LoadConfig_OutputDir) {
    auto path = WriteTempConfig(R"({"coordinator_address":"192.168.1.10:31511","listen_port":9000})");
    Config cfg;
    ASSERT_TRUE(LoadConfig(path, cfg));
    ASSERT_TRUE(cfg.outputDir.find("metrics_192.168.1.10_") == 0);
    CleanupDir(cfg.outputDir);
    std::remove(path.c_str());
}

TEST(LoadConfig_OutputDirOverride) {
    auto path = WriteTempConfig(
        R"({"coordinator_address":"x:1","listen_port":9000,"output_dir":"ignored"})");
    std::string outputDir = "/tmp/kvtest_output_override_" + std::to_string(getpid());
    Config cfg;
    ASSERT_TRUE(LoadConfig(path, cfg, outputDir));
    ASSERT_EQ(cfg.outputDir, outputDir);
    ASSERT_EQ(cfg.metricsFile, outputDir + "/latency_timeseries.csv");
    CleanupDir(outputDir);
    std::remove(path.c_str());
}

TEST(LoadConfig_MetricsFile_Default) {
    auto path = WriteTempConfig(R"({"coordinator_address":"x:1","listen_port":9000})");
    Config cfg;
    ASSERT_TRUE(LoadConfig(path, cfg));
    ASSERT_EQ(cfg.metricsFile, cfg.outputDir + "/latency_timeseries.csv");
    CleanupDir(cfg.outputDir);
    std::remove(path.c_str());
}

TEST(LoadConfig_MetricsFile_PlainName) {
    auto path = WriteTempConfig(R"({"coordinator_address":"x:1","listen_port":9000,"metrics_file":"custom.csv"})");
    Config cfg;
    ASSERT_TRUE(LoadConfig(path, cfg));
    ASSERT_EQ(cfg.metricsFile, cfg.outputDir + "/custom.csv");
    CleanupDir(cfg.outputDir);
    std::remove(path.c_str());
}

TEST(LoadConfig_MetricsFile_Absolute) {
    auto path = WriteTempConfig(R"({"coordinator_address":"x:1","listen_port":9000,"metrics_file":"/tmp/custom.csv"})");
    Config cfg;
    ASSERT_TRUE(LoadConfig(path, cfg));
    ASSERT_EQ(cfg.metricsFile, "/tmp/custom.csv");
    CleanupDir(cfg.outputDir);
    std::remove(path.c_str());
}

TEST(LoadConfig_NodesAutoPeers) {
    auto path = WriteTempConfig(R"({
        "coordinator_address":"x:1","listen_port":9000,"instance_id":0,
        "nodes":[
            {"host":"h1","port":9000,"instance_id":0},
            {"host":"h2","port":9000,"instance_id":1}
        ]
    })");
    Config cfg;
    ASSERT_TRUE(LoadConfig(path, cfg));
    ASSERT_EQ(cfg.peers.size(), 1u);
    ASSERT_EQ(cfg.peers[0], "http://h2:9000");
    CleanupDir(cfg.outputDir);
    std::remove(path.c_str());
}

TEST(LoadConfig_CacheModePeerFilter) {
    auto path = WriteTempConfig(R"({
        "coordinator_address":"x:1","listen_port":9000,"instance_id":0,
        "role":"writer","key_pool_size":100,
        "nodes":[
            {"host":"h1","port":9000,"instance_id":0,"role":"writer"},
            {"host":"h2","port":9000,"instance_id":1,"role":"reader"}
        ]
    })");
    Config cfg;
    ASSERT_TRUE(LoadConfig(path, cfg));
    ASSERT_EQ(cfg.peers.size(), 1u);
    ASSERT_EQ(cfg.peers[0], "http://h2:9000");
    CleanupDir(cfg.outputDir);
    std::remove(path.c_str());
}

TEST(LoadConfig_QpsStages) {
    auto path = WriteTempConfig(R"({
        "coordinator_address":"x:1","listen_port":9000,
        "target_qps":[100,200,300],"stage_duration_seconds":60
    })");
    Config cfg;
    ASSERT_TRUE(LoadConfig(path, cfg));
    ASSERT_EQ(cfg.targetQpsStages.size(), 3u);
    ASSERT_EQ(cfg.targetQpsStages[0], 100);
    ASSERT_EQ(cfg.targetQpsStages[2], 300);
    ASSERT_EQ(cfg.targetQps, 100);
    ASSERT_EQ(cfg.stageDurationSeconds, 60);
    CleanupDir(cfg.outputDir);
    std::remove(path.c_str());
}

TEST(LoadConfig_QpsStages_MissingDuration) {
    auto path = WriteTempConfig(R"({"coordinator_address":"x:1","listen_port":9000,"target_qps":[100,200]})");
    Config cfg;
    ASSERT_FALSE(LoadConfig(path, cfg));
    std::remove(path.c_str());
}

TEST(LoadConfig_MaxKeyPoolSize_Auto) {
    auto path = WriteTempConfig(R"({"coordinator_address":"x:1","listen_port":9000,"key_pool_size":100})");
    Config cfg;
    ASSERT_TRUE(LoadConfig(path, cfg));
    // key_pool_size > 0 且未显式配置 max_key_pool_size 时自动取 kMaxPoolSize（5M）
    ASSERT_EQ(cfg.maxKeyPoolSize, 5000000);
    CleanupDir(cfg.outputDir);
    std::remove(path.c_str());
}

TEST(LoadConfig_BatchKeysCount_Invalid) {
    auto path = WriteTempConfig(R"({"coordinator_address":"x:1","listen_port":9000,"batch_keys_count":0})");
    Config cfg;
    ASSERT_FALSE(LoadConfig(path, cfg));
    std::remove(path.c_str());
}

TEST(LoadConfig_BadJson) {
    auto path = WriteTempConfig("{invalid");
    Config cfg;
    ASSERT_FALSE(LoadConfig(path, cfg));
    std::remove(path.c_str());
}

TEST(LoadConfig_NonexistentFile) {
    Config cfg;
    ASSERT_FALSE(LoadConfig("/tmp/kvtest_nonexistent_xyz.json", cfg));
}

// --- TestMode tests ---

TEST(ParseTestMode_Valid) {
    ASSERT_EQ(ParseTestMode("set_local"), TestMode::SET_LOCAL);
    ASSERT_EQ(ParseTestMode("set_remote"), TestMode::SET_REMOTE);
    ASSERT_EQ(ParseTestMode("get_local"), TestMode::GET_LOCAL);
    ASSERT_EQ(ParseTestMode("get_cross_node"), TestMode::GET_CROSS_NODE);
    ASSERT_EQ(ParseTestMode("get_remote_direct"), TestMode::GET_REMOTE_DIRECT);
    ASSERT_EQ(ParseTestMode("get_remote_cross"), TestMode::GET_REMOTE_CROSS);
}

TEST(ParseTestMode_Invalid) {
    ASSERT_EQ(ParseTestMode("unknown"), TestMode::NONE);
    ASSERT_EQ(ParseTestMode(""), TestMode::NONE);
}

TEST(ParseTestMode_NeedsRemoteWorker) {
    ASSERT_FALSE(NeedsRemoteWorker(TestMode::SET_LOCAL));
    ASSERT_FALSE(NeedsRemoteWorker(TestMode::GET_LOCAL));
    ASSERT_FALSE(NeedsRemoteWorker(TestMode::SET_REMOTE));
    ASSERT_TRUE(NeedsRemoteWorker(TestMode::GET_CROSS_NODE));
    ASSERT_FALSE(NeedsRemoteWorker(TestMode::GET_REMOTE_DIRECT));
    ASSERT_TRUE(NeedsRemoteWorker(TestMode::GET_REMOTE_CROSS));
}

TEST(ParseTestMode_IsGetMode) {
    ASSERT_FALSE(IsGetMode(TestMode::SET_LOCAL));
    ASSERT_FALSE(IsGetMode(TestMode::SET_REMOTE));
    ASSERT_TRUE(IsGetMode(TestMode::GET_LOCAL));
    ASSERT_TRUE(IsGetMode(TestMode::GET_CROSS_NODE));
    ASSERT_TRUE(IsGetMode(TestMode::GET_REMOTE_DIRECT));
    ASSERT_TRUE(IsGetMode(TestMode::GET_REMOTE_CROSS));
}

TEST(LoadConfig_TestMode_SetLocal) {
    auto path = WriteTempConfig(R"({
        "coordinator_address":"x:1","listen_port":9000,
        "test_mode":"set_local","worker_memory_mb":4096,"num_threads":4
    })");
    Config cfg;
    ASSERT_TRUE(LoadConfig(path, cfg));
    ASSERT_EQ(cfg.testMode, TestMode::SET_LOCAL);
    ASSERT_EQ(cfg.workerMemoryMb, 4096);
    ASSERT_EQ(cfg.numThreads, 4);
    ASSERT_EQ(cfg.numClients, 1);
    CleanupDir(cfg.outputDir);
    std::remove(path.c_str());
}

TEST(LoadConfig_BenchmarkNumClients) {
    auto path = WriteTempConfig(R"({
        "coordinator_address":"x:1","listen_port":9000,
        "test_mode":"set_local","worker_memory_mb":4096,
        "num_clients":3,"num_threads":8
    })");
    Config cfg;
    ASSERT_TRUE(LoadConfig(path, cfg));
    ASSERT_EQ(cfg.numClients, 3);
    ASSERT_EQ(cfg.numThreads, 8);
    CleanupDir(cfg.outputDir);
    std::remove(path.c_str());
}

TEST(LoadConfig_BenchmarkRejectsInvalidNumClients) {
    auto path = WriteTempConfig(R"({
        "coordinator_address":"x:1","listen_port":9000,
        "test_mode":"set_local","worker_memory_mb":4096,"num_clients":0
    })");
    Config cfg;
    ASSERT_FALSE(LoadConfig(path, cfg));
    std::remove(path.c_str());
}

TEST(LoadConfig_BenchmarkRejectsNumClientsForLegacyModes) {
    auto path = WriteTempConfig(R"({
        "coordinator_address":"x:1","listen_port":9000,
        "test_mode":"get_cross_node","worker_memory_mb":4096,
        "num_clients":2,"remote_worker":{"host":"127.0.0.1","port":31501}
    })");
    Config cfg;
    ASSERT_FALSE(LoadConfig(path, cfg));
    std::remove(path.c_str());
}

TEST(LoadConfig_BenchmarkRejectsNegativeLimits) {
    auto path = WriteTempConfig(R"({
        "coordinator_address":"x:1","listen_port":9000,
        "test_mode":"set_local","worker_memory_mb":4096,"duration_seconds":-1
    })");
    Config cfg;
    ASSERT_FALSE(LoadConfig(path, cfg));
    std::remove(path.c_str());
}

TEST(LoadConfig_SetRemoteWithoutRemoteWorkerUsesDiscovery) {
    auto path = WriteTempConfig(R"({
        "coordinator_address":"x:1","listen_port":9000,
        "test_mode":"set_remote","worker_memory_mb":4096
    })");
    Config cfg;
    ASSERT_TRUE(LoadConfig(path, cfg));
    ASSERT_TRUE(cfg.ShouldDiscoverRemoteWorkerForSet());
    CleanupDir(cfg.outputDir);
    std::remove(path.c_str());
}

TEST(LoadConfig_TestMode_RemoteWorker) {
    auto path = WriteTempConfig(R"({
        "coordinator_address":"x:1","listen_port":9000,
        "test_mode":"set_remote","worker_memory_mb":4096,
        "remote_worker":{"host":"192.168.1.100","port":31501}
    })");
    Config cfg;
    ASSERT_TRUE(LoadConfig(path, cfg));
    ASSERT_EQ(cfg.remoteWorker.host, "192.168.1.100");
    ASSERT_EQ(cfg.remoteWorker.port, 31501);
    CleanupDir(cfg.outputDir);
    std::remove(path.c_str());
}

TEST(LoadConfig_GetRemoteDirectWithoutRemoteWorker) {
    auto path = WriteTempConfig(R"({
        "coordinator_address":"x:1","listen_port":9000,
        "test_mode":"get_remote_direct","worker_memory_mb":4096
    })");
    Config cfg;
    ASSERT_TRUE(LoadConfig(path, cfg));
    ASSERT_TRUE(cfg.remoteWorker.host.empty());
    ASSERT_TRUE(cfg.ShouldUseServiceDiscoveryForRemoteDirect());
    CleanupDir(cfg.outputDir);
    std::remove(path.c_str());
}

TEST(LoadConfig_GetRemoteDirectWithRemoteWorkerUsesDirectConnection) {
    auto path = WriteTempConfig(R"({
        "coordinator_address":"x:1","listen_port":9000,
        "test_mode":"get_remote_direct","worker_memory_mb":4096,
        "remote_worker":{"host":"192.0.2.10","port":31501}
    })");
    Config cfg;
    ASSERT_TRUE(LoadConfig(path, cfg));
    ASSERT_EQ(cfg.remoteWorker.host, "192.0.2.10");
    ASSERT_FALSE(cfg.ShouldUseServiceDiscoveryForRemoteDirect());
    CleanupDir(cfg.outputDir);
    std::remove(path.c_str());
}

TEST(LoadConfig_SetApi) {
    auto path = WriteTempConfig(R"({
        "coordinator_address":"x:1","listen_port":9000,
        "test_mode":"set_local","worker_memory_mb":4096,
        "set_api":"create_buffer"
    })");
    Config cfg;
    ASSERT_TRUE(LoadConfig(path, cfg));
    ASSERT_EQ(cfg.setApi, std::string("create_buffer"));
    CleanupDir(cfg.outputDir);
    std::remove(path.c_str());
}

TEST(LoadConfig_CleanupMethod_TTL) {
    auto path = WriteTempConfig(R"({
        "coordinator_address":"x:1","listen_port":9000,
        "test_mode":"set_local","worker_memory_mb":4096,
        "cleanup_method":"ttl","set_param":{"ttl_second":10}
    })");
    Config cfg;
    ASSERT_TRUE(LoadConfig(path, cfg));
    ASSERT_EQ(cfg.cleanupMethod, std::string("ttl"));
    ASSERT_EQ(cfg.ttlSeconds, 10u);
    CleanupDir(cfg.outputDir);
    std::remove(path.c_str());
}

TEST(LoadConfig_CleanupTTL_NoTTLSecond) {
    auto path = WriteTempConfig(R"({
        "coordinator_address":"x:1","listen_port":9000,
        "test_mode":"set_local","worker_memory_mb":4096,
        "cleanup_method":"ttl"
    })");
    Config cfg;
    ASSERT_FALSE(LoadConfig(path, cfg));
    std::remove(path.c_str());
}

TEST(LoadConfig_CleanupNoneForSet) {
    auto path = WriteTempConfig(R"({
        "coordinator_address":"x:1","listen_port":9000,
        "test_mode":"set_remote","worker_memory_mb":131072,
        "set_api":"create_buffer_raw","cleanup_method":"none"
    })");
    Config cfg;
    ASSERT_TRUE(LoadConfig(path, cfg));
    ASSERT_EQ(cfg.cleanupMethod, std::string("none"));
    ASSERT_EQ(cfg.workerMemoryMb, 131072);
    CleanupDir(cfg.outputDir);
    std::remove(path.c_str());
}

TEST(LoadConfig_CleanupNoneRejectsGet) {
    auto path = WriteTempConfig(R"({
        "coordinator_address":"x:1","listen_port":9000,
        "test_mode":"get_local","worker_memory_mb":4096,
        "cleanup_method":"none"
    })");
    Config cfg;
    ASSERT_FALSE(LoadConfig(path, cfg));
    std::remove(path.c_str());
}

TEST(LoadConfig_CleanupNoneRejectsTTL) {
    auto path = WriteTempConfig(R"({
        "coordinator_address":"x:1","listen_port":9000,
        "test_mode":"set_local","worker_memory_mb":4096,
        "cleanup_method":"none","set_param":{"ttl_second":10}
    })");
    Config cfg;
    ASSERT_FALSE(LoadConfig(path, cfg));
    std::remove(path.c_str());
}

TEST(LoadConfig_DurationAndRounds) {
    auto path = WriteTempConfig(R"({
        "coordinator_address":"x:1","listen_port":9000,
        "test_mode":"set_local","worker_memory_mb":4096,
        "duration_seconds":30,"total_rounds":5
    })");
    Config cfg;
    ASSERT_TRUE(LoadConfig(path, cfg));
    ASSERT_EQ(cfg.durationSeconds, 30);
    ASSERT_EQ(cfg.totalRounds, 5);
    ASSERT_EQ(cfg.roundCleanupWaitMs, DEFAULT_ROUND_CLEANUP_WAIT_MS);
    CleanupDir(cfg.outputDir);
    std::remove(path.c_str());
}

TEST(LoadConfig_RoundCleanupWait) {
    auto path = WriteTempConfig(R"({
        "coordinator_address":"x:1","listen_port":9000,
        "test_mode":"set_local","worker_memory_mb":4096,
        "round_cleanup_wait_ms":1500
    })");
    Config cfg;
    ASSERT_TRUE(LoadConfig(path, cfg));
    ASSERT_EQ(cfg.roundCleanupWaitMs, 1500);
    CleanupDir(cfg.outputDir);
    std::remove(path.c_str());
}

TEST(LoadConfig_NegativeRoundCleanupWait) {
    auto path = WriteTempConfig(R"({
        "coordinator_address":"x:1","listen_port":9000,
        "test_mode":"set_local","worker_memory_mb":4096,
        "round_cleanup_wait_ms":-1
    })");
    Config cfg;
    ASSERT_FALSE(LoadConfig(path, cfg));
    std::remove(path.c_str());
}

TEST(LoadConfig_ConnectOptions) {
    auto path = WriteTempConfig(R"({
        "coordinator_address":"x:1","listen_port":9000,
        "test_mode":"set_local","worker_memory_mb":4096,
        "connect_options":{
            "connect_timeout_ms":5000,
            "request_timeout_ms":50,
            "enable_local_cache":false,
            "data_placement_policy":"PREFERRED_META_OWNER",
            "fast_transport_mem_size":1073741824
        }
    })");
    Config cfg;
    ASSERT_TRUE(LoadConfig(path, cfg));
    ASSERT_EQ(cfg.connectTimeoutMs, 5000);
    ASSERT_EQ(cfg.requestTimeoutMs, 50);
    ASSERT_EQ(cfg.enableLocalCache, false);
    ASSERT_EQ(cfg.dataPlacementPolicy, datasystem::DataPlacementPolicy::PREFERRED_META_OWNER);
    ASSERT_EQ(cfg.fastTransportMemSize, 1073741824);
    CleanupDir(cfg.outputDir);
    std::remove(path.c_str());
}

TEST(LoadConfig_InvalidDataPlacementPolicy) {
    auto path = WriteTempConfig(R"({
        "coordinator_address":"x:1","listen_port":9000,
        "connect_options":{"data_placement_policy":"INVALID"}
    })");
    Config cfg;
    ASSERT_FALSE(LoadConfig(path, cfg));
    std::remove(path.c_str());
}

TEST(LoadConfig_CoordinatorAddress) {
    auto path = WriteTempConfig(
        R"({"coordinator_address":"127.0.0.1:31511","listen_port":9000})");
    Config cfg;
    ASSERT_TRUE(LoadConfig(path, cfg));
    ASSERT_EQ(cfg.coordinatorAddress, "127.0.0.1:31511");
    CleanupDir(cfg.outputDir);
    std::remove(path.c_str());
}

// --- RunMode tests ---

TEST(ParseRunMode_Valid) {
    ASSERT_EQ(ParseRunMode("pipeline"), RunMode::PIPELINE);
    ASSERT_EQ(ParseRunMode("cache"), RunMode::CACHE);
    ASSERT_EQ(ParseRunMode("benchmark"), RunMode::BENCHMARK);
}

TEST(ParseRunMode_Invalid) {
    ASSERT_EQ(ParseRunMode("unknown").has_value(), false);
    ASSERT_EQ(ParseRunMode("").has_value(), false);
}

TEST(LoadConfig_ModeAutoInfer_Pipeline) {
    auto path = WriteTempConfig(R"({"coordinator_address":"x:1","listen_port":9000})");
    Config cfg;
    ASSERT_TRUE(LoadConfig(path, cfg));
    ASSERT_EQ(cfg.runMode, RunMode::PIPELINE);
    CleanupDir(cfg.outputDir);
    std::remove(path.c_str());
}

TEST(LoadConfig_ModeAutoInfer_Benchmark) {
    auto path = WriteTempConfig(R"({
        "coordinator_address":"x:1","listen_port":9000,
        "test_mode":"set_local","worker_memory_mb":4096
    })");
    Config cfg;
    ASSERT_TRUE(LoadConfig(path, cfg));
    ASSERT_EQ(cfg.runMode, RunMode::BENCHMARK);
    CleanupDir(cfg.outputDir);
    std::remove(path.c_str());
}

TEST(LoadConfig_ModeAutoInfer_Cache) {
    auto path = WriteTempConfig(R"({
        "coordinator_address":"x:1","listen_port":9000,"key_pool_size":100
    })");
    Config cfg;
    ASSERT_TRUE(LoadConfig(path, cfg));
    ASSERT_EQ(cfg.runMode, RunMode::CACHE);
    CleanupDir(cfg.outputDir);
    std::remove(path.c_str());
}

TEST(LoadConfig_ModeExplicit_Pipeline) {
    auto path = WriteTempConfig(R"({
        "coordinator_address":"x:1","listen_port":9000,"mode":"pipeline"
    })");
    Config cfg;
    ASSERT_TRUE(LoadConfig(path, cfg));
    ASSERT_EQ(cfg.runMode, RunMode::PIPELINE);
    CleanupDir(cfg.outputDir);
    std::remove(path.c_str());
}

TEST(LoadConfig_ModeExplicit_Benchmark) {
    auto path = WriteTempConfig(R"({
        "coordinator_address":"x:1","listen_port":9000,"mode":"benchmark",
        "test_mode":"set_local","worker_memory_mb":4096
    })");
    Config cfg;
    ASSERT_TRUE(LoadConfig(path, cfg));
    ASSERT_EQ(cfg.runMode, RunMode::BENCHMARK);
    CleanupDir(cfg.outputDir);
    std::remove(path.c_str());
}

TEST(LoadConfig_ModeBenchmark_MissingTestMode) {
    auto path = WriteTempConfig(R"({
        "coordinator_address":"x:1","listen_port":9000,"mode":"benchmark",
        "worker_memory_mb":4096
    })");
    Config cfg;
    ASSERT_FALSE(LoadConfig(path, cfg));
    std::remove(path.c_str());
}

TEST(LoadConfig_ModeCache_MissingKeyPoolSize) {
    auto path = WriteTempConfig(R"({
        "coordinator_address":"x:1","listen_port":9000,"mode":"cache"
    })");
    Config cfg;
    ASSERT_FALSE(LoadConfig(path, cfg));
    std::remove(path.c_str());
}

TEST(LoadConfig_ModePipeline_InvalidRole) {
    auto path = WriteTempConfig(R"({
        "coordinator_address":"x:1","listen_port":9000,"mode":"pipeline","role":"invalid"
    })");
    Config cfg;
    ASSERT_FALSE(LoadConfig(path, cfg));
    std::remove(path.c_str());
}

// --- MixedMode tests ---

TEST(ParseTestMode_MixedLocalSetGet) {
    ASSERT_TRUE(ParseTestMode("mixed_local_set_get") == TestMode::MIXED_LOCAL_SET_GET);
}

TEST(ParseTestMode_MixedRemoteSetGet) {
    ASSERT_TRUE(ParseTestMode("mixed_remote_set_get") == TestMode::MIXED_REMOTE_SET_GET);
}

TEST(ParseTestMode_MixedLocalSetCrossGet) {
    ASSERT_TRUE(ParseTestMode("mixed_local_set_cross_get") == TestMode::MIXED_LOCAL_SET_CROSS_GET);
}

TEST(ParseTestMode_MixedRemoteSetRemoteCrossGet) {
    ASSERT_TRUE(ParseTestMode("mixed_remote_set_remote_cross_get") == TestMode::MIXED_REMOTE_SET_REMOTE_CROSS_GET);
}

TEST(IsMixedMode_MixedModes) {
    ASSERT_TRUE(IsMixedMode(TestMode::MIXED_LOCAL_SET_GET));
    ASSERT_TRUE(IsMixedMode(TestMode::MIXED_REMOTE_SET_GET));
    ASSERT_TRUE(IsMixedMode(TestMode::MIXED_LOCAL_SET_CROSS_GET));
    ASSERT_TRUE(IsMixedMode(TestMode::MIXED_REMOTE_SET_REMOTE_CROSS_GET));
    ASSERT_FALSE(IsMixedMode(TestMode::SET_LOCAL));
    ASSERT_FALSE(IsMixedMode(TestMode::NONE));
}

TEST(NeedsRemoteWorker_MixedModes) {
    ASSERT_FALSE(NeedsRemoteWorker(TestMode::MIXED_LOCAL_SET_GET));
    ASSERT_TRUE(NeedsRemoteWorker(TestMode::MIXED_REMOTE_SET_GET));
    ASSERT_TRUE(NeedsRemoteWorker(TestMode::MIXED_LOCAL_SET_CROSS_GET));
    ASSERT_TRUE(NeedsRemoteWorker(TestMode::MIXED_REMOTE_SET_REMOTE_CROSS_GET));
}

TEST(ParseMixedKeyStrategy_All) {
    ASSERT_TRUE(ParseMixedKeyStrategy("same_keys").value() == MixedKeyStrategy::SAME_KEYS);
    ASSERT_TRUE(ParseMixedKeyStrategy("read_prev").value() == MixedKeyStrategy::READ_PREV);
    ASSERT_TRUE(ParseMixedKeyStrategy("independent").value() == MixedKeyStrategy::INDEPENDENT);
    ASSERT_TRUE(!ParseMixedKeyStrategy("unknown").has_value());
    ASSERT_TRUE(!ParseMixedKeyStrategy("").has_value());
}

TEST(LoadConfig_MixedMode_InvalidStrategy) {
    auto path = WriteTempConfig(R"({
        "coordinator_address":"x:1","listen_port":9000,
        "test_mode":"mixed_local_set_get","worker_memory_mb":4096,
        "set_ratio":0.5,"mixed_key_strategy":"invalid_strategy"
    })");
    Config cfg;
    ASSERT_FALSE(LoadConfig(path, cfg));
    std::remove(path.c_str());
}

TEST(LoadConfig_MixedMode_SetRatioOne) {
    auto path = WriteTempConfig(R"({
        "coordinator_address":"x:1","listen_port":9000,
        "test_mode":"mixed_local_set_get","worker_memory_mb":4096,
        "set_ratio":1.0
    })");
    Config cfg;
    ASSERT_FALSE(LoadConfig(path, cfg));
    std::remove(path.c_str());
}

TEST(LoadConfig_MixedMode_NumThreadsOne) {
    auto path = WriteTempConfig(R"({
        "coordinator_address":"x:1","listen_port":9000,
        "test_mode":"mixed_local_set_get","worker_memory_mb":4096,
        "num_threads":1,"set_ratio":0.5
    })");
    Config cfg;
    ASSERT_FALSE(LoadConfig(path, cfg));
    std::remove(path.c_str());
}

TEST(LoadConfig_MixedMode_IndependentPlusTTL) {
    auto path = WriteTempConfig(R"({
        "coordinator_address":"x:1","listen_port":9000,
        "test_mode":"mixed_local_set_get","worker_memory_mb":4096,
        "set_ratio":0.5,"mixed_key_strategy":"independent",
        "cleanup_method":"ttl","set_param":{"ttl_second":10}
    })");
    Config cfg;
    ASSERT_FALSE(LoadConfig(path, cfg));
    std::remove(path.c_str());
}

// --- MSet/MGet ParseTestMode tests ---

TEST(ParseTestMode_MsetLocal) {
    ASSERT_TRUE(ParseTestMode("mset_local") == TestMode::MSET_LOCAL);
}

TEST(ParseTestMode_MsetRemote) {
    ASSERT_TRUE(ParseTestMode("mset_remote") == TestMode::MSET_REMOTE);
}

TEST(ParseTestMode_MgetLocal) {
    ASSERT_TRUE(ParseTestMode("mget_local") == TestMode::MGET_LOCAL);
}

TEST(ParseTestMode_MgetCrossNode) {
    ASSERT_TRUE(ParseTestMode("mget_cross_node") == TestMode::MGET_CROSS_NODE);
}

TEST(ParseTestMode_MgetRemoteDirect) {
    ASSERT_TRUE(ParseTestMode("mget_remote_direct") == TestMode::MGET_REMOTE_DIRECT);
}

TEST(ParseTestMode_MgetRemoteCross) {
    ASSERT_TRUE(ParseTestMode("mget_remote_cross") == TestMode::MGET_REMOTE_CROSS);
}

TEST(NeedsRemoteWorker_MSetMGet) {
    ASSERT_FALSE(NeedsRemoteWorker(TestMode::MSET_LOCAL));
    ASSERT_TRUE(NeedsRemoteWorker(TestMode::MSET_REMOTE));
    ASSERT_FALSE(NeedsRemoteWorker(TestMode::MGET_LOCAL));
    ASSERT_TRUE(NeedsRemoteWorker(TestMode::MGET_CROSS_NODE));
    ASSERT_TRUE(NeedsRemoteWorker(TestMode::MGET_REMOTE_DIRECT));
    ASSERT_TRUE(NeedsRemoteWorker(TestMode::MGET_REMOTE_CROSS));
}

TEST(IsGetMode_MGetModes) {
    ASSERT_TRUE(IsGetMode(TestMode::MGET_LOCAL));
    ASSERT_TRUE(IsGetMode(TestMode::MGET_CROSS_NODE));
    ASSERT_TRUE(IsGetMode(TestMode::MGET_REMOTE_DIRECT));
    ASSERT_TRUE(IsGetMode(TestMode::MGET_REMOTE_CROSS));
    ASSERT_FALSE(IsGetMode(TestMode::MSET_LOCAL));
    ASSERT_FALSE(IsGetMode(TestMode::MSET_REMOTE));
}

TEST(IsMSetMode_All) {
    ASSERT_TRUE(IsMSetMode(TestMode::MSET_LOCAL));
    ASSERT_TRUE(IsMSetMode(TestMode::MSET_REMOTE));
    ASSERT_FALSE(IsMSetMode(TestMode::SET_LOCAL));
    ASSERT_FALSE(IsMSetMode(TestMode::MGET_LOCAL));
}

TEST(IsMGetMode_All) {
    ASSERT_TRUE(IsMGetMode(TestMode::MGET_LOCAL));
    ASSERT_TRUE(IsMGetMode(TestMode::MGET_CROSS_NODE));
    ASSERT_TRUE(IsMGetMode(TestMode::MGET_REMOTE_DIRECT));
    ASSERT_TRUE(IsMGetMode(TestMode::MGET_REMOTE_CROSS));
    ASSERT_FALSE(IsMGetMode(TestMode::MSET_LOCAL));
    ASSERT_FALSE(IsMGetMode(TestMode::GET_LOCAL));
}

TEST(LoadConfig_MsetMGet_BatchSizeDefault) {
    auto path = WriteTempConfig(R"({
        "coordinator_address":"x:1","listen_port":9000,
        "test_mode":"mset_local","worker_memory_mb":4096
    })");
    Config cfg;
    ASSERT_TRUE(LoadConfig(path, cfg));
    ASSERT_EQ(cfg.msetBatchSize, 8);
    ASSERT_EQ(cfg.mgetBatchSize, 8);
    CleanupDir(cfg.outputDir);
    std::remove(path.c_str());
}

TEST(LoadConfig_MsetMGet_BatchSizeCustom) {
    auto path = WriteTempConfig(R"({
        "coordinator_address":"x:1","listen_port":9000,
        "test_mode":"mset_local","worker_memory_mb":4096,
        "mset_batch_size":32,"mget_batch_size":16
    })");
    Config cfg;
    ASSERT_TRUE(LoadConfig(path, cfg));
    ASSERT_EQ(cfg.msetBatchSize, 32);
    ASSERT_EQ(cfg.mgetBatchSize, 16);
    CleanupDir(cfg.outputDir);
    std::remove(path.c_str());
}

TEST(LoadConfig_MsetBatchSize_Invalid) {
    auto path = WriteTempConfig(R"({
        "coordinator_address":"x:1","listen_port":9000,
        "test_mode":"mset_local","worker_memory_mb":4096,
        "mset_batch_size":0
    })");
    Config cfg;
    ASSERT_FALSE(LoadConfig(path, cfg));
    std::remove(path.c_str());
}

TEST(LoadConfig_MgetBatchSize_Invalid) {
    auto path = WriteTempConfig(R"({
        "coordinator_address":"x:1","listen_port":9000,
        "test_mode":"mget_local","worker_memory_mb":4096,
        "mget_batch_size":0
    })");
    Config cfg;
    ASSERT_FALSE(LoadConfig(path, cfg));
    std::remove(path.c_str());
}


TEST(LoadConfig_MixedMode_ValidRatio) {
    auto path = WriteTempConfig(R"({
        "coordinator_address":"x:1","listen_port":9000,
        "test_mode":"mixed_local_set_get","worker_memory_mb":4096,
        "set_ratio":0.7
    })");
    Config cfg;
    ASSERT_TRUE(LoadConfig(path, cfg));
    ASSERT_EQ(cfg.setRatio, 0.7);
    CleanupDir(cfg.outputDir);
    std::remove(path.c_str());
}

// --- CPU affinity config ---

TEST(LoadConfig_CpuAffinity) {
    auto path = WriteTempConfig(R"({"coordinator_address":"x:1","listen_port":9000,"cpu_affinity":"0-7"})");
    Config cfg;
    ASSERT_TRUE(LoadConfig(path, cfg));
    ASSERT_EQ(cfg.cpuAffinity, std::string("0-7"));
    CleanupDir(cfg.outputDir);
    std::remove(path.c_str());
}

TEST(LoadConfig_CpuAffinity_Default) {
    auto path = WriteTempConfig(R"({"coordinator_address":"x:1","listen_port":9000})");
    Config cfg;
    ASSERT_TRUE(LoadConfig(path, cfg));
    ASSERT_EQ(cfg.cpuAffinity, std::string(""));
    CleanupDir(cfg.outputDir);
    std::remove(path.c_str());
}

TEST(LoadConfig_CpuAffinity_CommaList) {
    auto path = WriteTempConfig(R"({"coordinator_address":"x:1","listen_port":9000,"cpu_affinity":"0,2,4,6"})");
    Config cfg;
    ASSERT_TRUE(LoadConfig(path, cfg));
    ASSERT_EQ(cfg.cpuAffinity, std::string("0,2,4,6"));
    CleanupDir(cfg.outputDir);
    std::remove(path.c_str());
}

// --- NUMA node config ---

TEST(LoadConfig_NumaNode) {
    auto path = WriteTempConfig(R"({"coordinator_address":"x:1","listen_port":9000,"numa_node":0})");
    Config cfg;
    ASSERT_TRUE(LoadConfig(path, cfg));
    ASSERT_EQ(cfg.numaNode, 0);
    CleanupDir(cfg.outputDir);
    std::remove(path.c_str());
}

TEST(LoadConfig_NumaNode_Default) {
    auto path = WriteTempConfig(R"({"coordinator_address":"x:1","listen_port":9000})");
    Config cfg;
    ASSERT_TRUE(LoadConfig(path, cfg));
    ASSERT_EQ(cfg.numaNode, -1);
    CleanupDir(cfg.outputDir);
    std::remove(path.c_str());
}

TEST(LoadConfig_NumaNode_Negative) {
    auto path = WriteTempConfig(R"({"coordinator_address":"x:1","listen_port":9000,"numa_node":-1})");
    Config cfg;
    ASSERT_TRUE(LoadConfig(path, cfg));
    ASSERT_EQ(cfg.numaNode, -1);
    CleanupDir(cfg.outputDir);
    std::remove(path.c_str());
}

// --- Benchmark mode with cpu_affinity + numa_node ---

TEST(LoadConfig_BenchmarkWithAffinity) {
    auto path = WriteTempConfig(R"({
        "coordinator_address":"x:1","listen_port":9000,
        "test_mode":"set_local","worker_memory_mb":4096,
        "cpu_affinity":"0-3","numa_node":0
    })");
    Config cfg;
    ASSERT_TRUE(LoadConfig(path, cfg));
    ASSERT_EQ(cfg.runMode, RunMode::BENCHMARK);
    ASSERT_EQ(cfg.cpuAffinity, std::string("0-3"));
    ASSERT_EQ(cfg.numaNode, 0);
    CleanupDir(cfg.outputDir);
    std::remove(path.c_str());
}

// --- verify config ---

TEST(LoadConfig_Verify_Default) {
    auto path = WriteTempConfig(R"({"coordinator_address":"x:1","listen_port":9000})");
    Config cfg;
    ASSERT_TRUE(LoadConfig(path, cfg));
    ASSERT_EQ(cfg.verifyLevel, std::string("size"));
    ASSERT_EQ(cfg.verifySampleBytes, 4096ULL);
    ASSERT_EQ(cfg.verifySampleStepBytes, 1024ULL * 1024);
    ASSERT_FALSE(cfg.verifyFailOp);
    CleanupDir(cfg.outputDir);
    std::remove(path.c_str());
}

TEST(LoadConfig_Verify_FullWithFailOp) {
    auto path = WriteTempConfig(R"({
        "coordinator_address":"x:1","listen_port":9000,
        "verify":{"level":"full","fail_op":true}
    })");
    Config cfg;
    ASSERT_TRUE(LoadConfig(path, cfg));
    ASSERT_EQ(cfg.verifyLevel, std::string("full"));
    ASSERT_TRUE(cfg.verifyFailOp);
    CleanupDir(cfg.outputDir);
    std::remove(path.c_str());
}

TEST(LoadConfig_Verify_SampleSizeStrings) {
    auto path = WriteTempConfig(R"({
        "coordinator_address":"x:1","listen_port":9000,
        "verify":{"level":"sample","sample_bytes":"8KB","sample_step":"512KB"}
    })");
    Config cfg;
    ASSERT_TRUE(LoadConfig(path, cfg));
    ASSERT_EQ(cfg.verifyLevel, std::string("sample"));
    ASSERT_EQ(cfg.verifySampleBytes, 8192ULL);
    ASSERT_EQ(cfg.verifySampleStepBytes, 512ULL * 1024);
    CleanupDir(cfg.outputDir);
    std::remove(path.c_str());
}

TEST(LoadConfig_Verify_SampleSizeInts) {
    auto path = WriteTempConfig(R"({
        "coordinator_address":"x:1","listen_port":9000,
        "verify":{"level":"sample","sample_bytes":2048,"sample_step":65536}
    })");
    Config cfg;
    ASSERT_TRUE(LoadConfig(path, cfg));
    ASSERT_EQ(cfg.verifySampleBytes, 2048ULL);
    ASSERT_EQ(cfg.verifySampleStepBytes, 65536ULL);
    CleanupDir(cfg.outputDir);
    std::remove(path.c_str());
}

TEST(LoadConfig_Verify_OffLevel) {
    auto path = WriteTempConfig(R"({
        "coordinator_address":"x:1","listen_port":9000,
        "verify":{"level":"off"}
    })");
    Config cfg;
    ASSERT_TRUE(LoadConfig(path, cfg));
    ASSERT_EQ(cfg.verifyLevel, std::string("off"));
    CleanupDir(cfg.outputDir);
    std::remove(path.c_str());
}

TEST(LoadConfig_Verify_BadLevelRejected) {
    auto path = WriteTempConfig(R"({
        "coordinator_address":"x:1","listen_port":9000,
        "verify":{"level":"strict"}
    })");
    Config cfg;
    ASSERT_FALSE(LoadConfig(path, cfg));
    std::remove(path.c_str());
}

TEST(LoadConfig_Verify_ZeroSampleBytesRejected) {
    auto path = WriteTempConfig(R"({
        "coordinator_address":"x:1","listen_port":9000,
        "verify":{"level":"sample","sample_bytes":0}
    })");
    Config cfg;
    ASSERT_FALSE(LoadConfig(path, cfg));
    std::remove(path.c_str());
}

// --- Background CPU load (bg_cpu_load block) ---

TEST(BgCpuLoad_DefaultDisabled) {
    // No block: the loader stays inert — legacy configs unaffected.
    auto path = WriteTempConfig(R"({
        "coordinator_address":"x:1","listen_port":9000
    })");
    Config cfg;
    ASSERT_TRUE(LoadConfig(path, cfg));
    ASSERT_FALSE(cfg.bgCpuLoad.present);
    CleanupDir(cfg.outputDir);
    std::remove(path.c_str());
}

TEST(BgCpuLoad_ParsesBlock) {
    auto path = WriteTempConfig(R"({
        "coordinator_address":"x:1","listen_port":9000,
        "bg_cpu_load":{"bg_thread_count":4,"bg_cpu_percent":50}
    })");
    Config cfg;
    ASSERT_TRUE(LoadConfig(path, cfg));
    ASSERT_TRUE(cfg.bgCpuLoad.present);
    ASSERT_EQ(cfg.bgCpuLoad.threadCount, 4);
    ASSERT_EQ(cfg.bgCpuLoad.cpuPercent, 50.0);
    CleanupDir(cfg.outputDir);
    std::remove(path.c_str());
}

TEST(BgCpuLoad_RejectsInvalidPercent) {
    auto path = WriteTempConfig(R"({
        "coordinator_address":"x:1","listen_port":9000,
        "bg_cpu_load":{"bg_thread_count":4,"bg_cpu_percent":150}
    })");
    Config cfg;
    ASSERT_FALSE(LoadConfig(path, cfg));
    // LoadConfig creates the metrics outputDir before validation
    // rejects the block, so clean it up too; guarded because an
    // early-reject parse leaves outputDir empty.
    if (!cfg.outputDir.empty()) CleanupDir(cfg.outputDir);
    std::remove(path.c_str());
}

// --- Hybrid homogeneous role mode (docs/append-flow-design.md §2) ---
// Mirrors gen-config --role-mode hybrid output: every node role=hybrid,
// notify_pipeline carries append, append_done present.

static std::string HybridRoleNodesJson(int count, const std::string &role) {
    std::string nodes;
    for (int i = 0; i < count; i++) {
        nodes += std::string(i ? "," : "") + "{\"host\":\"10.0.0." + std::to_string(i + 1)
                + "\",\"port\":9000,\"instance_id\":" + std::to_string(i)
                + ",\"role\":\"" + role + "\"}";
    }
    return nodes;
}

// Partial static split: the first `writerCount` nodes are writers, the rest
// readers — the mixed shape gen-config --writer-count produces.
static std::string MixedRoleNodesJson(int count, int writerCount) {
    std::string nodes;
    for (int i = 0; i < count; i++) {
        const std::string role = (i < writerCount) ? "writer" : "reader";
        nodes += std::string(i ? "," : "") + "{\"host\":\"10.0.0." + std::to_string(i + 1)
                + "\",\"port\":9000,\"instance_id\":" + std::to_string(i)
                + ",\"role\":\"" + role + "\"}";
    }
    return nodes;
}

// "end":0 absorbs the helper's trailing comma so every optional field can
// simply be omitted without recomma-ing the whole template.
static std::string HybridRoleConfig(int nodeCount, int notifyCount,
                                    const std::string &localRole = "hybrid",
                                    const std::string &notifyPipeline = "\"getBuffer\",\"append\"",
                                    const std::string &nodeRole = "hybrid",
                                    const std::string &appendDone =
                                        "\"append_done\":{\"timeout_ms\":5000,\"fanout\":5}",
                                    const std::string &nodesJson = "")
{
    std::string json = "{";
    auto add = [&json](const std::string &kv) { json += "\n        " + kv + ","; };
    add("\"coordinator_address\":\"x:1\"");
    add("\"listen_port\":9000");
    add("\"mode\":\"pipeline\"");
    add("\"instance_id\":0");
    add("\"pipeline\":[\"setStringView\"]");
    add("\"role\":\"" + localRole + "\"");
    add("\"notify_pipeline\":[" + notifyPipeline + "]");
    add("\"connect_options\":{\"enable_local_cache\":false}");
    add("\"data_sizes\":[\"1MB\"]");
    add("\"notify_count\":" + std::to_string(notifyCount));
    add("\"nodes\":[" + (nodesJson.empty() ? HybridRoleNodesJson(nodeCount, nodeRole)
                                           : nodesJson) + "]");
    if (!appendDone.empty()) {
        add(appendDone);
    }
    json += "\n        \"end\":0\n    }";
    return json;
}

TEST(HybridRole_AcceptsAllHybridDeployment) {
    auto path = WriteTempConfig(HybridRoleConfig(11, 9));
    Config cfg;
    ASSERT_TRUE(LoadConfig(path, cfg));
    ASSERT_EQ(cfg.role, std::string("hybrid"));
    ASSERT_TRUE(cfg.appendFlowEnabled);
    CleanupDir(cfg.outputDir);
    std::remove(path.c_str());
}

TEST(HybridRole_RejectsMixedStaticLocalRole) {
    // nodes carry hybrid roles but the local role stays writer: mixed
    // deployment, routing would be ambiguous.
    auto path = WriteTempConfig(HybridRoleConfig(11, 9, "writer"));
    Config cfg;
    ASSERT_FALSE(LoadConfig(path, cfg));
    std::remove(path.c_str());
}

TEST(HybridRole_RejectsPipelineWithoutAppend) {
    auto path = WriteTempConfig(HybridRoleConfig(11, 9, "hybrid", "\"getBuffer\""));
    Config cfg;
    ASSERT_FALSE(LoadConfig(path, cfg));
    std::remove(path.c_str());
}

TEST(HybridRole_RejectsNonHybridNodeRole) {
    auto path = WriteTempConfig(HybridRoleConfig(11, 9, "hybrid",
                                                 "\"getBuffer\",\"append\"", "reader"));
    Config cfg;
    ASSERT_FALSE(LoadConfig(path, cfg));
    std::remove(path.c_str());
}

TEST(HybridRole_RejectsTooFewNodes) {
    // 3 nodes cannot seat 1 writer + >= 2 readers + 1 judge.
    auto path = WriteTempConfig(HybridRoleConfig(3, 1));
    Config cfg;
    ASSERT_FALSE(LoadConfig(path, cfg));
    std::remove(path.c_str());
}

TEST(HybridRole_RejectsNotifyCountWithoutJudgeSlot) {
    // 11 nodes: notify_count must stay <= 9 so one peer is left to judge.
    auto path = WriteTempConfig(HybridRoleConfig(11, 10));
    Config cfg;
    ASSERT_FALSE(LoadConfig(path, cfg));
    std::remove(path.c_str());
}

TEST(HybridRole_RejectsMissingAppendDone) {
    // Rule 7: a hybrid instance takes judge turns, so it must carry the
    // barrier block even without a dedicated aggregator node.
    auto path = WriteTempConfig(HybridRoleConfig(11, 9, "hybrid",
                                                 "\"getBuffer\",\"append\"", "hybrid", ""));
    Config cfg;
    ASSERT_FALSE(LoadConfig(path, cfg));
    std::remove(path.c_str());
}

TEST(HybridRole_ImplicitPromotion_AllWriterWithAppendDone) {
    // The webui/hand-written homogeneous shape: every node role=writer plus
    // an append_done block means the full relay is wanted — the loader
    // promotes the whole deployment to hybrid (docs §2.2).
    auto path = WriteTempConfig(HybridRoleConfig(11, 9, "writer",
                                                 "\"getBuffer\",\"append\"", "writer",
                                                 "\"append_done\":{\"timeout_ms\":5000,\"fanout\":5}"));
    Config cfg;
    ASSERT_TRUE(LoadConfig(path, cfg));
    ASSERT_EQ(cfg.role, std::string("hybrid"));            // promoted
    ASSERT_EQ(cfg.nodes[3].role, std::string("hybrid"));   // nodes normalized too
    ASSERT_TRUE(cfg.appendFlowEnabled);
    CleanupDir(cfg.outputDir);
    std::remove(path.c_str());
}

TEST(HybridRole_ImplicitPureAppend_AllWriterWithoutAppendDone) {
    // Same shape without append_done: pure append load test — no barrier,
    // no aggregate read. Stays role=writer and must not be rejected for a
    // missing reader pool.
    auto path = WriteTempConfig(HybridRoleConfig(11, 9, "writer",
                                                 "\"getBuffer\",\"append\"", "writer", ""));
    Config cfg;
    ASSERT_TRUE(LoadConfig(path, cfg));
    ASSERT_EQ(cfg.role, std::string("writer"));
    ASSERT_EQ(cfg.nodes[3].role, std::string("writer"));
    ASSERT_TRUE(cfg.appendFlowEnabled);
    CleanupDir(cfg.outputDir);
    std::remove(path.c_str());
}

TEST(HybridRole_ImplicitPromotion_StillAppliesHybridChecks) {
    // Promotion happens BEFORE validation, so the hybrid rules (nodes >= 4,
    // notify_count <= n-2) reject broken shapes at startup.
    auto path = WriteTempConfig(HybridRoleConfig(3, 1, "writer",
                                                 "\"getBuffer\",\"append\"", "writer",
                                                 "\"append_done\":{\"timeout_ms\":5000,\"fanout\":2}"));
    Config cfg;
    ASSERT_FALSE(LoadConfig(path, cfg));
    std::remove(path.c_str());

    path = WriteTempConfig(HybridRoleConfig(11, 10, "writer",
                                            "\"getBuffer\",\"append\"", "writer",
                                            "\"append_done\":{\"timeout_ms\":5000,\"fanout\":5}"));
    ASSERT_FALSE(LoadConfig(path, cfg));
    std::remove(path.c_str());
}

TEST(HybridRole_ImplicitPromotion_MixedWriterReaderWithAppendDone) {
    // Partial static split (2 writers + 9 readers) + append_done: the relay
    // flow is homogeneous by design, so the whole deployment is promoted to
    // hybrid instead of silently degrading to the barrier-less shape.
    auto path = WriteTempConfig(HybridRoleConfig(11, 9, "writer",
                                                 "\"getBuffer\",\"append\"", "",
                                                 "\"append_done\":{\"timeout_ms\":5000,\"fanout\":5}",
                                                 MixedRoleNodesJson(11, 2)));
    Config cfg;
    ASSERT_TRUE(LoadConfig(path, cfg));
    ASSERT_EQ(cfg.role, std::string("hybrid"));            // promoted
    ASSERT_EQ(cfg.nodes[0].role, std::string("hybrid"));   // writers normalized
    ASSERT_EQ(cfg.nodes[3].role, std::string("hybrid"));   // readers normalized
    ASSERT_TRUE(cfg.appendFlowEnabled);
    CleanupDir(cfg.outputDir);
    std::remove(path.c_str());
}

TEST(HybridRole_ImplicitPromotion_MixedReaderLocalRoleAlsoPromotes) {
    // Every instance of the mixed split runs the same promotion — the reader
    // side must promote itself too, or routing would split.
    auto path = WriteTempConfig(HybridRoleConfig(11, 9, "reader",
                                                 "\"getBuffer\",\"append\"", "",
                                                 "\"append_done\":{\"timeout_ms\":5000,\"fanout\":5}",
                                                 MixedRoleNodesJson(11, 2)));
    Config cfg;
    ASSERT_TRUE(LoadConfig(path, cfg));
    ASSERT_EQ(cfg.role, std::string("hybrid"));
    ASSERT_EQ(cfg.nodes[3].role, std::string("hybrid"));
    CleanupDir(cfg.outputDir);
    std::remove(path.c_str());
}

TEST(HybridRole_ImplicitPureAppend_MixedWithoutAppendDoneStaysStatic) {
    // Mixed split without append_done: legacy barrier-less pure-append
    // shape — roles are left untouched.
    auto path = WriteTempConfig(HybridRoleConfig(11, 9, "writer",
                                                 "\"getBuffer\",\"append\"", "",
                                                 "", MixedRoleNodesJson(11, 2)));
    Config cfg;
    ASSERT_TRUE(LoadConfig(path, cfg));
    ASSERT_EQ(cfg.role, std::string("writer"));
    ASSERT_EQ(cfg.nodes[0].role, std::string("writer"));
    ASSERT_EQ(cfg.nodes[3].role, std::string("reader"));
    CleanupDir(cfg.outputDir);
    std::remove(path.c_str());
}

TEST(HybridRole_RejectsHybridNodeAmongStaticNodes) {
    // A hybrid node mixed into a writer/reader pool is still an ambiguous
    // layout: no promotion, rejected by the homogeneous check.
    std::string nodes = HybridRoleNodesJson(10, "writer");
    nodes += ",{\"host\":\"10.0.0.11\",\"port\":9000,\"instance_id\":10,\"role\":\"hybrid\"}";
    auto path = WriteTempConfig(HybridRoleConfig(11, 9, "writer",
                                                 "\"getBuffer\",\"append\"", "",
                                                 "\"append_done\":{\"timeout_ms\":5000,\"fanout\":5}",
                                                 nodes));
    Config cfg;
    ASSERT_FALSE(LoadConfig(path, cfg));
    std::remove(path.c_str());
}

TEST(HybridRole_FanoutBoundedByReaderPool) {
    // Reader pool = every OTHER instance (10 of 11): fanout 10 passes, 11 fails.
    auto path = WriteTempConfig(HybridRoleConfig(11, 9, "hybrid",
                                                 "\"getBuffer\",\"append\"", "hybrid",
                                                 "\"append_done\":{\"timeout_ms\":5000,\"fanout\":10}"));
    Config cfg;
    ASSERT_TRUE(LoadConfig(path, cfg));
    CleanupDir(cfg.outputDir);
    std::remove(path.c_str());

    // Fresh Config: LoadConfig accumulates into the given cfg (nodes /
    // data_sizes push_back), so reusing cfg would double the node list
    // (11+11) and inflate the reader pool — fanout 11 would then pass.
    path = WriteTempConfig(HybridRoleConfig(11, 9, "hybrid",
                                            "\"getBuffer\",\"append\"", "hybrid",
                                            "\"append_done\":{\"timeout_ms\":5000,\"fanout\":11}"));
    Config cfg2;
    ASSERT_FALSE(LoadConfig(path, cfg2));
    std::remove(path.c_str());
}
