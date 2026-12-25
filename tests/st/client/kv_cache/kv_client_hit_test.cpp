/**
 * Copyright (c) Huawei Technologies Co., Ltd. 2025. All rights reserved.
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 * http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

#include <cerrno>
#include <gtest/gtest.h>
#include <algorithm>
#include <chrono>
#include <array>
#include <cstdlib>
#include <functional>
#include <future>
#include <regex>
#include <string>
#include <string_view>
#include <thread>
#include <vector>

#include "common.h"
#include "client/object_cache/oc_client_common.h"
#include "datasystem/common/inject/inject_point.h"
#include "datasystem/common/log/log_manager.h"
#include "datasystem/common/util/format.h"
#include "datasystem/utils/status.h"

namespace datasystem {
namespace st {
class KVClientHitTest : public OCClientCommon {
public:
    std::vector<std::string> workerAddress_;

    void SetClusterSetupOptions(ExternalClusterOptions &opts) override
    {
        auto workerNum = 3;
        opts.numOBS = 1;
        opts.numWorkers = workerNum;
        opts.numCoordinators = 1;
        opts.systemAccessKey.clear();
        opts.systemSecretKey.clear();
        opts.tenantAccessKey.clear();
        opts.tenantSecretKey.clear();
        std::string hostIp = "127.0.0.1";
        opts.workerConfigs.emplace_back(hostIp, GetFreePort());
        for (auto addr : opts.workerConfigs) {
            workerAddress_.emplace_back(addr.ToString());
        }
        opts.workerGflagParams = "-log_monitor_interval_ms=1000 -shared_memory_size_mb=1 -v=1 ";
        opts.enableSpill = true;
        opts.numCoordinators = 1;
    }

    void SetUp() override
    {
        DS_ASSERT_OK(inject::Set("ObjectClientImpl.ClientWorkerWarmup.skip", "call()"));
        ExternalClusterTest::SetUp();
        DS_ASSERT_OK(cluster_->GetWorkerAddr(0, workerAddr_));
    }

    void TearDown() override
    {
        (void)inject::Clear("ObjectClientImpl.ClientWorkerWarmup.skip");
        ExternalClusterTest::TearDown();
    }
    Status StrInWorkerLog(int workerIdx, const char *logFile, const std::string &str)
    {
        auto logPath = FormatString("%s/worker%d/log/%s", cluster_->GetRootDir(), workerIdx, logFile);
        std::ifstream ifs(logPath);
        std::stringstream buffer;
        buffer << ifs.rdbuf();
        CHECK_FAIL_RETURN_STATUS((buffer.str().find(str) != std::string::npos), K_NOT_FOUND, "not find string");
        return Status::OK();
    }

    Status StrInResLog(int workerIdx, const std::string &str)
    {
        return StrInWorkerLog(workerIdx, "resource.log", str);
    }

    // Access entries go through an async bounded buffer that reliably flushes on graceful worker
    // shutdown (same pattern as the latency_summary access.log assertions).
    Status StrInAccessLog(int workerIdx, const std::string &str)
    {
        constexpr int retryTimes = 50;
        constexpr auto retryInterval = std::chrono::milliseconds(100);
        for (int i = 0; i < retryTimes; ++i) {
            (void)LogManager::DoLogMonitorWrite();
            if (StrInWorkerLog(workerIdx, "access.log", str).IsOk()) {
                return Status::OK();
            }
            std::this_thread::sleep_for(retryInterval);
        }
        return StrInWorkerLog(workerIdx, "access.log", str);
    }

    // Returns the index of the worker whose resource log contains str, or -1 when no worker matches.
    int FindWorkerWithResLog(const std::string &str)
    {
        for (size_t i = 0; i < cluster_->GetWorkerNum(); i++) {
            if (StrInResLog(static_cast<int>(i), str).IsOk()) {
                return static_cast<int>(i);
            }
        }
        return -1;
    }

protected:
    HostPort workerAddr_;
    int logInterval = 1;
    int kb800 = 800 * 1024;

    // Keep routed requests on the same no-auth configuration as the rest of this fixture.
    void InitRoutedKVClient(uint32_t workerIndex, std::shared_ptr<KVClient> &client)
    {
        ConnectOptions options;
        InitConnectOpt(workerIndex, options);
        options.accessKey.clear();
        options.secretKey.Clear();
        options.enableLocalCache = false;
        options.dataPlacementPolicy = DataPlacementPolicy::PREFERRED_META_OWNER;
        client = std::make_shared<KVClient>(options);
        DS_ASSERT_OK(client->Init());
    }
};

class KVClientBatchDiskHitTest : public KVClientHitTest {
public:
    void CheckMultiObjectDiskHit(const std::string &admissionAction = "");

    void SetClusterSetupOptions(ExternalClusterOptions &opts) override
    {
        KVClientHitTest::SetClusterSetupOptions(opts);
        opts.workerGflagParams += " -spill_io_mode=direct_io_uring -arena_per_tenant=1";
    }
};

namespace {
std::string SpillTestValue(const std::string &key, size_t size)
{
    std::string value = key;
    value.push_back('\0');
    value.reserve(size);
    while (value.size() < size) {
        value.append(value, 0, std::min(value.size(), size - value.size()));
    }
    value.resize(size);
    return value;
}

bool MatchesSpillTestValue(const std::string &key, size_t expectedSize, std::string_view actual)
{
    return actual.size() == expectedSize && actual == SpillTestValue(key, expectedSize);
}
}  // namespace

class KVClientSingleGetQdTest : public OCClientCommon {
public:
    void SetClusterSetupOptions(ExternalClusterOptions &opts) override
    {
        opts.numWorkers = 1;
        opts.numCoordinators = 1;
        opts.enableSpill = true;
        opts.workerGflagParams =
            " -shared_memory_size_mb=128 -v=0"
            " -spill_io_mode=direct_io_uring";
    }

protected:
    static constexpr size_t engineCount = 4;
    static constexpr size_t objectCount = 512;
    static constexpr size_t objectSize = 128 * 1024;

    void CheckOverlappingGets(size_t concurrency);

    void PrepareSpilledKeys(const std::shared_ptr<KVClient> &client, std::vector<std::string> &keys,
                            bool singleEngine = false)
    {
        for (size_t i = 0; keys.size() < objectCount; ++i) {
            const auto key = "qd_read_" + std::to_string(i);
            // The system-role client uses an empty tenant ID, so spill hashes the raw key.
            if (singleEngine && std::hash<std::string>{}(key) % engineCount != 0) {
                continue;
            }
            DS_ASSERT_OK(client->Set(key, SpillTestValue(key, objectSize)));
            keys.emplace_back(key);
        }
        constexpr size_t fillerCount = 256;
        constexpr size_t fillerSize = 1024 * 1024;
        for (size_t i = 0; i < fillerCount; ++i) {
            DS_ASSERT_OK(client->Set("qd_filler_" + std::to_string(i), std::string(fillerSize, 'f')));
        }
        for (size_t i = 0; i < fillerCount; ++i) {
            DS_ASSERT_OK(client->Del("qd_filler_" + std::to_string(i)));
        }
    }

    void ReadQdSamples(std::vector<std::vector<uint64_t>> &samples, std::vector<std::vector<uint64_t>> &windows);

    void CheckValues(const std::vector<std::string> &keys, std::vector<Optional<ReadOnlyBuffer>> &buffers,
                     size_t expectedSize)
    {
        ASSERT_EQ(keys.size(), objectCount);
        ASSERT_EQ(buffers.size(), keys.size());
        for (size_t i = 0; i < keys.size(); ++i) {
            ASSERT_TRUE(buffers[i]) << keys[i];
            const auto *data = static_cast<const char *>(buffers[i]->ImmutableData());
            const std::string_view actual(data, buffers[i]->GetSize());
            ASSERT_TRUE(MatchesSpillTestValue(keys[i], expectedSize, actual)) << keys[i];
        }
    }
};

void KVClientSingleGetQdTest::ReadQdSamples(std::vector<std::vector<uint64_t>> &samples,
                                           std::vector<std::vector<uint64_t>> &windows)
{
    std::ifstream log(cluster_->GetRootDir() + "/worker0/log/datasystem_worker.INFO.log");
    ASSERT_TRUE(log.is_open());
    std::regex pattern("SpillGetQdSnapshot read_ops=([0-9]+) write_ops=([0-9]+) area_ns=([0-9]+) "
                       "observed_ns=([0-9]+) full_ns=([0-9]+) read_errors=([0-9]+) read_cqe_bytes=([0-9]+)");
    std::array<bool, engineCount> directRings{};
    const std::regex ringPattern(R"(\[SpillAsync\] manager=([0-9]+) backend=direct_io_uring ring_depth=48 )");
    std::regex windowPattern("SpillReadQdWindow index=([0-9]+) area_ns=([0-9]+) observed_ns=([0-9]+) "
                             "full_ns=([0-9]+)");
    const auto deadline = std::chrono::steady_clock::now() + std::chrono::seconds(20);
    std::string line;
    for (;;) {
        const auto nextLine = log.tellg();
        if (!std::getline(log, line) || log.eof()) {
            ASSERT_FALSE(log.bad());
            if ((samples.size() >= 2 && windows.size() >= 2) || std::chrono::steady_clock::now() >= deadline) {
                break;
            }
            std::this_thread::sleep_for(std::chrono::milliseconds(100));
            // The worker may have flushed only part of the last line.
            log.clear();
            log.seekg(nextLine);
            ASSERT_TRUE(log.good());
            continue;
        }
        std::smatch match;
        if (std::regex_search(line, match, ringPattern)) {
            const auto index = std::stoul(match[1].str());
            ASSERT_LT(index, directRings.size());
            directRings[index] = true;
        }
        if (std::regex_search(line, match, pattern)) {
            std::vector<uint64_t> sample;
            for (size_t i = 1; i < match.size(); ++i) {
                sample.emplace_back(std::stoull(match[i].str()));
            }
            samples.emplace_back(std::move(sample));
        }
        if (std::regex_search(line, match, windowPattern)) {
            windows.push_back({ std::stoull(match[1].str()), std::stoull(match[2].str()),
                                std::stoull(match[3].str()), std::stoull(match[4].str()) });
        }
    }
    ASSERT_TRUE(std::all_of(directRings.begin(), directRings.end(), [](bool ready) { return ready; }));
}

TEST_F(KVClientSingleGetQdTest, DISABLED_SingleGet512Keys)
{
    constexpr double targetQd = 48;
    std::shared_ptr<KVClient> client;
    InitTestKVClient(0, client);
    std::vector<std::string> keys;
    ASSERT_NO_FATAL_FAILURE(PrepareSpilledKeys(client, keys, true));
    DS_ASSERT_OK(cluster_->SetInjectAction(ClusterNodeType::WORKER, 0, "worker.Get.spillQdSnapshot", "call()"));
    DS_ASSERT_OK(cluster_->SetInjectAction(ClusterNodeType::WORKER, 0, "worker.Spill.readQdWindow", "call(48,464)"));
    std::vector<Optional<ReadOnlyBuffer>> buffers;
    DS_ASSERT_OK(client->Get(keys, buffers));
    ASSERT_NO_FATAL_FAILURE(CheckValues(keys, buffers, objectSize));
    std::vector<std::vector<uint64_t>> samples;
    std::vector<std::vector<uint64_t>> windows;
    ASSERT_NO_FATAL_FAILURE(ReadQdSamples(samples, windows));
    ASSERT_EQ(samples.size(), 2u);
    const auto &a = samples.front();
    const auto &b = samples.back();
    ASSERT_EQ(b[0] - a[0], objectCount);
    ASSERT_EQ(b[1] - a[1], 0u);
    ASSERT_EQ(b[5] - a[5], 0u);
    ASSERT_EQ(b[6] - a[6], objectCount * objectSize);
    // observed_ns sums wall time across all four rings. Only the targeted ring contributes read area.
    const double elapsedNs = static_cast<double>(b[3] - a[3]) / engineCount;
    ASSERT_GT(elapsedNs, 0);
    LOG(INFO) << "SingleGet512 QD=" << (b[2] - a[2]) / elapsedNs
              << " full_fraction=" << (b[4] - a[4]) / elapsedNs;
    // Full-request average includes both initial fill and the final <= QD reads.
    constexpr double minimumWholeRequestQdFraction = 0.8;
    EXPECT_GE((b[2] - a[2]) / elapsedNs, targetQd * minimumWholeRequestQdFraction);
    ASSERT_EQ(windows.size(), 2u);
    EXPECT_EQ(windows[0][0], 48u);
    EXPECT_EQ(windows[1][0], objectCount - 48u);
    const double steadyNs = windows[1][2] - windows[0][2];
    ASSERT_GT(steadyNs, 0);
    const double steadyQd = (windows[1][1] - windows[0][1]) / steadyNs;
    const double steadyFullFraction = (windows[1][3] - windows[0][3]) / steadyNs;
    LOG(INFO) << "SingleGet512 middle_QD=" << steadyQd << " middle_full_fraction=" << steadyFullFraction;
    constexpr double minimumSteadyFraction = 0.95;
    EXPECT_GE(steadyQd, targetQd * minimumSteadyFraction);
    EXPECT_GE(steadyFullFraction, minimumSteadyFraction);
}

void KVClientSingleGetQdTest::CheckOverlappingGets(size_t concurrency)
{
    constexpr auto timeout = std::chrono::seconds(30);
    std::vector<std::shared_ptr<KVClient>> clients(concurrency);
    for (auto &client : clients) {
        InitTestKVClient(0, client);
    }
    std::vector<std::string> keys;
    ASSERT_NO_FATAL_FAILURE(PrepareSpilledKeys(clients.front(), keys));
    std::vector<std::vector<Optional<ReadOnlyBuffer>>> results(concurrency);
    std::promise<void> start;
    auto ready = start.get_future().share();
    std::vector<std::future<Status>> requests;
    requests.reserve(concurrency);
    const std::vector<std::string> reverseKeys(keys.rbegin(), keys.rend());
    for (size_t i = 0; i < concurrency; ++i) {
        requests.emplace_back(std::async(std::launch::async, [&, i, ready] {
            ready.wait();
            return clients[i]->Get(i % 2 == 0 ? keys : reverseKeys, results[i]);
        }));
    }
    start.set_value();
    for (size_t i = 0; i < concurrency; ++i) {
        ASSERT_EQ(requests[i].wait_for(timeout), std::future_status::ready);
        DS_ASSERT_OK(requests[i].get());
        ASSERT_NO_FATAL_FAILURE(CheckValues(i % 2 == 0 ? keys : reverseKeys, results[i], objectSize));
    }
    std::vector<Optional<ReadOnlyBuffer>> warmBuffers;
    DS_ASSERT_OK(clients.front()->Get(keys, warmBuffers));
    ASSERT_NO_FATAL_FAILURE(CheckValues(keys, warmBuffers, objectSize));
}

TEST_F(KVClientSingleGetQdTest, DISABLED_OverlappingGet512Keys)
{
    CheckOverlappingGets(2);
}

TEST_F(KVClientSingleGetQdTest, DISABLED_EightOverlappingGet512Keys)
{
    CheckOverlappingGets(8);
}

class KVClientIndependentGetQdTest : public KVClientSingleGetQdTest {
public:
    void SetClusterSetupOptions(ExternalClusterOptions &opts) override
    {
        KVClientSingleGetQdTest::SetClusterSetupOptions(opts);
        opts.workerGflagParams += " -shared_memory_size_mb=1024";
    }

protected:
    static constexpr size_t concurrency = 8;
    static constexpr size_t logicalSize = 128 * 1024 + 64;

    void PrepareIndependentKeys(std::vector<std::shared_ptr<KVClient>> &clients,
                                std::vector<std::vector<std::string>> &keys)
    {
        constexpr size_t fillerCount = 2048;
        constexpr size_t fillerSize = 1024 * 1024;
        for (size_t lane = 0; lane < concurrency; ++lane) {
            InitTestKVClient(0, clients[lane]);
            keys[lane].reserve(objectCount);
            for (size_t index = 0; index < objectCount; ++index) {
                keys[lane].emplace_back("independent_" + std::to_string(lane) + "_" + std::to_string(index));
                DS_ASSERT_OK(clients[lane]->Set(keys[lane].back(), SpillTestValue(keys[lane].back(), logicalSize)));
            }
        }
        for (size_t index = 0; index < fillerCount; ++index) {
            DS_ASSERT_OK(clients.front()->Set("independent_filler_" + std::to_string(index),
                                              std::string(fillerSize, 'f')));
        }
        for (size_t index = 0; index < fillerCount; ++index) {
            DS_ASSERT_OK(clients.front()->Del("independent_filler_" + std::to_string(index)));
        }
    }
};

TEST_F(KVClientIndependentGetQdTest, DISABLED_EightIndependentGet512Keys)
{
    constexpr auto timeout = std::chrono::seconds(30);
    std::vector<std::shared_ptr<KVClient>> clients(concurrency);
    std::vector<std::vector<std::string>> keys(concurrency);
    ASSERT_NO_FATAL_FAILURE(PrepareIndependentKeys(clients, keys));
    std::array<size_t, engineCount> readsPerEngine{};
    for (const auto &lane : keys) {
        for (const auto &key : lane) {
            ++readsPerEngine[std::hash<std::string>{}(key) % engineCount];
        }
    }
    const auto minimumReads = *std::min_element(readsPerEngine.begin(), readsPerEngine.end());
    constexpr size_t ringDepth = 48;
    ASSERT_GT(minimumReads, 2 * ringDepth);
    const auto window = FormatString("call(%zu,%zu)", ringDepth, minimumReads - ringDepth);
    DS_ASSERT_OK(cluster_->SetInjectAction(ClusterNodeType::WORKER, 0, "worker.Spill.readQdWindow", window));
    DS_ASSERT_OK(cluster_->SetInjectAction(ClusterNodeType::WORKER, 0, "worker.Get.spillQdSnapshot", "call()"));
    std::vector<std::vector<Optional<ReadOnlyBuffer>>> results(concurrency);
    std::promise<void> start;
    auto ready = start.get_future().share();
    std::vector<std::future<Status>> requests;
    requests.reserve(concurrency);
    for (size_t lane = 0; lane < concurrency; ++lane) {
        requests.emplace_back(std::async(std::launch::async, [&, lane, ready] {
            ready.wait();
            return clients[lane]->Get(keys[lane], results[lane]);
        }));
    }
    start.set_value();
    for (size_t lane = 0; lane < concurrency; ++lane) {
        ASSERT_EQ(requests[lane].wait_for(timeout), std::future_status::ready);
        DS_ASSERT_OK(requests[lane].get());
        ASSERT_NO_FATAL_FAILURE(CheckValues(keys[lane], results[lane], logicalSize));
    }
}

TEST_F(KVClientHitTest, MemHitAndMiss)
{
    std::shared_ptr<KVClient> client0, client1;
    InitTestKVClient(0, client0, [&](ConnectOptions &opts) { (void)opts; });
    InitTestKVClient(1, client1, [&](ConnectOptions &opts) { (void)opts; });
    cluster_->SetInjectAction(ClusterNodeType::WORKER, 0, "hitinfo.prefix", "call()");
    cluster_->SetInjectAction(ClusterNodeType::WORKER, 1, "hitinfo.prefix", "call()");
    auto key = "mem_hit";
    client0->Set(key, std::string("a", kb800));
    std::string getVal;
    client1->Get(key, getVal);
    client0->Get(key, getVal);
    client0->Get("miss_key", getVal);
    client1->Get("miss_key", getVal);
    // make sure the print of resource log finish
    sleep(logInterval);
    DS_ASSERT_OK(StrInResLog(0, "hit_info:1/0/0/0/1"));
    DS_ASSERT_OK(StrInResLog(1, "hit_info:0/0/0/1/1"));
}

TEST_F(KVClientHitTest, DiskHit)
{
    std::shared_ptr<KVClient> client0, client1;
    InitTestKVClient(0, client0, [&](ConnectOptions &opts) { (void)opts; });
    cluster_->SetInjectAction(ClusterNodeType::WORKER, 0, "hitinfo.prefix", "call()");
    auto key = "disk_hit";
    client0->Set(key, std::string("a", kb800), SetParam{ .writeMode = WriteMode::WRITE_THROUGH_L2_CACHE });
    client0->Set("spill", std::string("a", kb800), SetParam{ .writeMode = WriteMode::WRITE_THROUGH_L2_CACHE });
    std::string getVal;
    client0->Get(key, getVal);
    // make sure the print of resource log finish
    sleep(logInterval);
    DS_ASSERT_OK(StrInResLog(0, "hit_info:0/1/0/0/0"));
}

void KVClientBatchDiskHitTest::CheckMultiObjectDiskHit(const std::string &admissionAction)
{
    std::shared_ptr<KVClient> client;
    InitTestKVClient(0, client, [&](ConnectOptions &opts) { (void)opts; });
    cluster_->SetInjectAction(ClusterNodeType::WORKER, 0, "hitinfo.prefix", "call()");

    constexpr size_t objectCount = 4;
    constexpr size_t objectSize = 128 * 1024;
    std::vector<std::string> keys;
    std::vector<std::string> values;
    for (size_t i = 0; i < objectCount; ++i) {
        keys.emplace_back("batch_disk_hit_" + std::to_string(i));
        constexpr size_t bufferedRecordSize = 16 * 1024;
        const size_t bytes = admissionAction.empty() && i == 0 ? bufferedRecordSize : objectSize;
        values.emplace_back(bytes, static_cast<char>('a' + i));
        DS_ASSERT_OK(client->Set(keys.back(), values.back(),
                                 SetParam{ .writeMode = WriteMode::WRITE_THROUGH_L2_CACHE }));
    }
    constexpr size_t fillerCount = 16;
    for (size_t i = 0; i < fillerCount; ++i) {
        DS_ASSERT_OK(client->Set("batch_disk_hit_filler_" + std::to_string(i), std::string(objectSize, 'z'),
                                 SetParam{ .writeMode = WriteMode::WRITE_THROUGH_L2_CACHE }));
    }
    for (size_t i = 0; i < fillerCount; ++i) {
        DS_ASSERT_OK(client->Del("batch_disk_hit_filler_" + std::to_string(i)));
    }

    if (!admissionAction.empty()) {
        DS_ASSERT_OK(cluster_->SetInjectAction(ClusterNodeType::WORKER, 0,
                                               "worker.SpillReadAdmission.available", admissionAction));
        DS_ASSERT_OK(cluster_->SetInjectAction(ClusterNodeType::WORKER, 0,
                                               "worker.SpillReadAdmission.beforeWait", "call()"));
    }
    std::vector<Optional<ReadOnlyBuffer>> buffers;
    DS_ASSERT_OK(client->Get(keys, buffers));
    ASSERT_EQ(buffers.size(), values.size());
    for (size_t i = 0; i < buffers.size(); ++i) {
        ASSERT_TRUE(buffers[i]);
        ASSERT_EQ(std::string(reinterpret_cast<const char *>(buffers[i]->ImmutableData()), buffers[i]->GetSize()),
                  values[i]);
    }
    if (!admissionAction.empty()) {
        uint64_t waits = 0;
        DS_ASSERT_OK(cluster_->GetInjectActionExecuteCount(ClusterNodeType::WORKER, 0,
                                                          "worker.SpillReadAdmission.beforeWait", waits));
        if (StrInWorkerLog(0, "datasystem_worker.INFO.log", "backend=direct_io_uring ring_depth=").IsOk()) {
            EXPECT_GT(waits, 0u);
            EXPECT_LE(waits, 42u);  // One 200 ms budget per batch.
        } else {
            EXPECT_EQ(waits, 0u);
        }
    }
    sleep(logInterval);
    DS_ASSERT_OK(StrInResLog(0, "hit_info:0/4/0/0/0"));
}

TEST_F(KVClientBatchDiskHitTest, MultiObjectDiskHit)
{
    CheckMultiObjectDiskHit();
}

TEST_F(KVClientBatchDiskHitTest, AdmissionPressureResumesAfterDrainingPendingReads)
{
    CheckMultiObjectDiskHit("1*call(1048576)->2*call(0)");
}

TEST_F(KVClientBatchDiskHitTest, AdmissionExhaustionKeepsSynchronousFallback)
{
    CheckMultiObjectDiskHit("call(0)");
}

class KVClientSpillEngineTest : public KVClientHitTest {
public:
    enum class ReadMode { INDEPENDENT, SINGLE_BATCH, ROUTED_APPEND };
    void CheckColdReadsShareOneRing(ReadMode mode);
    void EvictColdKeys(const std::shared_ptr<KVClient> &client);

    void SetClusterSetupOptions(ExternalClusterOptions &opts) override
    {
        KVClientHitTest::SetClusterSetupOptions(opts);
        opts.numWorkers = 1;
        opts.numOBS = 0;
        opts.workerGflagParams += " -shared_memory_size_mb=16 -arena_per_tenant=1 -spill_io_mode=direct_io_uring";
    }
};

void KVClientSpillEngineTest::EvictColdKeys(const std::shared_ptr<KVClient> &client)
{
    constexpr size_t fillerCount = 64;
    const std::string filler(1024 * 1024, 'z');
    for (size_t i = 0; i < fillerCount; ++i) {
        DS_ASSERT_OK(client->Set("cold_filler_" + std::to_string(i), filler));
    }
    for (size_t i = 0; i < fillerCount; ++i) {
        DS_ASSERT_OK(client->Del("cold_filler_" + std::to_string(i)));
    }
}

TEST_F(KVClientSpillEngineTest, LEVEL1_DeleteAfterSpillChecksumMismatch)
{
    std::shared_ptr<KVClient> writer;
    ASSERT_NO_FATAL_FAILURE(InitTestKVClient(0, writer, [](ConnectOptions &opts) { opts.enableLocalCache = true; }));
    std::shared_ptr<KVClient> reader;
    ASSERT_NO_FATAL_FAILURE(InitRoutedKVClient(0, reader));
    const std::vector<std::string> keys{ "damaged", "control" };
    constexpr size_t recordSize = 128 * 1024;
    for (const auto &key : keys) {
        const auto data = SpillTestValue(key, recordSize);
        DS_ASSERT_OK(writer->Set(key, data, SetParam{ .writeMode = WriteMode::NONE_L2_CACHE }));
    }
    ASSERT_NO_FATAL_FAILURE(EvictColdKeys(writer));

    std::string value;
    DS_ASSERT_OK(reader->Get(keys.back(), value));
    ASSERT_EQ(value, SpillTestValue(keys.back(), recordSize));
    std::vector<bool> exists;
    DS_ASSERT_OK(reader->Exist(keys, exists));
    ASSERT_EQ(exists, (std::vector<bool>{ true, true }));

    constexpr char checksum[] = "worker.Spill.ChecksumResult";
    DS_ASSERT_OK(cluster_->SetInjectAction(WORKER, 0, checksum, "1*call(4294967295)"));
    const auto rc = reader->Get(keys.front(), value);
    DS_ASSERT_OK(cluster_->ClearInjectAction(WORKER, 0, checksum));
    ASSERT_EQ(rc.GetCode(), K_IO_ERROR) << rc.ToString();
    ASSERT_NE(rc.GetMsg().find("Spill object checksum mismatch"), std::string::npos);

    std::vector<std::string> failedKeys;
    DS_EXPECT_OK(writer->Del(keys, failedKeys));
    EXPECT_TRUE(failedKeys.empty());
    DS_ASSERT_OK(reader->Exist(keys, exists));
    EXPECT_EQ(exists, (std::vector<bool>{ false, false }));
    DS_EXPECT_OK(writer->Del(keys.front()));
}

TEST_F(KVClientSpillEngineTest, BoundGetReportsSpillChecksumFailure)
{
    std::shared_ptr<KVClient> client;
    ASSERT_NO_FATAL_FAILURE(InitTestKVClient(0, client, [](ConnectOptions &opts) {
        opts.enableLocalCache = true;
        opts.requestTimeoutMs = 1000;
    }));
    const std::string control = "checksum_control";
    const std::string single = "checksum_single";
    const std::vector<std::string> batch{ "checksum_a", "checksum_b" };
    constexpr size_t recordSize = 128 * 1024;
    for (const auto &key : { control, single, batch[0], batch[1] }) {
        DS_ASSERT_OK(client->Set(key, SpillTestValue(key, recordSize),
                                 SetParam{ .writeMode = WriteMode::NONE_L2_CACHE }));
    }
    ASSERT_NO_FATAL_FAILURE(EvictColdKeys(client));
    std::string value;
    DS_ASSERT_OK(client->Get(control, value));
    ASSERT_EQ(value, SpillTestValue(control, recordSize));

    constexpr char checksum[] = "worker.Spill.ChecksumResult";
    constexpr char query[] = "worker.before_query_meta";
    DS_ASSERT_OK(cluster_->SetInjectAction(WORKER, 0, checksum, "call(4294967295)"));
    DS_ASSERT_OK(cluster_->SetInjectAction(WORKER, 0, query, "call()"));
    uint64_t queries = 0;
    auto expectOneQuery = [&] {
        uint64_t count = 0;
        DS_ASSERT_OK(cluster_->GetInjectActionExecuteCount(WORKER, 0, query, count));
        EXPECT_EQ(count, queries + 1);
        queries = count;
    };
    std::vector<std::string> values;
    EXPECT_EQ(client->Get({ single }, values).GetCode(), K_IO_ERROR);
    expectOneQuery();
    EXPECT_EQ(client->Get(batch, values).GetCode(), K_IO_ERROR);
    expectOneQuery();
    uint64_t count = 0;
    DS_ASSERT_OK(cluster_->GetInjectActionExecuteCount(WORKER, 0, checksum, count));
    EXPECT_EQ(count, batch.size() + 1);
    DS_ASSERT_OK(cluster_->ClearInjectAction(WORKER, 0, checksum));

    EXPECT_EQ(client->Get(single, value).GetCode(), K_IO_ERROR);
    expectOneQuery();
    EXPECT_EQ(client->Get(batch, values).GetCode(), K_IO_ERROR);
    expectOneQuery();
    DS_ASSERT_OK(cluster_->ClearInjectAction(WORKER, 0, query));
    constexpr char log[] = "datasystem_worker.INFO.log";
    DS_ASSERT_OK(StrInWorkerLog(0, log, "checksum_single from disk failed"));
    EXPECT_FALSE(StrInWorkerLog(0, log, "| E | worker_oc_service_batch_get_impl.cpp:").IsOk());
    std::vector<std::string> mixed;
    DS_ASSERT_OK(client->Get({ single, control }, mixed));
    constexpr size_t mixedSize = 2;
    ASSERT_EQ(mixed.size(), mixedSize);
    EXPECT_TRUE(mixed.front().empty());
    EXPECT_EQ(mixed.back(), SpillTestValue(control, recordSize));
    EXPECT_EQ(client->Get("checksum_missing", value).GetCode(), K_NOT_FOUND);
    DS_ASSERT_OK(client->Get(control, value));
    EXPECT_EQ(value, SpillTestValue(control, recordSize));
    const auto replacement = SpillTestValue("replacement", recordSize);
    DS_ASSERT_OK(client->Set(single, replacement));
    DS_ASSERT_OK(client->Get(single, value));
    EXPECT_EQ(value, replacement);
    DS_ASSERT_OK(client->Del(batch.front()));
    EXPECT_EQ(client->Get(batch.front(), value).GetCode(), K_NOT_FOUND);
}

TEST_F(KVClientSpillEngineTest, BoundGetRetriesTransientSpillReadError)
{
    if (StrInWorkerLog(0, "datasystem_worker.INFO.log", "io_uring unavailable").IsOk()) {
        GTEST_SKIP() << "Worker could not initialize io_uring";
    }
    std::shared_ptr<KVClient> client;
    ASSERT_NO_FATAL_FAILURE(InitTestKVClient(0, client, [](ConnectOptions &opts) {
        opts.enableLocalCache = true;
    }));
    const std::string key = "transient_spill_read";
    const auto expected = SpillTestValue(key, 128 * 1024);
    DS_ASSERT_OK(client->Set(key, expected));
    ASSERT_NO_FATAL_FAILURE(EvictColdKeys(client));

    constexpr char completion[] = "worker.Spill.IoUringReadCompletionResult";
    constexpr char enqueue[] = "SpillIoEngine.EnqueueRead.afterAdmission";
    DS_ASSERT_OK(cluster_->SetInjectAction(WORKER, 0, enqueue, "call()"));
    DS_ASSERT_OK(cluster_->SetInjectAction(WORKER, 0, completion, "1*call(-12)"));
    std::string value;
    DS_ASSERT_OK(client->Get(key, value));
    EXPECT_EQ(value, expected);
    uint64_t count = 0;
    DS_ASSERT_OK(cluster_->GetInjectActionExecuteCount(WORKER, 0, completion, count));
    EXPECT_EQ(count, 1u);
    DS_ASSERT_OK(cluster_->GetInjectActionExecuteCount(WORKER, 0, enqueue, count));
    EXPECT_EQ(count, 2u);
}

TEST_F(KVClientSpillEngineTest, BatchSpillOomPreservesOnlyDiskCopies)
{
    if (StrInWorkerLog(0, "datasystem_worker.INFO.log", "io_uring unavailable").IsOk()) {
        GTEST_SKIP() << "Worker could not initialize io_uring";
    }
    std::shared_ptr<KVClient> client;
    ASSERT_NO_FATAL_FAILURE(InitTestKVClient(0, client, [](ConnectOptions &opts) {
        opts.enableLocalCache = true;
        // An all-OOM response is retryable until the SDK request deadline.
        constexpr int32_t requestTimeoutMs = 1000;
        opts.requestTimeoutMs = requestTimeoutMs;
    }));
    const std::vector<std::string> keys{ "only_disk_a", "only_disk_b" };
    constexpr size_t recordSize = 128 * 1024;
    std::vector<std::string> expected;
    for (const auto &key : keys) {
        expected.emplace_back(SpillTestValue(key, recordSize));
        DS_ASSERT_OK(client->Set(key, expected.back(), SetParam{ .writeMode = WriteMode::NONE_L2_CACHE }));
    }
    ASSERT_NO_FATAL_FAILURE(EvictColdKeys(client));

    constexpr char allocate[] = "worker.Allocator.AllocateMemory";
    constexpr char enqueue[] = "SpillIoEngine.EnqueueRead.afterAdmission";
    constexpr char wait[] = "worker.SpillReadAdmission.beforeWait";
    DS_ASSERT_OK(cluster_->SetInjectAction(WORKER, 0, enqueue, "call()"));
    DS_ASSERT_OK(cluster_->SetInjectAction(WORKER, 0, wait, "call()"));
    DS_ASSERT_OK(cluster_->SetInjectAction(WORKER, 0, allocate, "return(K_OUT_OF_MEMORY)"));
    std::vector<std::string> values;
    const auto first = client->Get(keys, values);
    DS_ASSERT_OK(cluster_->ClearInjectAction(WORKER, 0, allocate));
    EXPECT_EQ(first.GetCode(), K_OUT_OF_MEMORY);
    uint64_t count = 0;
    DS_ASSERT_OK(cluster_->GetInjectActionExecuteCount(WORKER, 0, wait, count));
    EXPECT_GT(count, 0u);
    DS_ASSERT_OK(cluster_->GetInjectActionExecuteCount(WORKER, 0, enqueue, count));
    EXPECT_EQ(count, 0u);

    constexpr char snapshot[] = "worker.Spill.AlignedAllocationError";
    DS_ASSERT_OK(cluster_->SetInjectAction(WORKER, 0, snapshot, "call(" + std::to_string(ENOMEM) + ")"));
    const auto second = client->Get(keys, values);
    DS_ASSERT_OK(cluster_->ClearInjectAction(WORKER, 0, snapshot));
    EXPECT_EQ(second.GetCode(), K_OUT_OF_MEMORY);
    DS_ASSERT_OK(cluster_->GetInjectActionExecuteCount(WORKER, 0, enqueue, count));
    EXPECT_EQ(count, 0u);

    DS_ASSERT_OK(client->Get(keys, values));
    EXPECT_EQ(values, expected);
    DS_ASSERT_OK(cluster_->GetInjectActionExecuteCount(WORKER, 0, enqueue, count));
    EXPECT_EQ(count, keys.size());
}

void KVClientSpillEngineTest::CheckColdReadsShareOneRing(ReadMode mode)
{
    constexpr char workerLog[] = "datasystem_worker.INFO.log";
    if (StrInWorkerLog(0, workerLog, "manager=0 io_uring unavailable").IsOk()) {
        GTEST_SKIP() << "Worker could not initialize io_uring";
    }
    constexpr size_t clientsCount = 2;
    constexpr size_t managerCount = 4;
    for (size_t i = 0; i < managerCount; ++i) {
        DS_ASSERT_OK(StrInWorkerLog(0, workerLog, "manager=" + std::to_string(i) + " backend=direct_io_uring "));
    }
    constexpr size_t recordSize = 128 * 1024;
    std::vector<std::shared_ptr<KVClient>> clients(clientsCount);
    std::vector<std::string> keys;
    for (size_t i = 0; keys.size() < clientsCount; ++i) {
        std::string key = "independent_cold_" + std::to_string(i);
        if (std::hash<std::string>{}(key) % managerCount == 0) {
            keys.emplace_back(std::move(key));
        }
    }
    std::vector<std::string> expected;
    for (size_t i = 0; i < clientsCount; ++i) {
        InitTestKVClient(0, clients[i], [](ConnectOptions &options) { options.enableLocalCache = true; });
        expected.emplace_back(recordSize, static_cast<char>('A' + i));
        DS_ASSERT_OK(clients[i]->Set(keys[i], expected[i]));
    }
    ASSERT_NO_FATAL_FAILURE(EvictColdKeys(clients[0]));

    constexpr char fallback[] = "worker.PreProcessGetObject.begin";
    constexpr char inlineFailure[] = "worker.QueryAndGet.EncodeLocalHitFailure";
    if (mode == ReadMode::ROUTED_APPEND) {
        ASSERT_NO_FATAL_FAILURE(InitRoutedKVClient(0, clients[0]));
        const std::string appendKey = "append_with_cold_reads";
        DS_ASSERT_OK(clients[0]->Append(appendKey, "first", {}));
        DS_ASSERT_OK(clients[0]->Append(appendKey, "second", {}));
        keys.push_back(appendKey);
        expected.emplace_back("firstsecond");
        // Force the Append snapshot into the same routed SHM Get as the two spilled objects.
        DS_ASSERT_OK(cluster_->SetInjectAction(WORKER, 0, inlineFailure, "1*return(K_RUNTIME_ERROR)"));
        DS_ASSERT_OK(cluster_->SetInjectAction(WORKER, 0, fallback, "call()"));
    }

    constexpr char prepareRead[] = "worker.Spill.IoUringReadError";
    constexpr char enqueue[] = "SpillIoEngine.EnqueueRead.afterAdmission";
    DS_ASSERT_OK(cluster_->SetInjectAction(WORKER, 0, enqueue, "call()"));
    DS_ASSERT_OK(cluster_->SetInjectAction(WORKER, 0, "worker.Spill.readQdWindow", "call(1,2)"));
    DS_ASSERT_OK(cluster_->SetInjectAction(WORKER, 0, prepareRead, "1*pause()"));
    std::vector<std::string> values(keys.size());
    std::vector<std::future<Status>> reads;
    if (mode != ReadMode::INDEPENDENT) {
        reads.emplace_back(std::async(std::launch::async, [&] { return clients[0]->Get(keys, values); }));
    } else {
        for (size_t i = 0; i < clientsCount; ++i) {
            reads.emplace_back(std::async(std::launch::async, [&, i] { return clients[i]->Get(keys[i], values[i]); }));
        }
    }
    // Hold the first SQE until both cold reads reach the same ring.
    uint64_t enqueued = 0;
    auto deadline = std::chrono::steady_clock::now() + std::chrono::seconds(5);
    do {
        if (cluster_->GetInjectActionExecuteCount(WORKER, 0, enqueue, enqueued).IsError()) {
            break;
        }
        if (enqueued == clientsCount) {
            break;
        }
        std::this_thread::sleep_for(std::chrono::milliseconds(20));
    } while (std::chrono::steady_clock::now() < deadline);
    DS_ASSERT_OK(cluster_->ClearInjectAction(WORKER, 0, prepareRead));
    ASSERT_EQ(enqueued, clientsCount);
    for (auto &read : reads) {
        DS_ASSERT_OK(read.get());
    }
    ASSERT_EQ(values, expected);
    DS_ASSERT_OK(StrInWorkerLog(0, workerLog, "submitted_inflight=2"));
    if (mode == ReadMode::ROUTED_APPEND) {
        uint64_t count = 0;
        DS_ASSERT_OK(cluster_->GetInjectActionExecuteCount(WORKER, 0, inlineFailure, count));
        EXPECT_EQ(count, 1u);
        DS_ASSERT_OK(cluster_->GetInjectActionExecuteCount(WORKER, 0, fallback, count));
        EXPECT_EQ(count, 1u);
    }
    for (size_t i = 0; i < clientsCount; ++i) {
        DS_ASSERT_OK(clients[i]->Get(keys[i], values[i]));
    }
    EXPECT_EQ(values, expected);
    uint64_t totalDiskReads = 0;
    DS_ASSERT_OK(cluster_->GetInjectActionExecuteCount(WORKER, 0, enqueue, totalDiskReads));
    EXPECT_EQ(totalDiskReads, enqueued);
}

TEST_F(KVClientSpillEngineTest, IndependentColdGetsShareOneRing)
{
    CheckColdReadsShareOneRing(ReadMode::INDEPENDENT);
}

TEST_F(KVClientSpillEngineTest, SingleBatchColdGetsShareOneRing)
{
    CheckColdReadsShareOneRing(ReadMode::SINGLE_BATCH);
}

class KVClientSpillRemoteTest : public KVClientSpillEngineTest {
public:
    void SetClusterSetupOptions(ExternalClusterOptions &opts) override
    {
        KVClientSpillEngineTest::SetClusterSetupOptions(opts);
        opts.numWorkers = 2;
    }

    Status WaitForSpillUsage(int worker, size_t bytes)
    {
        const auto path = FormatString("%s/worker%d/log/kv_resource.log", cluster_->GetRootDir(), worker);
        const auto usage = R"("space_usage":)" + std::to_string(bytes) + ",";
        constexpr int timeoutSecs = 5;
        return cluster_->WaitForExpectedResult([&] {
            std::ifstream input(path);
            std::string line;
            std::string latest;
            while (std::getline(input, line)) {
                if (!line.empty()) {
                    latest = std::move(line);
                }
            }
            return latest.find(usage) != std::string::npos ? Status::OK()
                                                           : Status(K_TRY_AGAIN, "Waiting for spill usage");
        }, timeoutSecs, K_OK);
    }
};

TEST_F(KVClientSpillRemoteTest, SpillChecksumFailureStillFetchesHealthyReplica)
{
    std::shared_ptr<KVClient> owner, reader;
    auto local = [](ConnectOptions &opts) { opts.enableLocalCache = true; };
    ASSERT_NO_FATAL_FAILURE(InitTestKVClient(0, owner, local));
    ASSERT_NO_FATAL_FAILURE(InitTestKVClient(1, reader, local));
    const std::string key = "checksum_replica";
    const auto expected = SpillTestValue(key, 128 * 1024);
    DS_ASSERT_OK(owner->Set(key, expected));
    std::string value;
    DS_ASSERT_OK(reader->Get(key, value));
    ASSERT_EQ(value, expected);
    DS_ASSERT_OK(cluster_->SetInjectAction(WORKER, 1, "evictAction.setSpill", "call()"));
    ASSERT_NO_FATAL_FAILURE(EvictColdKeys(reader));
    DS_ASSERT_OK(cluster_->ClearInjectAction(WORKER, 1, "evictAction.setSpill"));

    constexpr char checksum[] = "worker.Spill.ChecksumResult";
    for (uint32_t worker : { 0u, 1u }) {
        DS_ASSERT_OK(cluster_->SetInjectAction(WORKER, worker, "ocMetaManager.noNeedGetFromLocal", "return()"));
    }
    constexpr char miss[] = "worker.worker_worker_remote_get_failure";
    DS_ASSERT_OK(cluster_->SetInjectAction(WORKER, 0, miss, "1*return(K_WORKER_PULL_OBJECT_NOT_FOUND)"));
    DS_ASSERT_OK(cluster_->SetInjectAction(WORKER, 1, checksum, "1*call(4294967295)"));
    value.clear();
    DS_ASSERT_OK(reader->Get(key, value));
    EXPECT_EQ(value, expected);
    uint64_t count = 0;
    DS_ASSERT_OK(cluster_->GetInjectActionExecuteCount(WORKER, 1, checksum, count));
    EXPECT_EQ(count, 1u);
    DS_ASSERT_OK(cluster_->GetInjectActionExecuteCount(WORKER, 0, miss, count));
    EXPECT_EQ(count, 1u);
}

class KVClientSpillNoL2Test : public KVClientSpillRemoteTest {
public:
    void SetClusterSetupOptions(ExternalClusterOptions &opts) override
    {
        KVClientSpillRemoteTest::SetClusterSetupOptions(opts);
        opts.workerGflagParams += " -enable_l2_cache_fallback=false";
    }
};

TEST_F(KVClientSpillNoL2Test, LocalAndRemoteReadErrorsRemainIoError)
{
    std::shared_ptr<KVClient> peer, reader;
    auto local = [](ConnectOptions &opts) { opts.enableLocalCache = true; };
    ASSERT_NO_FATAL_FAILURE(InitTestKVClient(0, peer, local));
    ASSERT_NO_FATAL_FAILURE(InitTestKVClient(1, reader, local));
    const std::string key = "spill_both_failed";
    const auto expected = SpillTestValue(key, 128 * 1024);
    DS_ASSERT_OK(reader->Set(key, expected));
    std::string value;
    DS_ASSERT_OK(peer->Get(key, value));
    ASSERT_EQ(value, expected);
    ASSERT_NO_FATAL_FAILURE(EvictColdKeys(reader));

    constexpr char checksum[] = "worker.Spill.ChecksumResult";
    constexpr char pull[] = "worker.remote_get_failed";
    for (uint32_t worker : { 0u, 1u }) {
        DS_ASSERT_OK(cluster_->SetInjectAction(WORKER, worker, "ocMetaManager.noNeedGetFromLocal", "return()"));
    }
    DS_ASSERT_OK(cluster_->SetInjectAction(WORKER, 1, checksum, "1*call(4294967295)"));
    DS_ASSERT_OK(cluster_->SetInjectAction(WORKER, 1, pull, "return(K_IO_ERROR)"));
    const auto rc = reader->Get(key, value);
    EXPECT_EQ(rc.GetCode(), K_IO_ERROR) << rc.ToString();
    uint64_t count = 0;
    DS_ASSERT_OK(cluster_->GetInjectActionExecuteCount(WORKER, 1, checksum, count));
    EXPECT_EQ(count, 1u);
    DS_ASSERT_OK(cluster_->GetInjectActionExecuteCount(WORKER, 1, pull, count));
    EXPECT_GT(count, 0u);
    DS_ASSERT_OK(cluster_->ClearInjectAction(WORKER, 1, pull));
    DS_ASSERT_OK(cluster_->SetInjectAction(WORKER, 1, pull, "return(K_WORKER_PULL_OBJECT_NOT_FOUND)"));
    EXPECT_EQ(reader->Get(key, value).GetCode(), K_IO_ERROR);
    DS_ASSERT_OK(cluster_->GetInjectActionExecuteCount(WORKER, 1, pull, count));
    EXPECT_EQ(count, 2u);
    DS_ASSERT_OK(cluster_->ClearInjectAction(WORKER, 1, pull));
    EXPECT_EQ(reader->Get("missing_spill", value).GetCode(), K_NOT_FOUND);
    DS_ASSERT_OK(reader->Get(key, value));
    EXPECT_EQ(value, expected);
}

TEST_F(KVClientSpillRemoteTest, FailedRemoteRefillKeepsReadableSpillUntilDelete)
{
    if (StrInWorkerLog(1, "datasystem_worker.INFO.log", "io_uring unavailable").IsOk()) {
        GTEST_SKIP() << "Worker could not initialize io_uring";
    }
    std::shared_ptr<KVClient> peer, reader;
    auto local = [](ConnectOptions &opts) { opts.enableLocalCache = true; };
    ASSERT_NO_FATAL_FAILURE(InitTestKVClient(0, peer, local));
    ASSERT_NO_FATAL_FAILURE(InitTestKVClient(1, reader, local));
    const std::string key = "spill_after_failed_refill";
    const auto expected = SpillTestValue(key, 128 * 1024);
    DS_ASSERT_OK(reader->Set(key, expected));
    std::string value;
    DS_ASSERT_OK(peer->Get(key, value));
    ASSERT_EQ(value, expected);
    ASSERT_NO_FATAL_FAILURE(EvictColdKeys(reader));

    constexpr char completion[] = "worker.Spill.IoUringReadCompletionResult";
    constexpr char pull[] = "worker.remote_get_failed";
    for (uint32_t worker : { 0u, 1u }) {
        DS_ASSERT_OK(cluster_->SetInjectAction(WORKER, worker, "ocMetaManager.noNeedGetFromLocal", "return()"));
    }
    DS_ASSERT_OK(cluster_->SetInjectAction(WORKER, 1, completion, "call(-12)"));
    DS_ASSERT_OK(cluster_->SetInjectAction(WORKER, 1, pull, "return(K_RUNTIME_ERROR)"));
    EXPECT_TRUE(reader->Get(key, value).IsError());
    uint64_t count = 0;
    DS_ASSERT_OK(cluster_->GetInjectActionExecuteCount(WORKER, 1, completion, count));
    EXPECT_GE(count, 2u);
    DS_ASSERT_OK(cluster_->GetInjectActionExecuteCount(WORKER, 1, pull, count));
    ASSERT_GT(count, 0u);

    DS_ASSERT_OK(cluster_->ClearInjectAction(WORKER, 1, completion));
    constexpr char enqueue[] = "SpillIoEngine.EnqueueRead.afterAdmission";
    DS_ASSERT_OK(cluster_->SetInjectAction(WORKER, 1, enqueue, "call()"));
    value.clear();
    DS_ASSERT_OK(reader->Get(key, value));
    EXPECT_EQ(value, expected);
    DS_ASSERT_OK(cluster_->GetInjectActionExecuteCount(WORKER, 1, enqueue, count));
    EXPECT_EQ(count, 1u);
    DS_ASSERT_OK(WaitForSpillUsage(1, expected.size()));
    DS_ASSERT_OK(reader->Del(key));
    DS_ASSERT_OK(WaitForSpillUsage(1, 0));
}

TEST_F(KVClientSpillRemoteTest, BatchSpillOomStillFetchesRemoteReplica)
{
    if (StrInWorkerLog(1, "datasystem_worker.INFO.log", "io_uring unavailable").IsOk()) {
        GTEST_SKIP() << "Worker could not initialize io_uring";
    }
    std::shared_ptr<KVClient> owner, reader;
    auto local = [](ConnectOptions &opts) { opts.enableLocalCache = true; };
    ASSERT_NO_FATAL_FAILURE(InitTestKVClient(0, owner, local));
    ASSERT_NO_FATAL_FAILURE(InitTestKVClient(1, reader, local));
    const std::string key = "spill_replica";
    constexpr size_t recordSize = 128 * 1024;
    const auto value = SpillTestValue(key, recordSize);
    DS_ASSERT_OK(owner->Set(key, value));
    std::string cached;
    DS_ASSERT_OK(reader->Get(key, cached));
    ASSERT_EQ(cached, value);
    // Force the secondary copy to spill instead of dropping it on eviction.
    DS_ASSERT_OK(cluster_->SetInjectAction(WORKER, 1, "evictAction.setSpill", "call()"));
    constexpr size_t fillers = 32;
    const std::string filler(1024 * 1024, 'z');
    for (size_t i = 0; i < fillers; ++i) {
        DS_ASSERT_OK(reader->Set("pressure_" + std::to_string(i), filler));
    }
    DS_ASSERT_OK(cluster_->ClearInjectAction(WORKER, 1, "evictAction.setSpill"));
    for (size_t i = 0; i < fillers; ++i) {
        DS_ASSERT_OK(reader->Del("pressure_" + std::to_string(i)));
    }
    DS_ASSERT_OK(reader->Set("resident", "hot"));
    constexpr char allocate[] = "worker.Allocator.AllocateMemory";
    constexpr char retry[] = "worker.AllocateMemory.afterOOM";
    constexpr char pull[] = "worker.before_GetObjectFromRemoteWorkerAndDump";
    constexpr char provider[] = "worker.BatchGetObjectRemote.afterRead";
    constexpr char wait[] = "worker.SpillReadAdmission.beforeWait";
    // QueryMeta can inline the primary's bytes, bypassing the remote RPC where allocation is restored.
    DS_ASSERT_OK(cluster_->SetInjectAction(WORKER, 0, "ocMetaManager.noNeedGetFromLocal", "return()"));
    DS_ASSERT_OK(cluster_->SetInjectAction(WORKER, 1, "ocMetaManager.noNeedGetFromLocal", "return()"));
    DS_ASSERT_OK(cluster_->SetInjectAction(WORKER, 0, provider, "call()"));
    DS_ASSERT_OK(cluster_->SetInjectAction(WORKER, 1, retry, "return(K_OUT_OF_MEMORY)"));
    DS_ASSERT_OK(cluster_->SetInjectAction(WORKER, 1, wait, "call()"));
    DS_ASSERT_OK(cluster_->SetInjectAction(WORKER, 1, pull, "1*pause()"));
    DS_ASSERT_OK(cluster_->SetInjectAction(WORKER, 1, allocate, "return(K_OUT_OF_MEMORY)"));
    std::vector<std::string> values;
    auto get = std::async(std::launch::async, [&] { return reader->Get({ key, "resident" }, values); });
    uint64_t count = 0;
    constexpr int timeoutSecs = 5;
    const auto reached = cluster_->WaitForExpectedResult([&] {
        RETURN_IF_NOT_OK(cluster_->GetInjectActionExecuteCount(WORKER, 1, pull, count));
        return count > 0 ? Status::OK() : Status(K_TRY_AGAIN, "Waiting for remote pull");
    }, timeoutSecs, K_OK);
    uint64_t failures = 0;
    DS_EXPECT_OK(cluster_->GetInjectActionExecuteCount(WORKER, 1, allocate, failures));
    DS_EXPECT_OK(cluster_->ClearInjectAction(WORKER, 1, allocate));
    DS_ASSERT_OK(cluster_->ClearInjectAction(WORKER, 1, pull));
    EXPECT_GT(failures, 1u);
    DS_ASSERT_OK(reached);
    DS_ASSERT_OK(get.get());
    EXPECT_EQ(values, (std::vector<std::string>{ value, "hot" }));
    DS_ASSERT_OK(cluster_->GetInjectActionExecuteCount(WORKER, 1, wait, count));
    EXPECT_GT(count, 0u);
    DS_ASSERT_OK(cluster_->GetInjectActionExecuteCount(WORKER, 1, retry, count));
    EXPECT_EQ(count, 0u);
    DS_ASSERT_OK(cluster_->GetInjectActionExecuteCount(WORKER, 0, provider, count));
    EXPECT_GT(count, 0u);
}

TEST_F(KVClientSpillRemoteTest, SpillRefillSurvivesLocationRollback)
{
    if (StrInWorkerLog(1, "datasystem_worker.INFO.log", "io_uring unavailable").IsOk()) {
        GTEST_SKIP() << "Worker could not initialize io_uring";
    }
    std::shared_ptr<KVClient> peer, reader;
    auto local = [](ConnectOptions &opts) { opts.enableLocalCache = true; };
    ASSERT_NO_FATAL_FAILURE(InitTestKVClient(0, peer, local));
    ASSERT_NO_FATAL_FAILURE(InitTestKVClient(1, reader, local));
    constexpr size_t recordSize = 128 * 1024;
    const std::string key = "spill_primary";
    const std::string other = "ordinary_copy";
    const auto value = SpillTestValue(key, recordSize);
    DS_ASSERT_OK(reader->Set(key, value));
    DS_ASSERT_OK(peer->Set(other, "new copy"));
    std::string cached;
    DS_ASSERT_OK(peer->Get(key, cached));
    ASSERT_EQ(cached, value);
    ASSERT_NO_FATAL_FAILURE(EvictColdKeys(reader));
    DS_ASSERT_OK(reader->Set("resident", "hot"));

    constexpr char pull[] = "worker.before_GetObjectFromRemoteWorkerAndDump";
    constexpr char registration[] = "CreateCopyMeta.skip";
    constexpr char rollback[] = "worker.ClearObject.BeforeErase";
    constexpr char oom[] = "LoadSpilledObjectToMemory";
    for (uint32_t worker : { 0u, 1u }) {
        DS_ASSERT_OK(cluster_->SetInjectAction(WORKER, worker, "ocMetaManager.noNeedGetFromLocal", "return()"));
    }
    DS_ASSERT_OK(cluster_->SetInjectAction(WORKER, 1, pull, "call()"));
    DS_ASSERT_OK(cluster_->SetInjectAction(WORKER, 1, registration, "return()"));
    DS_ASSERT_OK(cluster_->SetInjectAction(WORKER, 1, rollback, "call()"));
    DS_ASSERT_OK(cluster_->SetInjectAction(WORKER, 1, oom, "return()"));
    std::vector<std::string> values;
    DS_ASSERT_OK(reader->Get({ key, "resident" }, values));
    DS_ASSERT_OK(cluster_->ClearInjectAction(WORKER, 1, oom));
    ASSERT_EQ(values, (std::vector<std::string>{ value, "hot" }));
    uint64_t count = 0;
    DS_ASSERT_OK(cluster_->GetInjectActionExecuteCount(WORKER, 1, pull, count));
    ASSERT_GT(count, 0u);

    // A real new replica still registers. Its rejected registration must leave the old spill intact.
    DS_ASSERT_OK(reader->Get(other, cached));
    ASSERT_EQ(cached, "new copy");
    constexpr int timeoutSecs = 5;
    DS_ASSERT_OK(cluster_->WaitForExpectedResult([&] {
        RETURN_IF_NOT_OK(cluster_->GetInjectActionExecuteCount(WORKER, 1, rollback, count));
        return count > 0 ? Status::OK() : Status(K_TRY_AGAIN, "Waiting for copy rollback");
    }, timeoutSecs, K_OK));
    EXPECT_EQ(count, 1u);
    DS_ASSERT_OK(cluster_->GetInjectActionExecuteCount(WORKER, 1, registration, count));
    EXPECT_EQ(count, 1u);
    DS_ASSERT_OK(cluster_->ClearInjectAction(WORKER, 1, registration));
    DS_ASSERT_OK(cluster_->ClearInjectAction(WORKER, 1, rollback));
    DS_ASSERT_OK(cluster_->ClearInjectAction(WORKER, 1, pull));
    DS_ASSERT_OK(cluster_->SetInjectAction(WORKER, 1, pull, "return(K_RPC_PEER_DEAD)"));
    ASSERT_NO_FATAL_FAILURE(EvictColdKeys(reader));
    constexpr char enqueue[] = "SpillIoEngine.EnqueueRead.afterAdmission";
    DS_ASSERT_OK(cluster_->SetInjectAction(WORKER, 1, enqueue, "call()"));
    DS_ASSERT_OK(reader->Get(key, cached));
    ASSERT_EQ(cached, value);
    DS_ASSERT_OK(cluster_->GetInjectActionExecuteCount(WORKER, 1, enqueue, count));
    EXPECT_EQ(count, 1u);
    DS_ASSERT_OK(cluster_->GetInjectActionExecuteCount(WORKER, 1, pull, count));
    EXPECT_EQ(count, 0u);
}

class KVClientSpillAppendTest : public KVClientSpillEngineTest {
public:
    void SetClusterSetupOptions(ExternalClusterOptions &opts) override
    {
        KVClientSpillEngineTest::SetClusterSetupOptions(opts);
        opts.workerGflagParams += " -ipc_through_shared_memory=true -host_id_env_name=DS_SPILL_APPEND_HOST";
    }

    void SetUp() override
    {
        ASSERT_EQ(setenv("DS_SPILL_APPEND_HOST", "local", 1), 0);
        KVClientSpillEngineTest::SetUp();
    }

    void TearDown() override
    {
        KVClientSpillEngineTest::TearDown();
        (void)unsetenv("DS_SPILL_APPEND_HOST");
    }
};

TEST_F(KVClientSpillAppendTest, RoutedAppendAndColdReadsShareOneBatch)
{
    CheckColdReadsShareOneRing(ReadMode::ROUTED_APPEND);
}

TEST_F(KVClientHitTest, L2Hit)
{
    std::shared_ptr<KVClient> client0, client1;
    InitTestKVClient(0, client0, [&](ConnectOptions &opts) { (void)opts; });
    cluster_->SetInjectAction(ClusterNodeType::WORKER, 0, "hitinfo.prefix", "call()");
    cluster_->SetInjectAction(ClusterNodeType::WORKER, 0, "set.objectIsInvalidInmem", "call()");
    cluster_->SetInjectAction(ClusterNodeType::WORKER, 0, "set.objectIsInComplete", "call()");
    auto key = "l2_hit";
    client0->Set(key, std::string("a", kb800), SetParam{ .writeMode = WriteMode::WRITE_THROUGH_L2_CACHE });
    std::string getVal;
    client0->Get(key, getVal);
    // make sure the print of resource log finish
    sleep(logInterval);
    DS_ASSERT_OK(StrInResLog(0, "hit_info:0/0/1/0/0"));
}

TEST_F(KVClientHitTest, L2RemoteHit)
{
    std::shared_ptr<KVClient> client0, client1;
    InitTestKVClient(0, client0, [&](ConnectOptions &opts) { (void)opts; });
    InitTestKVClient(1, client1, [&](ConnectOptions &opts) { (void)opts; });
    cluster_->SetInjectAction(ClusterNodeType::WORKER, 0, "hitinfo.prefix", "call()");
    cluster_->SetInjectAction(ClusterNodeType::WORKER, 1, "hitinfo.prefix", "call()");
    cluster_->SetInjectAction(ClusterNodeType::WORKER, 0, "set.objectIsInvalidInmem", "call()");
    cluster_->SetInjectAction(ClusterNodeType::WORKER, 0, "set.objectIsInComplete", "call()");
    auto key = "l2_hit";
    client0->Set(key, std::string("a", kb800), SetParam{ .writeMode = WriteMode::WRITE_THROUGH_L2_CACHE });
    std::string getVal;
    client1->Get(key, getVal);
    // make sure the print of resource log finish
    sleep(logInterval);
    DS_ASSERT_OK(StrInResLog(0, "hit_info:0/0/0/0/0"));
    DS_ASSERT_OK(StrInResLog(1, "hit_info:0/0/0/1/0"));
}

TEST_F(KVClientHitTest, DiskRemoteHit)
{
    std::shared_ptr<KVClient> client0, client1;
    InitTestKVClient(0, client0, [&](ConnectOptions &opts) { (void)opts; });
    InitTestKVClient(1, client1, [&](ConnectOptions &opts) { (void)opts; });
    cluster_->SetInjectAction(ClusterNodeType::WORKER, 0, "hitinfo.prefix", "call()");
    cluster_->SetInjectAction(ClusterNodeType::WORKER, 1, "hitinfo.prefix", "call()");

    auto key = "disk_hit";
    client0->Set(key, std::string("a", kb800), SetParam{ .writeMode = WriteMode::WRITE_THROUGH_L2_CACHE });
    client0->Set("spill", std::string("a", kb800), SetParam{ .writeMode = WriteMode::WRITE_THROUGH_L2_CACHE });
    std::string getVal;
    client1->Get(key, getVal);
    // make sure the print of resource log finish
    sleep(logInterval);
    DS_ASSERT_OK(StrInResLog(0, "hit_info:0/0/0/0/0"));
    DS_ASSERT_OK(StrInResLog(1, "hit_info:0/0/0/1/0"));
}

TEST_F(KVClientHitTest, MultiRemoteHit)
{
    std::shared_ptr<KVClient> client0, client1;
    InitTestKVClient(0, client0, [&](ConnectOptions &opts) { (void)opts; });
    InitTestKVClient(1, client1, [&](ConnectOptions &opts) { (void)opts; });
    cluster_->SetInjectAction(ClusterNodeType::WORKER, 0, "hitinfo.prefix", "call()");
    cluster_->SetInjectAction(ClusterNodeType::WORKER, 1, "hitinfo.prefix", "call()");
    std::vector<std::string> keys;
    const auto keyNum = 10;
    for (auto i = 0; i < keyNum; i++) {
        auto key = FormatString("key_%d", i);
        DS_ASSERT_OK(client0->Set(key, "xxx"));
        std::string getVal;
        DS_ASSERT_OK(client1->Get(key, getVal));
    }
    // make sure the print of resource log finish
    sleep(logInterval);
    DS_ASSERT_OK(StrInResLog(0, "hit_info:0/0/0/0/0"));
    DS_ASSERT_OK(StrInResLog(1, "hit_info:0/0/0/10/0"));
}

TEST_F(KVClientHitTest, PartMiss)
{
    std::shared_ptr<KVClient> client0, client1;
    InitTestKVClient(0, client0, [&](ConnectOptions &opts) { (void)opts; });
    InitTestKVClient(1, client1, [&](ConnectOptions &opts) { (void)opts; });
    cluster_->SetInjectAction(ClusterNodeType::WORKER, 0, "hitinfo.prefix", "call()");
    cluster_->SetInjectAction(ClusterNodeType::WORKER, 1, "hitinfo.prefix", "call()");
    std::vector<std::string> keys;
    std::vector<std::string> vals;
    const auto keyNum = 10;
    for (auto i = 0; i < keyNum; i++) {
        auto key = FormatString("key_%d", i);
        auto missKey = key + "_miss";
        auto remoteKey = key + "_remote";
        DS_ASSERT_OK(client0->Set(key, "xxx"));
        DS_ASSERT_OK(client1->Set(remoteKey, "xxx"));
        keys.emplace_back(key);
        keys.emplace_back(remoteKey);
        keys.emplace_back(missKey);
    }
    DS_ASSERT_OK(client1->Get(keys, vals));
    // make sure the print of resource log finish
    sleep(logInterval);
    DS_ASSERT_OK(StrInResLog(0, "hit_info:0/0/0/0/0"));
    DS_ASSERT_OK(StrInResLog(1, "hit_info:10/0/0/10/10"));
}

TEST_F(KVClientHitTest, RoutedOwnerInlineMemHit)
{
    std::shared_ptr<KVClient> client;
    InitRoutedKVClient(0, client);
    for (size_t i = 0; i < cluster_->GetWorkerNum(); i++) {
        cluster_->SetInjectAction(ClusterNodeType::WORKER, i, "hitinfo.prefix", "call()");
    }
    // PREFERRED_META_OWNER places the data on the key's metadata owner and the routed Get is served
    // inline there. The owner is picked by the client-side ring, so assert whichever worker owns it.
    DS_ASSERT_OK(client->Set("routed_mem_hit", "xxx"));
    std::string getVal;
    DS_ASSERT_OK(client->Get("routed_mem_hit", getVal));
    sleep(logInterval);
    ASSERT_GE(FindWorkerWithResLog("hit_info:1/0/0/0/0"), 0);
    // hit_info alone cannot discriminate the inline path from a Phase-2 replica-read fallback (the
    // remote handler counts the same memHit), so also prove no remote-get was served: stop the
    // workers to flush access.log, then require every worker to be free of remote-get entries.
    client.reset();
    for (size_t i = 0; i < cluster_->GetWorkerNum(); i++) {
        DS_ASSERT_OK(cluster_->ShutdownNode(ClusterNodeType::WORKER, i));
    }
    for (size_t i = 0; i < cluster_->GetWorkerNum(); i++) {
        ASSERT_FALSE(StrInWorkerLog(static_cast<int>(i), "access.log", "DS_POSIX_REMOTE_GET").IsOk());
        ASSERT_FALSE(StrInWorkerLog(static_cast<int>(i), "access.log", "DS_POSIX_REMOTE_MGET").IsOk());
    }
}

TEST_F(KVClientHitTest, RoutedReplicaDirectMemHit)
{
    std::shared_ptr<KVClient> boundClient, routedClient;
    InitTestKVClient(0, boundClient, [&](ConnectOptions &opts) { (void)opts; });
    InitRoutedKVClient(2, routedClient);
    for (size_t i = 0; i < cluster_->GetWorkerNum(); i++) {
        cluster_->SetInjectAction(ClusterNodeType::WORKER, i, "hitinfo.prefix", "call()");
    }
    // Data lives on worker0 (bound writer). The value exceeds the QueryAndGet inline payload budget
    // (QUERY_AND_GET_MAX_TCP_PAYLOAD_SIZE), so the owner never serves it inline and the routed read
    // always reaches the replica via GetObjectRemote, where the data holder counts the memory hit.
    DS_ASSERT_OK(boundClient->Set("routed_replica_hit", std::string("a", kb800)));
    std::string getVal;
    DS_ASSERT_OK(routedClient->Get("routed_replica_hit", getVal));
    sleep(logInterval);
    DS_ASSERT_OK(StrInResLog(0, "hit_info:1/0/0/0/0"));
    // Prove the read traversed GetObjectRemote: an 800KB value can never be served inline, so the
    // memory hit above can only come from the remote-get phase.
    boundClient.reset();
    routedClient.reset();
    DS_ASSERT_OK(cluster_->ShutdownNode(ClusterNodeType::WORKER, 0));
    DS_ASSERT_OK(StrInAccessLog(0, "DS_POSIX_REMOTE_GET"));
}

TEST_F(KVClientHitTest, RoutedDiskHit)
{
    std::shared_ptr<KVClient> boundClient, routedClient;
    InitTestKVClient(0, boundClient, [&](ConnectOptions &opts) { (void)opts; });
    InitRoutedKVClient(2, routedClient);
    for (size_t i = 0; i < cluster_->GetWorkerNum(); i++) {
        cluster_->SetInjectAction(ClusterNodeType::WORKER, i, "hitinfo.prefix", "call()");
    }
    DS_ASSERT_OK(boundClient->Set("routed_disk_hit", std::string("a", kb800),
                                  SetParam{ .writeMode = WriteMode::WRITE_THROUGH_L2_CACHE }));
    DS_ASSERT_OK(boundClient->Set("spill_routed", std::string("a", kb800),
                                  SetParam{ .writeMode = WriteMode::WRITE_THROUGH_L2_CACHE }));
    std::string getVal;
    DS_ASSERT_OK(routedClient->Get("routed_disk_hit", getVal));
    sleep(logInterval);
    DS_ASSERT_OK(StrInResLog(0, "hit_info:0/1/0/0/0"));
}

TEST_F(KVClientHitTest, RoutedBatchRemoteHit)
{
    std::shared_ptr<KVClient> boundClient, routedClient;
    InitTestKVClient(0, boundClient, [&](ConnectOptions &opts) { (void)opts; });
    InitRoutedKVClient(2, routedClient);
    for (size_t i = 0; i < cluster_->GetWorkerNum(); i++) {
        cluster_->SetInjectAction(ClusterNodeType::WORKER, i, "hitinfo.prefix", "call()");
    }
    DS_ASSERT_OK(boundClient->Set("routed_batch_hit_a", std::string("a", kb800),
                                  SetParam{ .writeMode = WriteMode::WRITE_THROUGH_L2_CACHE }));
    DS_ASSERT_OK(boundClient->Set("routed_batch_hit_b", std::string("a", kb800),
                                  SetParam{ .writeMode = WriteMode::WRITE_THROUGH_L2_CACHE }));
    DS_ASSERT_OK(boundClient->Set("spill_routed", std::string("a", kb800),
                                  SetParam{ .writeMode = WriteMode::WRITE_THROUGH_L2_CACHE }));
    std::vector<std::string> keys = { "routed_batch_hit_a", "routed_batch_hit_b" };
    std::vector<std::string> vals;
    DS_ASSERT_OK(routedClient->Get(keys, vals));
    sleep(logInterval);
    // Both keys share the worker0 endpoint, so one BatchGetObjectRemote serves them and each
    // delivered key counts exactly once on the data holder.
    DS_ASSERT_OK(StrInResLog(0, "hit_info:0/2/0/0/0"));
    boundClient.reset();
    routedClient.reset();
    DS_ASSERT_OK(cluster_->ShutdownNode(ClusterNodeType::WORKER, 0));
    DS_ASSERT_OK(StrInAccessLog(0, "DS_POSIX_REMOTE_MGET"));
}

TEST_F(KVClientHitTest, RoutedMiss)
{
    std::shared_ptr<KVClient> client;
    InitRoutedKVClient(0, client);
    for (size_t i = 0; i < cluster_->GetWorkerNum(); i++) {
        cluster_->SetInjectAction(ClusterNodeType::WORKER, i, "hitinfo.prefix", "call()");
    }
    std::string getVal;
    (void)client->Get("routed_miss_key", getVal);
    sleep(logInterval);
    // The miss is counted by the metadata owner that served the QueryAndGet.
    ASSERT_GE(FindWorkerWithResLog("hit_info:0/0/0/0/1"), 0);
}

};  // namespace st
}  // namespace datasystem
