/**
 * Copyright (c) Huawei Technologies Co., Ltd. 2026. All rights reserved.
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

#ifdef USE_URMA_MOCK

#include <chrono>
#include <cstdlib>
#include <cstring>
#include <fstream>
#include <future>
#include <memory>
#include <string>
#include <thread>
#include <unistd.h>
#include <vector>

#include "client/kv_cache/append_st_rpc.h"
#include "client/object_cache/oc_client_common.h"
#include "cluster/test_port_allocator.h"
#include "common_distributed_ext.h"
#include "datasystem/client/object_cache/transport/rpc/worker_rpc_client.h"
#include "datasystem/common/ak_sk/signature.h"
#include "datasystem/common/flags/flags.h"
#include "datasystem/common/inject/inject_point.h"
#include "datasystem/common/log/access_recorder.h"
#include "datasystem/common/rdma/fast_transport_manager_wrapper.h"
#include "datasystem/common/rdma/urma_manager.h"
#include "datasystem/common/rpc/api_deadline.h"
#include "datasystem/common/util/request_context.h"
#include "datasystem/common/util/raii.h"
#include "datasystem/common/util/status_helper.h"
#include "datasystem/kv_client.h"

DS_DECLARE_bool(enable_urma);

namespace datasystem::st {
namespace {
constexpr char GET_BUFFER_ENV[] = "DATASYSTEM_UB_GET_DATA_SIZE_BYTES";
constexpr char MOCK_PATH_ENV[] = "URMA_MOCK_UDS_BASE_DIR";
constexpr char QAG_QUERY[] = "worker.QueryAndGet.QueryMissMetadata";
constexpr char QAG_ENCODE[] = "worker.QueryAndGet.EncodeUb";
constexpr char GET_REMOTE[] = "worker.GetObjectRemote.afterRead";
constexpr char GATHER_AFTER_ACQUIRE[] = "UrmaManager.GatherWriteAfterAcquire";
constexpr char GATHER_WRITE_ERROR[] = "UrmaManager.GatherWriteError";
constexpr char BEFORE_PUBLISH[] = "WorkerRpcClient.InvokeSet.beforeRpc";
constexpr char WRITE_ERROR[] = "UrmaManager.UrmaWriteError";
constexpr char PORT_STATUS[] = "UrmaMock.QueryPortStatus";
constexpr char WRITE_DENIED[] = "PeerUbAdmission.CheckWriteTarget.blocked";
constexpr char SKIP_WARMUP[] = "ObjectClientImpl.ClientWorkerWarmup.skip";
constexpr int64_t REQUEST_TIMEOUT_MS = 7000;
}  // namespace

class KVClientAppendUbTest : public OCClientCommon {
protected:
    explicit KVClientAppendUbTest(bool enableFallback = false) : enableFallback_(enableFallback)
    {
    }

    Status Init() override
    {
        ExternalClusterOptions opts;
        SetClusterSetupOptions(opts);
        SetDefaultOptions(opts);
        opts.rootDir = "/tmp/ds_append_ub_case_" + std::to_string(getpid());
        std::string suite;
        std::string test;
        GetCurTestName(suite, test);
        TestPortAllocator::Instance().SetOwnerInfo("st_gtest", suite + "." + test, opts.rootDir);
        cluster_ = std::make_unique<ExternalCluster>(opts);
        return Status::OK();
    }

    void SetClusterSetupOptions(ExternalClusterOptions &opts) override
    {
        opts.numCoordinators = 1;
        opts.numWorkers = 1;
        opts.workerGflagParams = " -shared_memory_size_mb=256 -arena_per_tenant=1 -ipc_through_shared_memory=false"
                                 " -enable_urma=true -host_id_env_name=";
        opts.workerGflagParams +=
            enableFallback_ ? " -enable_transport_fallback=true" : " -enable_transport_fallback=false";
    }

    int GetTestCaseTimeoutSecs() const override
    {
        return 30;
    }

    void SetUp() override
    {
        oldUrma_ = FLAGS_enable_urma;
        FLAGS_enable_urma = true;
        const auto mockPath = "/tmp/ds_urma_append_" + std::to_string(getpid());
        ASSERT_EQ(setenv(MOCK_PATH_ENV, mockPath.c_str(), 1), 0);
        DS_ASSERT_OK(inject::Set(SKIP_WARMUP, "call()"));
        ASSERT_NO_FATAL_FAILURE(ExternalClusterTest::SetUp());
    }

    void TearDown() override
    {
        if (cluster_ != nullptr) {
            ExternalClusterTest::TearDown();
        }
        (void)inject::Clear(SKIP_WARMUP);
        (void)inject::Clear(BEFORE_PUBLISH);
        (void)inject::Clear(WRITE_ERROR);
        (void)unsetenv(GET_BUFFER_ENV);
        (void)unsetenv(MOCK_PATH_ENV);
        FLAGS_enable_urma = oldUrma_;
    }

    void NewClient(std::unique_ptr<KVClient> &client, const char *receiveSize,
                   int64_t timeout = REQUEST_TIMEOUT_MS, uint32_t worker = 0)
    {
        ASSERT_EQ(setenv(GET_BUFFER_ENV, receiveSize, 1), 0);
        ConnectOptions opts;
        InitConnectOpt(worker, opts);
        opts.enableLocalCache = false;
        opts.requestTimeoutMs = timeout;
        opts.dataPlacementPolicy = DataPlacementPolicy::PREFERRED_META_OWNER;
        client = std::make_unique<KVClient>(opts);
        DS_ASSERT_OK(client->Init());
    }

    Status AwaitCount(const char *name, uint64_t expected = 1)
    {
        return cluster_->WaitForExpectedResult([&] {
            uint64_t count = 0;
            RETURN_IF_NOT_OK(cluster_->GetInjectActionExecuteCount(WORKER, 0, name, count));
            return count < expected ? Status(K_TRY_AGAIN, name) : Status::OK();
        }, 3, K_OK);
    }

    void ExpectCount(const char *name, uint64_t expected, uint32_t worker = 0)
    {
        uint64_t count = 0;
        DS_ASSERT_OK(cluster_->GetInjectActionExecuteCount(WORKER, worker, name, count));
        EXPECT_EQ(count, expected) << name;
    }

    void ExpectUbValue(KVClient &client, const std::string &key, const std::string &expected)
    {
        std::string result;
        DS_ASSERT_OK(client.Get(key, result));
        EXPECT_EQ(result, expected);
        EXPECT_EQ(AccessTransportTracker::ToString(), "UB");
    }

    struct GuardedUbRead {
        std::shared_ptr<UrmaManager::BufferHandle> handle;
        uint8_t *data = nullptr;
        GetObjectRemoteReqPb request;
    };

    static void PrepareProbe(const std::string &key, uint64_t bufferSize, GuardedUbRead &probe)
    {
        DS_ASSERT_OK(UrmaManager::Instance().GetMemoryBufferHandle(probe.handle, bufferSize));
        uint64_t size = 0;
        DS_ASSERT_OK(UrmaManager::Instance().GetMemoryBufferInfo(
            probe.handle, probe.data, size, *probe.request.mutable_urma_info()));
        ASSERT_NE(probe.data, nullptr);
        ASSERT_GE(size, bufferSize);
        std::memset(probe.data, '@', bufferSize);
        probe.request.set_object_key(key);
        probe.request.set_data_size(0);
        DS_ASSERT_OK(GetLocalTransportInstanceId(*probe.request.mutable_urma_instance_id()));
    }

    void ProbeAndReadGuardedPrefix(KVClient &writer, const std::string &key)
    {
        constexpr uint64_t prefixSize = 4;
        constexpr uint64_t bufferSize = 6;
        ConnectOptions opts;
        InitConnectOpt(0, opts);
        auto signature = std::make_shared<Signature>(opts.accessKey, opts.secretKey);
        client::WorkerRpcClient rpc(HostPort(opts.host, opts.port), signature);
        DS_ASSERT_OK(rpc.Init());

        GuardedUbRead probe;
        ASSERT_NO_FATAL_FAILURE(PrepareProbe(key, bufferSize, probe));
        auto &request = probe.request;
        const auto *buffer = probe.data;
        ApiDeadlineGuard deadline(REQUEST_TIMEOUT_MS);
        GetObjectRemoteRspPb response;
        std::vector<RpcMessage> payloads;
        DS_ASSERT_OK(rpc.InvokeGetObject(request, response, payloads));
        ASSERT_EQ(response.error().error_code(), K_OC_REMOTE_GET_NOT_ENOUGH);
        ASSERT_EQ(response.data_size(), static_cast<int64_t>(prefixSize));
        EXPECT_TRUE(payloads.empty());
        EXPECT_EQ(std::string(reinterpret_cast<const char *>(buffer), bufferSize), "@@@@@@");

        request.set_data_size(static_cast<uint64_t>(response.data_size()));
        DS_ASSERT_OK(writer.Append(key, "EF", {}));
        response.Clear();
        DS_ASSERT_OK(rpc.InvokeGetObject(request, response, payloads));
        ASSERT_EQ(response.error().error_code(), K_OK);
        ASSERT_EQ(response.data_source(), DATA_ALREADY_TRANSFERRED);
        ASSERT_EQ(response.data_size(), static_cast<int64_t>(prefixSize));

        ASSERT_TRUE(payloads.empty());
        EXPECT_EQ(std::string(reinterpret_cast<const char *>(buffer), bufferSize), "ABCD@@");
    }

    void ReadWhileValueGrows()
    {
        std::unique_ptr<KVClient> writer;
        std::unique_ptr<KVClient> reader;
        ASSERT_NO_FATAL_FAILURE(NewClient(writer, "64"));
        ASSERT_NO_FATAL_FAILURE(NewClient(reader, "2"));
        const auto key = NewObjectKey();
        DS_ASSERT_OK(writer->Append(key, "AB", {}));
        DS_ASSERT_OK(writer->Append(key, "CD", {}));
        DS_ASSERT_OK(cluster_->SetInjectAction(WORKER, 0, GET_REMOTE, "1*pause()"));

        std::string value;
        auto read = std::async(std::launch::async, [&] { return reader->Get(key, value); });
        bool paused = true;
        Raii release([&] {
            if (paused) {
                (void)cluster_->ClearInjectAction(WORKER, 0, GET_REMOTE);
            }
        });
        DS_ASSERT_OK(AwaitCount(GET_REMOTE));
        DS_ASSERT_OK(writer->Append(key, "EF", {}));
        if (enableFallback_) {
            DS_ASSERT_OK(cluster_->SetInjectAction(WORKER, 0, GATHER_WRITE_ERROR, "1*return()"));
        }
        ExpectCount(GET_REMOTE, 1);
        DS_ASSERT_OK(cluster_->SetInjectAction(WORKER, 0, GET_REMOTE, "call()"));
        paused = false;
        DS_ASSERT_OK(read.get());
        ExpectCount(GET_REMOTE, 0);
        if (enableFallback_) {
            EXPECT_EQ(value, "ABCDEF");
            ExpectCount(GATHER_WRITE_ERROR, 1);
        } else {
            EXPECT_EQ(value, "ABCD");
        }
    }

private:
    const bool enableFallback_;
    bool oldUrma_ = false;
};

TEST_F(KVClientAppendUbTest, BinaryAppendAndLocalQagInline)
{
    std::unique_ptr<KVClient> client;
    ASSERT_NO_FATAL_FAILURE(NewClient(client, "64"));
    const auto key = NewObjectKey();
    const std::string first("A\0", 2);
    const std::string second("B\0C", 3);
    DS_ASSERT_OK(client->Append(key, first, {}));
    ASSERT_EQ(AccessTransportTracker::ToString(), "UB");
    DS_ASSERT_OK(cluster_->SetInjectAction(WORKER, 0, GATHER_AFTER_ACQUIRE, "call()"));
    ASSERT_NO_FATAL_FAILURE(ExpectUbValue(*client, key, first));
    ExpectCount(GATHER_AFTER_ACQUIRE, 1);
    DS_ASSERT_OK(client->Append(key, second, {}));
    ASSERT_EQ(AccessTransportTracker::ToString(), "UB");

    for (const auto *point : { QAG_QUERY, QAG_ENCODE, GET_REMOTE }) {
        DS_ASSERT_OK(cluster_->SetInjectAction(WORKER, 0, point, "call()"));
    }
    ASSERT_NO_FATAL_FAILURE(ExpectUbValue(*client, key, first + second));
    ExpectCount(QAG_QUERY, 0);
    ExpectCount(QAG_ENCODE, 1);
    ExpectCount(GET_REMOTE, 0);

    const auto ordinary = NewObjectKey();
    DS_ASSERT_OK(client->Set(ordinary, "ordinary"));
    ASSERT_NO_FATAL_FAILURE(ExpectUbValue(*client, ordinary, "ordinary"));
    ExpectCount(QAG_ENCODE, 2);
    ExpectCount(GET_REMOTE, 0);
}

TEST_F(KVClientAppendUbTest, FixedRetryPreservesReportedPrefix)
{
    ASSERT_NO_FATAL_FAILURE(ReadWhileValueGrows());
}

TEST_F(KVClientAppendUbTest, StageTwoSizeProbeAndPrefixReadPreserveGuardBytes)
{
    std::unique_ptr<KVClient> writer;
    ASSERT_NO_FATAL_FAILURE(NewClient(writer, "64"));
    const auto key = NewObjectKey();
    DS_ASSERT_OK(writer->Append(key, "AB", {}));
    DS_ASSERT_OK(writer->Append(key, "CD", {}));
    ASSERT_NO_FATAL_FAILURE(ProbeAndReadGuardedPrefix(*writer, key));
    ASSERT_NO_FATAL_FAILURE(ExpectUbValue(*writer, key, "ABCDEF"));
}

class KVClientAppendUbFallbackTest : public KVClientAppendUbTest {
protected:
    KVClientAppendUbFallbackTest() : KVClientAppendUbTest(true)
    {
    }

    void IsolateWorkerUbPorts(client::WorkerRpcClient &rpc, const HostPort &worker)
    {
        ApiDeadlineGuard deadline(REQUEST_TIMEOUT_MS);
        GetHashRingRspPb ring;
        DS_ASSERT_OK(rpc.InvokeGetHashRing(0, ring));
        const auto &members = ring.hash_ring().members();
        const auto member = members.find(worker.ToString());
        ASSERT_NE(member, members.end());
        DS_ASSERT_OK(cluster_->SetInjectAction(WORKER, 0, PORT_STATUS, "call(4,4)"));
        DS_ASSERT_OK(cluster_->WaitForExpectedResult([&] {
            QueryUbPortHealthRspPb response;
            RETURN_IF_NOT_OK(rpc.QueryUbPortHealth(member->second.id(), REQUEST_TIMEOUT_MS, response));
            const auto &summary = response.health_summary();
            const auto &ports = summary.ub_port_health();
            if (summary.writable() || !ports.valid() || ports.verification_pending() ||
                ports.total_port_count() != 4 || ports.bad_port_count() != ports.total_port_count()) {
                return Status(K_TRY_AGAIN, "Waiting for confirmed worker UB port isolation");
            }
            return Status::OK();
        }, 5, K_OK));
    }
};

TEST_F(KVClientAppendUbFallbackTest, TcpFallbackReturnsCompleteValueAfterFixedUbRead)
{
    ASSERT_NO_FATAL_FAILURE(ReadWhileValueGrows());
}

TEST_F(KVClientAppendUbFallbackTest, ZeroCapacityProbeReportsSizeBeforeDeniedUbFallsBackToTcp)
{
    std::unique_ptr<KVClient> writer;
    ASSERT_NO_FATAL_FAILURE(NewClient(writer, "64"));
    const auto key = NewObjectKey();
    DS_ASSERT_OK(writer->Append(key, "AB", {}));
    DS_ASSERT_OK(writer->Append(key, "CD", {}));
    ConnectOptions opts;
    InitConnectOpt(0, opts);
    const HostPort worker(opts.host, opts.port);
    auto signature = std::make_shared<Signature>(opts.accessKey, opts.secretKey);
    client::WorkerRpcClient rpc(worker, signature);
    DS_ASSERT_OK(rpc.Init());
    constexpr uint64_t bufferSize = 6;
    GuardedUbRead probe;
    ASSERT_NO_FATAL_FAILURE(PrepareProbe(key, bufferSize, probe));
    ASSERT_NO_FATAL_FAILURE(IsolateWorkerUbPorts(rpc, worker));
    DS_ASSERT_OK(cluster_->SetInjectAction(WORKER, 0, WRITE_DENIED, "call()"));
    GetObjectRemoteRspPb response;
    std::vector<RpcMessage> payloads;
    ApiDeadlineGuard deadline(REQUEST_TIMEOUT_MS);
    DS_ASSERT_OK(rpc.InvokeGetObject(probe.request, response, payloads));
    ASSERT_EQ(response.error().error_code(), K_OC_REMOTE_GET_NOT_ENOUGH);
    ASSERT_EQ(response.data_size(), 4);
    EXPECT_TRUE(payloads.empty());
    EXPECT_EQ(std::string(reinterpret_cast<const char *>(probe.data), bufferSize), "@@@@@@");

    probe.request.set_data_size(static_cast<uint64_t>(response.data_size()));
    response.Clear();
    DS_ASSERT_OK(rpc.InvokeGetObject(probe.request, response, payloads));
    DS_ASSERT_OK(AwaitCount(WRITE_DENIED));
    ASSERT_EQ(response.error().error_code(), K_OK);
    ASSERT_EQ(response.data_source(), DATA_IN_PAYLOAD);
    ASSERT_EQ(response.data_size(), 4);
    ASSERT_EQ(payloads.size(), 1u);
    EXPECT_EQ(std::string(static_cast<const char *>(payloads.front().Data()), payloads.front().Size()), "ABCD");
    EXPECT_EQ(std::string(reinterpret_cast<const char *>(probe.data), bufferSize), "@@@@@@");
}

class KVClientSpillUbTest : public KVClientAppendUbTest {
protected:
    Status Init() override
    {
        // The parent fixture places spill files on /tmp, which may reject O_DIRECT on tmpfs.
        return ExternalClusterTest::Init();
    }

    void SetClusterSetupOptions(ExternalClusterOptions &opts) override
    {
        KVClientAppendUbTest::SetClusterSetupOptions(opts);
        opts.enableSpill = true;
        opts.workerGflagParams += " -shared_memory_size_mb=64 -spill_io_mode=direct_io_uring";
    }

    void EvictColdKeys(KVClient &client)
    {
        // Keep setup writes below the 1 MiB fallback limit while the worker registers its first segment.
        constexpr size_t fillerCount = 256;
        constexpr size_t fillerBytes = 512 * 1024;
        const std::string filler(fillerBytes, 'z');
        for (size_t i = 0; i < fillerCount; ++i) {
            DS_ASSERT_OK(client.Set("ub_filler_" + std::to_string(i), filler));
        }
        for (size_t i = 0; i < fillerCount; ++i) {
            DS_ASSERT_OK(client.Del("ub_filler_" + std::to_string(i)));
        }
    }
};

TEST_F(KVClientSpillUbTest, BatchRefillPreservesValuesAndMisses)
{
    std::ifstream log(cluster_->GetRootDir() + "/worker0/log/datasystem_worker.INFO.log");
    ASSERT_TRUE(log.is_open());
    for (std::string line; std::getline(log, line);) {
        if (line.find("io_uring unavailable") != std::string::npos) {
            GTEST_SKIP() << "Worker could not initialize io_uring";
        }
    }
    constexpr size_t receiveBytes = 1024 * 1024;
    ASSERT_EQ(setenv(GET_BUFFER_ENV, std::to_string(receiveBytes).c_str(), 1), 0);
    ConnectOptions options;
    InitConnectOpt(0, options);
    options.enableLocalCache = true;
    KVClient client(options);
    DS_ASSERT_OK(client.Init());
    constexpr size_t recordSize = 128 * 1024;
    const std::string first(recordSize, 'A');
    const std::string second(recordSize, 'B');
    DS_ASSERT_OK(client.Set("cold_a", first));
    DS_ASSERT_OK(client.Set("cold_b", second));
    ASSERT_NO_FATAL_FAILURE(EvictColdKeys(client));
    DS_ASSERT_OK(client.Set("hot", "resident"));

    constexpr char lookup[] = "worker.SpillReadBatch.lookup";
    constexpr char enqueue[] = "SpillIoEngine.EnqueueRead.afterAdmission";
    constexpr char write[] = "worker.get.urma_write_ok";
    for (const auto *point : { lookup, enqueue, write }) {
        DS_ASSERT_OK(cluster_->SetInjectAction(WORKER, 0, point, "call()"));
    }
    const std::vector<std::string> keys{ "cold_b", "missing", "hot", "cold_a" };
    std::vector<std::string> values;
    DS_ASSERT_OK(client.Get(keys, values));
    ASSERT_EQ(values, (std::vector<std::string>{ second, "", "resident", first }));
    ExpectCount(lookup, keys.size());
    ExpectCount(enqueue, 2);
    ExpectCount(write, 3);
    values.clear();
    EXPECT_EQ(client.Get({ "missing", "also_missing" }, values).GetCode(), K_NOT_FOUND);
    ExpectCount(write, 3);
}

TEST_F(KVClientAppendUbTest, MixedMGetResizesOnlyTheAppendItem)
{
    std::unique_ptr<KVClient> client;
    ASSERT_NO_FATAL_FAILURE(NewClient(client, "2"));
    const auto key = NewObjectKey();
    const auto ordinary = NewObjectKey();
    const auto missing = NewObjectKey();
    DS_ASSERT_OK(client->Append(key, "AB", {}));
    DS_ASSERT_OK(client->Append(key, "CD", {}));
    DS_ASSERT_OK(client->Set(ordinary, "z"));
    DS_ASSERT_OK(cluster_->SetInjectAction(WORKER, 0, GET_REMOTE, "call()"));

    std::vector<std::string> values;
    DS_ASSERT_OK(client->Get({ ordinary, missing, key }, values));
    EXPECT_EQ(values, (std::vector<std::string>{ "z", "", "ABCD" }));
    ExpectCount(GET_REMOTE, 1);
}

TEST_F(KVClientAppendUbTest, GetIgnoresAbandonedAndStillPendingUbIntervals)
{
    std::unique_ptr<KVClient> writer;
    std::unique_ptr<KVClient> pendingWriter;
    ASSERT_NO_FATAL_FAILURE(NewClient(writer, "64"));
    ASSERT_NO_FATAL_FAILURE(NewClient(pendingWriter, "64"));
    const auto key = NewObjectKey();
    AppendParam param;
    param.initialCapacityBytes = 64;
    DS_ASSERT_OK(writer->Append(key, "C", param));
    DS_ASSERT_OK(inject::Set(BEFORE_PUBLISH, "1*return(K_RUNTIME_ERROR)"));
    EXPECT_EQ(writer->Append(key, "lost", {}).GetCode(), K_RUNTIME_ERROR);
    DS_ASSERT_OK(inject::Set(BEFORE_PUBLISH, "1*pause()"));
    auto pending = std::async(std::launch::async, [&] { return pendingWriter->Append(key, "inflight", {}); });
    Raii release([] { (void)inject::Clear(BEFORE_PUBLISH); });
    const auto deadline = std::chrono::steady_clock::now() + std::chrono::seconds(3);
    uint64_t count = 0;
    do {
        count = inject::GetExecuteCount(BEFORE_PUBLISH);
        if (count != 0) {
            break;
        }
        std::this_thread::sleep_for(std::chrono::milliseconds(10));
    } while (std::chrono::steady_clock::now() < deadline);
    ASSERT_EQ(count, 1u);
    DS_ASSERT_OK(writer->Append(key, "D", {}));
    DS_ASSERT_OK(cluster_->SetInjectAction(WORKER, 0, GATHER_AFTER_ACQUIRE, "call()"));
    ASSERT_NO_FATAL_FAILURE(ExpectUbValue(*writer, key, "CD"));
    ExpectCount(GATHER_AFTER_ACQUIRE, 1);
    DS_ASSERT_OK(inject::Clear(BEFORE_PUBLISH));
    DS_ASSERT_OK(pending.get());
}

TEST_F(KVClientAppendUbTest, FailedUploadAndClientDisconnectAllowGrowth)
{
    constexpr int64_t writerTimeoutMs = 1000;
    constexpr char allocate[] = "worker.Allocator.AllocateMemory";
    std::unique_ptr<KVClient> reader;
    std::unique_ptr<KVClient> writer;
    ASSERT_NO_FATAL_FAILURE(NewClient(reader, "64"));
    ASSERT_NO_FATAL_FAILURE(NewClient(writer, "64", writerTimeoutMs));
    const auto key = NewObjectKey();
    AppendParam param;
    param.initialCapacityBytes = 5;
    DS_ASSERT_OK(reader->Append(key, "A", param));
    DS_ASSERT_OK(cluster_->SetInjectAction(WORKER, 0, allocate, "call()"));

    DS_ASSERT_OK(inject::Set(WRITE_ERROR, "1*return()"));
    ASSERT_TRUE(writer->Append(key, "lost", {}).IsError());
    ASSERT_EQ(inject::GetExecuteCount(WRITE_ERROR), 1u);
    DS_ASSERT_OK(inject::Clear(WRITE_ERROR));
    writer.reset();

    ASSERT_NO_FATAL_FAILURE(ExpectUbValue(*reader, key, "A"));
    ExpectCount(allocate, 0);
    DS_ASSERT_OK(reader->Append(key, "B", {}));
    ExpectCount(allocate, 1);
    ASSERT_NO_FATAL_FAILURE(ExpectUbValue(*reader, key, "AB"));
}

class KVClientAppendUbTopologyTest : public KVClientAppendUbTest, public CommonDistributedExt {
protected:
    BaseCluster *GetCluster() override
    {
        return cluster_.get();
    }

    void SetClusterSetupOptions(ExternalClusterOptions &opts) override
    {
        KVClientAppendUbTest::SetClusterSetupOptions(opts);
        opts.numWorkers = 2;
        opts.waitWorkerReady = true;
        opts.workerGflagParams += " -enable_transport_fallback=true -enable_memory_rebalance=false"
                                  " -node_timeout_s=5 -node_dead_timeout_s=8";
    }

    int GetTestCaseTimeoutSecs() const override
    {
        return 100;
    }

    void SetUp() override
    {
        ASSERT_NO_FATAL_FAILURE(KVClientAppendUbTest::SetUp());
        ASSERT_NO_FATAL_FAILURE(WaitAllMembersJoinClusterTopology(2, 25));
        ASSERT_NO_FATAL_FAILURE(ObtainTokens());
        ASSERT_NO_FATAL_FAILURE(InitWorkersInfoMap({ 0, 1 }));
    }

    std::string KeyOwnedBy(uint32_t owner)
    {
        const auto prefix = NewObjectKey();
        for (int i = 0; i < 1000; ++i) {
            const auto key = prefix + "-" + std::to_string(i);
            WorkerEntry entry;
            entry.index = -1;
            GetMetaLocationById(key, { 0, 1 }, entry);
            if (entry.index == static_cast<int>(owner)) {
                return key;
            }
        }
        return {};
    }
};

class KVClientAppendShmUbTopologyTest : public KVClientAppendUbTopologyTest {
protected:
    void SetClusterSetupOptions(ExternalClusterOptions &opts) override
    {
        KVClientAppendUbTopologyTest::SetClusterSetupOptions(opts);
        opts.workerSpecifyGflagParams[0] =
            "-ipc_through_shared_memory=true -host_id_env_name=" + std::string(HOST_ID_ENV);
    }

    void SetUp() override
    {
        ASSERT_EQ(setenv(HOST_ID_ENV, "append-source", 1), 0);
        KVClientAppendUbTopologyTest::SetUp();
    }

    void TearDown() override
    {
        KVClientAppendUbTopologyTest::TearDown();
        (void)unsetenv(HOST_ID_ENV);
    }

private:
    static constexpr char HOST_ID_ENV[] = "DS_APPEND_SCALE_IN_HOST_ID";
};

TEST_F(KVClientAppendShmUbTopologyTest, LEVEL1_ScaleInFallsBackToUbOnBoundWorker)
{
    constexpr uint32_t source = 0;
    constexpr uint32_t target = 1;
    constexpr char draining[] = "worker.RestoreScaleIn.beforeCheckAsyncTasksThreadCreation";
    const auto key = KeyOwnedBy(source);
    ASSERT_FALSE(key.empty());
    const auto fresh = KeyOwnedBy(source);
    ASSERT_FALSE(fresh.empty());
    ASSERT_NE(key, fresh);
    std::unique_ptr<KVClient> writer;
    ASSERT_NO_FATAL_FAILURE(NewClient(writer, "64", REQUEST_TIMEOUT_MS, source));
    DS_ASSERT_OK(writer->Append(key, "A", {}));
    ASSERT_EQ(AccessTransportTracker::ToString(), "SHM");

    // Hold the source after SHM admission closes and before it publishes EXITING or starts migration.
    DS_ASSERT_OK(cluster_->SetInjectAction(WORKER, source, draining, "1*pause()"));
    {
        Raii resume([&] { (void)cluster_->ClearInjectAction(WORKER, source, draining); });
        VoluntaryScaleDownInject(source);
        DS_ASSERT_OK(AwaitCount(draining));
        DS_ASSERT_OK(writer->Append(key, "B", {}));
        ASSERT_EQ(AccessTransportTracker::ToString(), "UB");
        DS_ASSERT_OK(writer->Append(key, "C", {}));
        ASSERT_EQ(AccessTransportTracker::ToString(), "UB");

        // Count only the new key. It must reach the draining source before the target creates it.
        constexpr char create[] = "worker.Create.begin";
        DS_ASSERT_OK(cluster_->SetInjectAction(WORKER, source, create, "call()"));
        DS_ASSERT_OK(cluster_->SetInjectAction(WORKER, target, create, "call()"));
        DS_ASSERT_OK(writer->Append(fresh, "X", {}));
        ExpectCount(create, 1, source);
        ExpectCount(create, 1, target);
    }
    writer.reset();
    ASSERT_NO_FATAL_FAILURE(WaitAllMembersJoinClusterTopology(1, 25));
    std::unique_ptr<KVClient> reader;
    ASSERT_NO_FATAL_FAILURE(NewClient(reader, "64", REQUEST_TIMEOUT_MS, target));
    ASSERT_NO_FATAL_FAILURE(ExpectUbValue(*reader, key, "ABC"));
    ASSERT_NO_FATAL_FAILURE(ExpectUbValue(*reader, fresh, "X"));
}

TEST_F(KVClientAppendUbTopologyTest, LEVEL1_ScaleInPullsAppendByUbWithTcpFallback)
{
    constexpr uint32_t source = 0;
    constexpr uint32_t target = 1;
    constexpr size_t objectCount = 33;
    constexpr size_t fallbackCount = 2;
    constexpr char notify[] = "WorkerOCServiceImpl.NotifyRemoteGet.afterAdmission";
    constexpr char pull[] = "worker.before_GetObjectFromRemoteWorkerAndDump";
    constexpr char ub[] = "worker.Append.pulledByUb";
    constexpr char tcp[] = "worker.Append.pulledByTcp";
    std::vector<std::string> keys;
    std::unique_ptr<KVClient> writer;
    ASSERT_NO_FATAL_FAILURE(NewClient(writer, "64", REQUEST_TIMEOUT_MS, source));
    for (size_t i = 0; i < objectCount; ++i) {
        const auto key = KeyOwnedBy(source);
        ASSERT_FALSE(key.empty());
        keys.push_back(key);
        DS_ASSERT_OK(writer->Append(key, "AB", {}));
        DS_ASSERT_OK(writer->Append(key, std::to_string(i), {}));
    }
    writer.reset();
    for (const auto *point : { notify, pull, ub, tcp }) {
        DS_ASSERT_OK(cluster_->SetInjectAction(WORKER, target, point, "call()"));
    }
    const auto failTwoWrites = std::to_string(fallbackCount) + "*return()";
    DS_ASSERT_OK(cluster_->SetInjectAction(WORKER, source, GATHER_WRITE_ERROR, failTwoWrites));
    VoluntaryScaleDownInject(source);
    ASSERT_NO_FATAL_FAILURE(WaitAllMembersJoinClusterTopology(1, 25));
    ExpectCount(notify, 1, target);
    ExpectCount(pull, 2, target);
    ExpectCount(ub, objectCount - fallbackCount, target);
    ExpectCount(tcp, fallbackCount, target);

    std::unique_ptr<KVClient> reader;
    ASSERT_NO_FATAL_FAILURE(NewClient(reader, "64", REQUEST_TIMEOUT_MS, target));
    for (size_t i = 0; i < keys.size(); ++i) {
        const auto value = "AB" + std::to_string(i);
        ASSERT_NO_FATAL_FAILURE(ExpectUbValue(*reader, keys[i], value));
        DS_ASSERT_OK(reader->Append(keys[i], "EF", {}));
        ASSERT_NO_FATAL_FAILURE(ExpectUbValue(*reader, keys[i], value + "EF"));
    }
}

TEST_F(KVClientAppendUbTopologyTest, LEVEL1_RemoteUbReadUsesSizeReportedByQag)
{
    const auto key = KeyOwnedBy(1);
    ASSERT_FALSE(key.empty());
    ConnectOptions opts;
    InitConnectOpt(0, opts);
    auto signature = std::make_shared<Signature>(opts.accessKey, opts.secretKey);
    client::WorkerRpcClient rpc(HostPort(opts.host, opts.port), signature);
    DS_ASSERT_OK(rpc.Init());
    client::TransportRequestContext context;
    {
        ScopedRequestContext scope;
        ApiDeadlineGuard deadline(REQUEST_TIMEOUT_MS);
        RegisterClientReqPb request;
        RegisterClientRspPb response;
        DS_ASSERT_OK(rpc.InvokeRegisterShmClient(request, response));
        ASSERT_FALSE(response.client_id().empty());
        context.clientId = response.client_id();
    }
    auto appendOnSource = [&](const char *suffix) {
        ScopedRequestContext scope;
        ApiDeadlineGuard deadline(REQUEST_TIMEOUT_MS);
        return PublishSuffix(rpc, context, key, suffix, AppendParam{});
    };
    DS_ASSERT_OK(appendOnSource("AB"));
    DS_ASSERT_OK(appendOnSource("CD"));

    std::unique_ptr<KVClient> reader;
    ASSERT_NO_FATAL_FAILURE(NewClient(reader, "2", REQUEST_TIMEOUT_MS, 1));
    DS_ASSERT_OK(cluster_->SetInjectAction(WORKER, 0, GET_REMOTE, "1*pause()"));
    std::string value;
    std::future<Status> read;
    Raii release([&] { (void)cluster_->ClearInjectAction(WORKER, 0, GET_REMOTE); });
    read = std::async(std::launch::async, [&] { return reader->Get(key, value); });
    DS_ASSERT_OK(AwaitCount(GET_REMOTE));
    DS_ASSERT_OK(appendOnSource("EF"));
    ExpectCount(GET_REMOTE, 1);
    DS_ASSERT_OK(cluster_->SetInjectAction(WORKER, 0, GET_REMOTE, "call()"));
    DS_ASSERT_OK(read.get());
    EXPECT_EQ(value, "ABCD");
    ExpectCount(GET_REMOTE, 0);
}

}  // namespace datasystem::st
#endif  // USE_URMA_MOCK
