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

#include <chrono>
#include <cstdint>
#include <cstdlib>
#include <future>
#include <memory>
#include <optional>
#include <string>
#include <thread>
#include <utility>
#include <vector>

#include "client/kv_cache/append_st_rpc.h"
#include "client/object_cache/oc_client_common.h"
#include "common_distributed_ext.h"
#include "datasystem/client/mmap_manager/host_memory_pin_manager.h"
#include "datasystem/client/object_cache/transport/data_plane/shm_connection.h"
#include "datasystem/client/object_cache/transport/data_plane/shm_transporter.h"
#include "datasystem/client/object_cache/transport/rpc/set_request_builder.h"
#include "datasystem/client/object_cache/transport/rpc/worker_rpc_client.h"
#include "datasystem/common/ak_sk/signature.h"
#include "datasystem/common/flags/flags.h"
#include "datasystem/common/inject/inject_point.h"
#include "datasystem/common/log/access_recorder.h"
#include "datasystem/common/rpc/api_deadline.h"
#include "datasystem/common/rpc/rpc_stub_cache_mgr.h"
#include "datasystem/common/util/raii.h"
#include "datasystem/common/util/request_context.h"
#include "datasystem/common/util/thread_pool.h"
#include "datasystem/kv_client.h"
#include "datasystem/worker/object_cache/worker_master_oc_api.h"

DS_DECLARE_bool(enable_urma);
DS_DECLARE_string(host_id_env_name);

namespace datasystem {
namespace st {
namespace {
constexpr uint32_t SOURCE_WORKER = 0;
constexpr uint32_t TARGET_WORKER = 1;
constexpr int RPC_TIMEOUT_MS = 30'000;
constexpr int WAIT_SEC = 25;
constexpr int TOPOLOGY_TEST_DURATION_SEC = 120;
constexpr char HOST_ID_ENV[] = "append_topology_st_host_id";
constexpr char WORKER_GET[] = "client.transport.worker_oc_get";
constexpr char CLIENT_QAG[] = "client.transport.query_and_get";
constexpr char PULL_REMOTE[] = "worker.before_GetObjectFromRemoteWorkerAndDump";
constexpr char UNCERTAIN_CREATE[] = "master.create_meta_failure";
constexpr char BEFORE_PUBLISH[] = "WorkerRpcClient.InvokeSet.beforeRpc";
constexpr char SKIP_WARMUP[] = "ObjectClientImpl.ClientWorkerWarmup.skip";

std::optional<std::string> ReadEnv(const char *name)
{
    if (const char *value = std::getenv(name)) {
        return std::string(value);
    }
    return std::nullopt;
}

void RestoreEnv(const char *name, const std::optional<std::string> &value)
{
    if (value.has_value()) {
        (void)setenv(name, value->c_str(), 1);
    } else {
        (void)unsetenv(name);
    }
}

}  // namespace

class AppendTopologyTest : public OCClientCommon, public CommonDistributedExt {
protected:
    int GetTestCaseTimeoutSecs() const override
    {
        return TOPOLOGY_TEST_DURATION_SEC;
    }

    void SetClusterSetupOptions(ExternalClusterOptions &opts) override
    {
        opts.numCoordinators = 1;
        opts.numWorkers = 2;
        opts.waitWorkerReady = true;
        opts.workerGflagParams = "-shared_memory_size_mb=128 -arena_per_tenant=1 -ipc_through_shared_memory=true"
                                 " -enable_urma=false -authorization_enable=false -node_timeout_s=5"
                                 " -node_dead_timeout_s=8 -host_id_env_name=" + std::string(HOST_ID_ENV);
    }

    void SetUp() override
    {
        savedHost_ = ReadEnv(HOST_ID_ENV);
        savedHostFlag_ = FLAGS_host_id_env_name;
        savedUbFlag_ = FLAGS_enable_urma;
        FLAGS_host_id_env_name = HOST_ID_ENV;
        FLAGS_enable_urma = false;
        hostEnvironmentChanged_ = true;
        ASSERT_EQ(setenv(HOST_ID_ENV, "append-topology-st", 1), 0);
        DS_ASSERT_OK(inject::Set(SKIP_WARMUP, "call()"));
        ASSERT_NO_FATAL_FAILURE(ExternalClusterTest::SetUp());
        ASSERT_NO_FATAL_FAILURE(WaitAllMembersJoinClusterTopology(2, WAIT_SEC));
        ASSERT_NO_FATAL_FAILURE(ObtainTokens());
        ASSERT_NO_FATAL_FAILURE(InitWorkersInfoMap({ SOURCE_WORKER, TARGET_WORKER }));
        DS_ASSERT_OK(cluster_->GetWorkerAddr(SOURCE_WORKER, workers_[SOURCE_WORKER]));
        DS_ASSERT_OK(cluster_->GetWorkerAddr(TARGET_WORKER, workers_[TARGET_WORKER]));
        ConnectOptions options;
        InitConnectOpt(SOURCE_WORKER, options);
        static const auto credentials = std::make_shared<Signature>(options.accessKey, options.secretKey);
        DS_ASSERT_OK(RpcStubCacheMgr::Instance().Init(100, HostPort(), credentials));
        pool_ = std::make_shared<ThreadPool>(1, 1, "AppendTopology");
    }

    void TearDown() override
    {
        pool_.reset();
        if (cluster_ != nullptr) {
            ExternalClusterTest::TearDown();
        }
        for (const char *point : { SKIP_WARMUP, WORKER_GET, CLIENT_QAG, BEFORE_PUBLISH }) {
            (void)inject::Clear(point);
        }
        if (hostEnvironmentChanged_) {
            FLAGS_host_id_env_name = savedHostFlag_;
            FLAGS_enable_urma = savedUbFlag_;
            RestoreEnv(HOST_ID_ENV, savedHost_);
        }
    }

    BaseCluster *GetCluster() override
    {
        return cluster_.get();
    }

    std::string FindKeyOwnedBy(uint32_t worker)
    {
        const auto prefix = ObjectKey();
        for (int i = 0; i < 1000; ++i) {
            const auto key = prefix + "-" + std::to_string(i);
            WorkerEntry entry;
            entry.index = -1;
            GetMetaLocationById(key, { SOURCE_WORKER, TARGET_WORKER }, entry);
            if (entry.index == static_cast<int>(worker)) {
                return key;
            }
        }
        return "";
    }

    void InitRouted(uint32_t worker, std::unique_ptr<KVClient> &client, int64_t timeoutMs = RPC_TIMEOUT_MS)
    {
        ConnectOptions options;
        InitConnectOpt(worker, options);
        options.enableLocalCache = false;
        options.requestTimeoutMs = timeoutMs;
        options.dataPlacementPolicy = DataPlacementPolicy::PREFERRED_META_OWNER;
        client = std::make_unique<KVClient>(options);
        DS_ASSERT_OK(client->Init());
    }

    struct ShmPeer {
        client::TransportRequestContext context;
        std::shared_ptr<client::WorkerRpcClient> rpc;
        std::unique_ptr<client::ShmConnection> connection;
        std::shared_ptr<client::ShmSession> session;
    };

    void InitPeer(uint32_t worker, ShmPeer &peer)
    {
        ConnectOptions options;
        InitConnectOpt(worker, options);
        ScopedRequestContext scope;
        ApiDeadlineGuard deadline(RPC_TIMEOUT_MS);
        auto signature = std::make_shared<Signature>(options.accessKey, options.secretKey);
        BrpcChannelConfig channelConfig;
        channelConfig.timeout_ms = RPC_TIMEOUT_MS;
        peer.rpc = std::make_shared<client::WorkerRpcClient>(workers_[worker], signature, channelConfig);
        DS_ASSERT_OK(peer.rpc->Init());
        peer.connection = std::make_unique<client::ShmConnection>(
            workers_[worker], peer.rpc, pool_, std::make_shared<client::HostMemoryPinManager>(), pool_);
        DS_ASSERT_OK(peer.connection->Acquire(peer.context, peer.session));
        peer.context.clientId = peer.session->ClientId();
    }

    Status ReserveAndUpload(const ShmPeer &peer, const std::string &key, const std::string &data,
                            const AppendParam &param, AppendReservation &reservation)
    {
        ScopedRequestContext scope;
        ApiDeadlineGuard deadline(RPC_TIMEOUT_MS);
        RETURN_IF_NOT_OK(ReserveSuffix(*peer.rpc, peer.context, key, data.size(), param, RPC_TIMEOUT_MS, reservation));
        return UploadSuffix(*peer.session, peer.context, data, reservation);
    }
    Status Publish(const ShmPeer &peer, const std::string &key, const std::string &data,
                   const AppendReservation &reservation, const AppendParam &param = {})
    {
        ScopedRequestContext scope;
        ApiDeadlineGuard deadline(RPC_TIMEOUT_MS);
        return PublishSuffix(*peer.rpc, peer.context, key, data, param, &reservation);
    }
    Status AppendSuffixes(const ShmPeer &source, const std::string &key, const std::vector<std::string> &suffixes)
    {
        for (const auto &suffix : suffixes) {
            AppendReservation reservation;
            RETURN_IF_NOT_OK(ReserveAndUpload(source, key, suffix, {}, reservation));
            RETURN_IF_NOT_OK(Publish(source, key, suffix, reservation));
        }
        return Status::OK();
    }

    Status ReadLocations(const ShmPeer &peer, const std::string &key, QueryAndGetRspPb &response)
    {
        ScopedRequestContext scope;
        ApiDeadlineGuard deadline(RPC_TIMEOUT_MS);
        QueryAndGetReqPb request;
        request.add_object_keys(key);
        request.mutable_data_request()->mutable_shm()->set_client_id(peer.context.clientId);
        std::vector<RpcMessage> payloads;
        return peer.rpc->InvokeQueryAndGet(request, response, payloads);
    }

    void WaitClientPoint(const char *point, uint64_t count)
    {
        DS_ASSERT_OK(cluster_->WaitForExpectedResult([&] {
            CHECK_FAIL_RETURN_STATUS(inject::GetExecuteCount(point) >= count, K_TRY_AGAIN, "Waiting for client RPC");
            return Status::OK();
        }, WAIT_SEC, K_OK));
    }

    Status AwaitWorkerPoint(uint32_t worker, const char *point)
    {
        return cluster_->WaitForExpectedResult([&] {
            uint64_t count = 0;
            RETURN_IF_NOT_OK(cluster_->GetInjectActionExecuteCount(WORKER, worker, point, count));
            return count == 0 ? Status(K_TRY_AGAIN, point) : Status::OK();
        }, WAIT_SEC, K_OK);
    }

    Status ReadDirectory(uint32_t owner, const std::string &key, ObjectMetaPb &meta)
    {
        ScopedRequestContext scope;
        GetRequestContext()->reqTimeoutDuration.Init(RPC_TIMEOUT_MS);
        worker::WorkerRemoteMasterOCApi api(workers_[owner], workers_[owner]);
        RETURN_IF_NOT_OK(api.Init());
        master::PureQueryMetaReqPb request;
        request.set_address(workers_[owner].ToString());
        request.add_object_keys(key);
        master::PureQueryMetaRspPb response;
        RETURN_IF_NOT_OK(api.PureQueryMeta(request, response));
        CHECK_FAIL_RETURN_STATUS(response.query_metas_size() == 1, K_NOT_FOUND, "Append directory missing");
        meta = response.query_metas(0).meta();
        return Status::OK();
    }

    Status CheckExactSize(const ShmPeer &peer, const std::string &key, uint64_t expected)
    {
        ScopedRequestContext scope;
        ApiDeadlineGuard deadline(RPC_TIMEOUT_MS);
        QuerySizeReqPb sizeRequest;
        sizeRequest.set_client_id(peer.context.clientId);
        sizeRequest.set_is_routed(true);
        sizeRequest.add_object_keys(key);
        QuerySizeRspPb sizeResponse;
        RETURN_IF_NOT_OK(peer.rpc->InvokeObjectRpc(RPC_TIMEOUT_MS, "QuerySize", sizeRequest, sizeResponse,
            [&](WorkerOCService_BrpcGenericStub &stub, const RpcOptions &options) {
                return stub.QuerySize(options, sizeRequest, sizeResponse);
            }));
        CHECK_FAIL_RETURN_STATUS(sizeResponse.sizes_size() == 1 && sizeResponse.sizes(0) == expected, K_INVALID,
                                 "QuerySize did not return the committed Append length");
        return Status::OK();
    }

    void ExpectMetaSize(const ShmPeer &peer, const std::string &key, uint64_t expected)
    {
        ScopedRequestContext scope;
        ApiDeadlineGuard deadline(RPC_TIMEOUT_MS);
        GetObjMetaInfoReqPb request;
        request.add_object_keys(key);
        GetObjMetaInfoRspPb response;
        DS_ASSERT_OK(peer.rpc->InvokeObjectRpc(RPC_TIMEOUT_MS, "GetObjMetaInfo", request, response,
            [&](WorkerOCService_BrpcGenericStub &stub, const RpcOptions &options) {
                return stub.GetObjMetaInfo(options, request, response);
            }));
        ASSERT_EQ(response.objs_meta_info_size(), 1);
        EXPECT_EQ(response.objs_meta_info(0).obj_size(), expected);
    }

    Status WriteOrdinaryOnWorker(const ShmPeer &peer, const std::string &key, const std::string &value)
    {
        ScopedRequestContext scope;
        ApiDeadlineGuard deadline(RPC_TIMEOUT_MS);
        client::TransportSetParam param;
        param.requestContext = peer.context;
        auto info = ObjectBufferInfo();
        info.objectKey = key;
        info.dataSize = value.size();
        info.objectMode = ModeInfo(ConsistencyType::CAUSAL, WriteMode::NONE_L2_CACHE);
        PublishReqPb request;
        RETURN_IF_NOT_OK(client::BuildSetRequest(info, param, request));
        const std::vector<MemView> payloads{ { reinterpret_cast<const uint8_t *>(value.data()), value.size() } };
        PublishRspPb response;
        uint32_t version = 0;
        return peer.rpc->InvokeSet(0, request, payloads, response, version);
    }

    void CheckMixedRemoteRead(const ShmPeer &source, const ShmPeer &owner, KVClient &reader,
                              const std::string &key, const std::string &value)
    {
        const auto getBefore = inject::GetExecuteCount(WORKER_GET);
        const auto ordinaryKey = FindKeyOwnedBy(TARGET_WORKER);
        const auto missingKey = FindKeyOwnedBy(TARGET_WORKER);
        ASSERT_FALSE(ordinaryKey.empty() || missingKey.empty());
        DS_ASSERT_OK(WriteOrdinaryOnWorker(source, ordinaryKey, "ordinary"));
        QueryAndGetRspPb ordinaryLocation;
        DS_ASSERT_OK(ReadLocations(owner, ordinaryKey, ordinaryLocation));
        ASSERT_EQ(ordinaryLocation.results_size(), 1);
        ASSERT_FALSE(ordinaryLocation.results(0).has_data_result());
        ASSERT_EQ(ordinaryLocation.results(0).location().object_locations_size(), 1);
        ASSERT_EQ(ordinaryLocation.results(0).location().object_locations(0), workers_[SOURCE_WORKER].ToString());
        std::vector<std::string> values;
        DS_ASSERT_OK(reader.Get({ ordinaryKey, missingKey, key }, values));
        EXPECT_EQ(values, (std::vector<std::string>{ "ordinary", "", value }));
        EXPECT_EQ(AccessTransportTracker::ToString(), "SHM");
        EXPECT_EQ(inject::GetExecuteCount(WORKER_GET), getBefore + 1);
    }

    void CheckFirstPublishConflict(bool ambiguous)
    {
        constexpr char create[] = "worker.Create.begin";
        ShmPeer source;
        ASSERT_NO_FATAL_FAILURE(InitPeer(SOURCE_WORKER, source));
        std::unique_ptr<KVClient> contender;
        ASSERT_NO_FATAL_FAILURE(InitRouted(TARGET_WORKER, contender));
        const auto key = FindKeyOwnedBy(TARGET_WORKER);
        ASSERT_FALSE(key.empty());
        AppendReservation first;
        DS_ASSERT_OK(ReserveAndUpload(source, key, "A", AppendParam{}, first));

        std::future<Status> second;
        DS_ASSERT_OK(inject::Set(BEFORE_PUBLISH, "1*pause()"));
        Raii clear([&] {
            (void)inject::Clear(BEFORE_PUBLISH);
            (void)cluster_->ClearInjectAction(WORKER, TARGET_WORKER, UNCERTAIN_CREATE);
            (void)cluster_->ClearInjectAction(WORKER, TARGET_WORKER, create);
            (void)cluster_->ClearInjectAction(WORKER, SOURCE_WORKER, create);
        });
        DS_ASSERT_OK(cluster_->SetInjectAction(WORKER, TARGET_WORKER, create, "call()"));
        DS_ASSERT_OK(cluster_->SetInjectAction(WORKER, SOURCE_WORKER, create, "call()"));
        second = std::async(std::launch::async, [&] { return contender->Append(key, "B", AppendParam{}); });
        ASSERT_NO_FATAL_FAILURE(WaitClientPoint(BEFORE_PUBLISH, 1));
        DS_ASSERT_OK(AwaitWorkerPoint(TARGET_WORKER, create));
        DS_ASSERT_OK(Publish(source, key, "A", first));
        if (ambiguous) {
            DS_ASSERT_OK(cluster_->SetInjectAction(WORKER, TARGET_WORKER, UNCERTAIN_CREATE,
                                                  "1*return(K_RPC_PEER_DEAD)"));
        }
        DS_ASSERT_OK(inject::Clear(BEFORE_PUBLISH));

        const auto status = second.get();
        if (ambiguous) {
            DS_ASSERT_OK(AwaitWorkerPoint(TARGET_WORKER, UNCERTAIN_CREATE));
            EXPECT_TRUE(status.IsError()) << status.ToString();
        } else {
            DS_ASSERT_OK(status);
        }
        uint64_t redirectedCreates = 0;
        DS_ASSERT_OK(cluster_->GetInjectActionExecuteCount(WORKER, SOURCE_WORKER, create, redirectedCreates));
        EXPECT_EQ(redirectedCreates, ambiguous ? 0U : 1U);
        ObjectMetaPb meta;
        DS_ASSERT_OK(ReadDirectory(TARGET_WORKER, key, meta));
        EXPECT_EQ(meta.primary_address(), workers_[SOURCE_WORKER].ToString());
        std::string value;
        DS_ASSERT_OK(contender->Get(key, value));
        EXPECT_EQ(value, ambiguous ? "A" : "AB");
    }

    HostPort workers_[2];
    std::shared_ptr<ThreadPool> pool_;
    std::optional<std::string> savedHost_;
    std::string savedHostFlag_;
    bool savedUbFlag_ = false;
    bool hostEnvironmentChanged_ = false;
};

class AppendSyncDeleteTest : public AppendTopologyTest {
protected:
    void SetClusterSetupOptions(ExternalClusterOptions &opts) override
    {
        AppendTopologyTest::SetClusterSetupOptions(opts);
        opts.workerGflagParams += " -async_delete=false";
    }

    Status DeleteOn(const ShmPeer &peer, const std::string &key)
    {
        constexpr int deleteTimeoutMs = 10'000;
        ScopedRequestContext scope;
        ApiDeadlineGuard deadline(deleteTimeoutMs);
        DeleteAllCopyReqPb request;
        request.set_client_id(peer.context.clientId);
        request.set_is_routed(true);
        request.add_object_keys(key);
        DeleteAllCopyRspPb response;
        RETURN_IF_NOT_OK(peer.rpc->InvokeObjectRpc(
            deleteTimeoutMs, "DeleteAllCopy", request, response,
            [&](WorkerOCService_BrpcGenericStub &stub, const RpcOptions &options) {
                return stub.DeleteAllCopy(options, request, response);
            }));
        Status result(static_cast<StatusCode>(response.last_rc().error_code()), response.last_rc().error_msg());
        RETURN_IF_NOT_OK(result);
        CHECK_FAIL_RETURN_STATUS(response.fail_object_keys().empty(), K_RUNTIME_ERROR, "Del reported a failed key");
        return Status::OK();
    }

    void CheckDeleteWithPendingWrite(uint32_t ingress)
    {
        ShmPeer source;
        ShmPeer target;
        ASSERT_NO_FATAL_FAILURE(InitPeer(SOURCE_WORKER, source));
        ASSERT_NO_FATAL_FAILURE(InitPeer(TARGET_WORKER, target));
        std::unique_ptr<KVClient> reader;
        ASSERT_NO_FATAL_FAILURE(InitRouted(TARGET_WORKER, reader));
        const auto key = FindKeyOwnedBy(TARGET_WORKER);
        ASSERT_FALSE(key.empty());

        constexpr uint32_t capacityBytes = 64;
        AppendParam param;
        param.initialCapacityBytes = capacityBytes;
        AppendReservation seed;
        DS_ASSERT_OK(ReserveAndUpload(source, key, "old", param, seed));
        DS_ASSERT_OK(Publish(source, key, "old", seed, param));
        ObjectMetaPb meta;
        DS_ASSERT_OK(ReadDirectory(TARGET_WORKER, key, meta));
        ASSERT_EQ(meta.primary_address(), workers_[SOURCE_WORKER].ToString());

        const std::string late = "late";
        AppendReservation pending;
        ObjectBufferInfo mapped;
        const auto pendingDeadline = std::chrono::steady_clock::now() + std::chrono::milliseconds(RPC_TIMEOUT_MS);
        {
            ScopedRequestContext scope;
            ApiDeadlineGuard deadline(RPC_TIMEOUT_MS);
            DS_ASSERT_OK(ReserveSuffix(*source.rpc, source.context, key, late.size(), param, RPC_TIMEOUT_MS, pending));
            auto mapping = pending.block;
            mapping.set_shm_id(pending.referenceId);
            DS_ASSERT_OK(source.session->MmapWriteRegion(
                mapping, source.context, pending.block.append_offset() + late.size(), mapped));
        }
        DS_ASSERT_OK(DeleteOn(ingress == SOURCE_WORKER ? source : target, key));
        ASSERT_LT(std::chrono::steady_clock::now(), pendingDeadline);
        ASSERT_EQ(ReadDirectory(TARGET_WORKER, key, meta).GetCode(), K_NOT_FOUND);

        const std::string replacement = "new-value-after-delete";
        AppendReservation recreated;
        DS_ASSERT_OK(ReserveAndUpload(source, key, replacement, param, recreated));
        DS_ASSERT_OK(Publish(source, key, replacement, recreated, param));
        ASSERT_NE(recreated.block.shm_id(), pending.block.shm_id());
        DS_ASSERT_OK(HugeMemoryCopy(mapped.pointer + mapped.metadataSize + pending.block.append_offset(), late.size(),
                                    reinterpret_cast<const uint8_t *>(late.data()), late.size()));
        EXPECT_EQ(Publish(source, key, late, pending, param).GetCode(), K_NOT_FOUND);
        std::string value;
        DS_ASSERT_OK(reader->Get(key, value));
        EXPECT_EQ(value, replacement);
    }
};

TEST_F(AppendSyncDeleteTest, LEVEL1_SyncDelAtDataWorkerWithPendingShmWrite)
{
    ASSERT_NO_FATAL_FAILURE(CheckDeleteWithPendingWrite(SOURCE_WORKER));
}

TEST_F(AppendSyncDeleteTest, LEVEL1_SyncDelAtNonDataWorkerWithPendingShmWrite)
{
    ASSERT_NO_FATAL_FAILURE(CheckDeleteWithPendingWrite(TARGET_WORKER));
}

TEST_F(AppendSyncDeleteTest, LEVEL1_ClaimedOldPublishCannotRefreshRecreatedAppendTtl)
{
    constexpr char firstMetaRegistered[] = "MasterOCServiceImpl.CreateMeta.idempotence";
    constexpr char beforeCreateMeta[] = "WorkerMasterOCApi.CreateMeta.timeoutMs";
    constexpr uint32_t oldTtlSeconds = 60;
    ShmPeer firstWriter;
    ShmPeer secondWriter;
    ASSERT_NO_FATAL_FAILURE(InitPeer(SOURCE_WORKER, firstWriter));
    ASSERT_NO_FATAL_FAILURE(InitPeer(SOURCE_WORKER, secondWriter));
    const auto key = FindKeyOwnedBy(TARGET_WORKER);
    ASSERT_FALSE(key.empty());
    AppendReservation first;
    AppendReservation delayed;
    AppendParam refresh;
    refresh.isUpdateTtl = true;
    refresh.ttlSecond = oldTtlSeconds;
    DS_ASSERT_OK(ReserveAndUpload(firstWriter, key, "A", {}, first));
    DS_ASSERT_OK(ReserveAndUpload(secondWriter, key, "B", refresh, delayed));

    std::future<Status> firstPublish;
    std::future<Status> delayedPublish;
    Raii release([&] {
        (void)cluster_->ClearInjectAction(WORKER, TARGET_WORKER, firstMetaRegistered);
        (void)cluster_->ClearInjectAction(WORKER, SOURCE_WORKER, beforeCreateMeta);
    });
    DS_ASSERT_OK(cluster_->SetInjectAction(WORKER, TARGET_WORKER, firstMetaRegistered, "1*pause()"));
    firstPublish = std::async(std::launch::async, [&] { return Publish(firstWriter, key, "A", first); });
    DS_ASSERT_OK(AwaitWorkerPoint(TARGET_WORKER, firstMetaRegistered));
    DS_ASSERT_OK(cluster_->SetInjectAction(WORKER, SOURCE_WORKER, beforeCreateMeta, "1*pause()"));
    delayedPublish = std::async(std::launch::async, [&] { return Publish(secondWriter, key, "B", delayed, refresh); });
    DS_ASSERT_OK(AwaitWorkerPoint(SOURCE_WORKER, beforeCreateMeta));
    DS_ASSERT_OK(cluster_->ClearInjectAction(WORKER, TARGET_WORKER, firstMetaRegistered));
    DS_ASSERT_OK(firstPublish.get());

    DS_ASSERT_OK(DeleteOn(firstWriter, key));
    DS_ASSERT_OK(AppendSuffixes(firstWriter, key, { "replacement" }));
    ObjectMetaPb meta;
    DS_ASSERT_OK(ReadDirectory(TARGET_WORKER, key, meta));
    ASSERT_EQ(meta.ttl_second(), 0U);
    const auto replacementVersion = meta.version();
    DS_ASSERT_OK(cluster_->ClearInjectAction(WORKER, SOURCE_WORKER, beforeCreateMeta));
    EXPECT_EQ(delayedPublish.get().GetCode(), K_NOT_FOUND);
    DS_ASSERT_OK(ReadDirectory(TARGET_WORKER, key, meta));
    EXPECT_EQ(meta.version(), replacementVersion);
    EXPECT_EQ(meta.ttl_second(), 0U);
}

TEST_F(AppendTopologyTest, ShmGetRelocatesAppendAfterDirectoryLookup)
{
    const auto key = FindKeyOwnedBy(TARGET_WORKER);
    ASSERT_FALSE(key.empty());
    ShmPeer source;
    ASSERT_NO_FATAL_FAILURE(InitPeer(SOURCE_WORKER, source));
    AppendReservation reservation;
    DS_ASSERT_OK(ReserveAndUpload(source, key, "AB", AppendParam{}, reservation));
    DS_ASSERT_OK(Publish(source, key, "AB", reservation));

    ShmPeer parent;
    ASSERT_NO_FATAL_FAILURE(InitPeer(TARGET_WORKER, parent));
    ShmPeer peer;
    peer.context.clientId = parent.context.clientId;
    ASSERT_NO_FATAL_FAILURE(InitPeer(TARGET_WORKER, peer));
    ScopedRequestContext scope;
    ApiDeadlineGuard deadline(RPC_TIMEOUT_MS);
    GetReqPb request;
    request.set_client_id(peer.context.clientId);
    request.set_request_timeout(RPC_TIMEOUT_MS);
    request.set_return_object_index(true);
    request.add_object_keys(key);
    request.add_object_keys(NewObjectKey());
    DS_ASSERT_OK(cluster_->SetInjectAction(WORKER, TARGET_WORKER, PULL_REMOTE, "call()"));

    GetRspPb response;
    std::vector<RpcMessage> payloads;
    DS_ASSERT_OK(peer.rpc->InvokeClientGet(request, response, payloads));
    ASSERT_EQ(response.objects_size(), 2);
    EXPECT_NE(response.last_rc().error_code(), K_NO_AVAILABLE_WORKER);
    EXPECT_EQ(response.objects(0).error().error_code(), K_NO_AVAILABLE_WORKER);
    EXPECT_FALSE(response.objects(1).has_error());
    EXPECT_EQ(response.objects(0).store_fd(), -1);
    EXPECT_TRUE(payloads.empty());
    uint64_t pulls = 0;
    DS_ASSERT_OK(cluster_->GetInjectActionExecuteCount(WORKER, TARGET_WORKER, PULL_REMOTE, pulls));
    EXPECT_EQ(pulls, 0u);
}

TEST_F(AppendTopologyTest, LEVEL1_RemoteShmGetUsesTheLocatedDataWorker)
{
    const auto key = FindKeyOwnedBy(TARGET_WORKER);
    ASSERT_FALSE(key.empty());
    ShmPeer source;
    ShmPeer owner;
    ASSERT_NO_FATAL_FAILURE(InitPeer(SOURCE_WORKER, source));
    ASSERT_NO_FATAL_FAILURE(InitPeer(TARGET_WORKER, owner));
    const std::string first("aa\0", 3);
    const std::string second("b\0b", 3);
    const auto value = first + second;
    DS_ASSERT_OK(AppendSuffixes(source, key, { first, second }));

    QueryAndGetRspPb location;
    DS_ASSERT_OK(ReadLocations(owner, key, location));
    ASSERT_EQ(location.results_size(), 1);

    ASSERT_FALSE(location.results(0).has_data_result());
    ASSERT_EQ(location.results(0).location().object_locations_size(), 1);
    EXPECT_EQ(location.results(0).location().object_locations(0), workers_[SOURCE_WORKER].ToString());

    std::unique_ptr<KVClient> reader;
    ASSERT_NO_FATAL_FAILURE(InitRouted(TARGET_WORKER, reader));
    DS_ASSERT_OK(inject::Set(CLIENT_QAG, "call()"));
    DS_ASSERT_OK(inject::Set(WORKER_GET, "call()"));
    DS_ASSERT_OK(cluster_->SetInjectAction(WORKER, SOURCE_WORKER, PULL_REMOTE, "call()"));
    const auto qagBefore = inject::GetExecuteCount(CLIENT_QAG);
    const auto getBefore = inject::GetExecuteCount(WORKER_GET);
    uint64_t pullBefore = 0;
    DS_ASSERT_OK(cluster_->GetInjectActionExecuteCount(WORKER, SOURCE_WORKER, PULL_REMOTE, pullBefore));
    std::string got;
    DS_ASSERT_OK(reader->Get(key, got));
    EXPECT_EQ(AccessTransportTracker::ToString(), "SHM");
    EXPECT_EQ(got, value);
    EXPECT_EQ(inject::GetExecuteCount(CLIENT_QAG), qagBefore + 1);
    EXPECT_EQ(inject::GetExecuteCount(WORKER_GET), getBefore + 1);
    std::vector<uint64_t> sizes;
    DS_ASSERT_OK(reader->QuerySize({ key }, sizes));
    EXPECT_EQ(sizes, (std::vector<uint64_t>{ value.size() }));
    DS_ASSERT_OK(CheckExactSize(source, key, value.size()));
    DS_ASSERT_OK(CheckExactSize(owner, key, value.size()));

    ASSERT_NO_FATAL_FAILURE(CheckMixedRemoteRead(source, owner, *reader, key, value));
    uint64_t pullAfter = 0;
    DS_ASSERT_OK(cluster_->GetInjectActionExecuteCount(WORKER, SOURCE_WORKER, PULL_REMOTE, pullAfter));
    EXPECT_EQ(pullAfter, pullBefore);
}

TEST_F(AppendTopologyTest, LEVEL1_RemoteTcpAndShmQagReturnThePublishedSize)
{
    ShmPeer source;
    ShmPeer owner;
    ASSERT_NO_FATAL_FAILURE(InitPeer(SOURCE_WORKER, source));
    ASSERT_NO_FATAL_FAILURE(InitPeer(TARGET_WORKER, owner));
    const auto key = FindKeyOwnedBy(TARGET_WORKER);
    ASSERT_FALSE(key.empty());
    DS_ASSERT_OK(AppendSuffixes(source, key, { "AB", "CD" }));
    ObjectMetaPb directory;
    DS_ASSERT_OK(ReadDirectory(TARGET_WORKER, key, directory));
    ASSERT_EQ(directory.data_size(), 2u);
    for (bool shm : { false, true }) {
        SCOPED_TRACE(shm);
        ScopedRequestContext scope;
        ApiDeadlineGuard deadline(RPC_TIMEOUT_MS);
        QueryAndGetReqPb request;
        request.add_object_keys(key);
        if (shm) {
            request.mutable_data_request()->mutable_shm()->set_client_id(owner.context.clientId);
        } else {
            request.mutable_data_request()->mutable_tcp();
        }
        QueryAndGetRspPb response;
        std::vector<RpcMessage> payloads;
        DS_ASSERT_OK(owner.rpc->InvokeQueryAndGet(request, response, payloads));
        ASSERT_EQ(response.results_size(), 1);
        const auto &item = response.results(0);
        ASSERT_FALSE(item.has_data_result());
        ASSERT_EQ(item.location().object_locations_size(), 1);
        EXPECT_EQ(item.location().object_locations(0), workers_[SOURCE_WORKER].ToString());
        EXPECT_EQ(item.location().object_size(), 4u);
        EXPECT_TRUE(payloads.empty());
    }
}

TEST_F(AppendTopologyTest, LEVEL1_GetObjMetaInfoReportsDirectorySizeOnBothWorkers)
{
    ShmPeer source;
    ShmPeer owner;
    ASSERT_NO_FATAL_FAILURE(InitPeer(SOURCE_WORKER, source));
    ASSERT_NO_FATAL_FAILURE(InitPeer(TARGET_WORKER, owner));
    const auto key = FindKeyOwnedBy(TARGET_WORKER);
    ASSERT_FALSE(key.empty());
    const std::string first = "AB";
    const std::string second = "CD";
    DS_ASSERT_OK(AppendSuffixes(source, key, { first, second }));

    ObjectMetaPb directory;
    DS_ASSERT_OK(ReadDirectory(TARGET_WORKER, key, directory));
    ASSERT_EQ(directory.primary_address(), workers_[SOURCE_WORKER].ToString());
    ASSERT_EQ(directory.data_size(), first.size());
    const auto total = first.size() + second.size();
    for (const auto *peer : { &source, &owner }) {
        SCOPED_TRACE(peer->context.clientId);
        DS_ASSERT_OK(CheckExactSize(*peer, key, total));
        // GetObjMetaInfo reports the directory length even when this Worker holds the Append primary.
        ASSERT_NO_FATAL_FAILURE(ExpectMetaSize(*peer, key, directory.data_size()));
    }
}

TEST_F(AppendTopologyTest, LEVEL1_CrossWorkerFirstPublishRedirectsUncommittedSuffix)
{
    ASSERT_NO_FATAL_FAILURE(CheckFirstPublishConflict(false));
}

TEST_F(AppendTopologyTest, LEVEL1_AmbiguousFirstPublishOnContendingWorkerDoesNotReplay)
{
    ASSERT_NO_FATAL_FAILURE(CheckFirstPublishConflict(true));
}

TEST_F(AppendTopologyTest, LEVEL1_DirectoryRejectsConflictingSetAndAppendAcrossWorkers)
{
    ShmPeer appendWorker;
    ShmPeer setWorker;
    ASSERT_NO_FATAL_FAILURE(InitPeer(SOURCE_WORKER, appendWorker));
    ASSERT_NO_FATAL_FAILURE(InitPeer(TARGET_WORKER, setWorker));
    std::unique_ptr<KVClient> client;
    ASSERT_NO_FATAL_FAILURE(InitRouted(TARGET_WORKER, client));
    for (bool appendWins : { false, true }) {
        SCOPED_TRACE(appendWins);
        const auto key = FindKeyOwnedBy(TARGET_WORKER);
        ASSERT_FALSE(key.empty());
        AppendReservation reservation;
        DS_ASSERT_OK(ReserveAndUpload(appendWorker, key, "appended", AppendParam{}, reservation));
        if (appendWins) {
            DS_ASSERT_OK(Publish(appendWorker, key, "appended", reservation));
            EXPECT_EQ(WriteOrdinaryOnWorker(setWorker, key, "set").GetCode(), K_INVALID);
        } else {
            DS_ASSERT_OK(WriteOrdinaryOnWorker(setWorker, key, "set"));
            EXPECT_EQ(Publish(appendWorker, key, "appended", reservation).GetCode(), K_INVALID);
        }
        ObjectMetaPb meta;
        DS_ASSERT_OK(ReadDirectory(TARGET_WORKER, key, meta));
        EXPECT_EQ(meta.is_append(), appendWins);
        EXPECT_EQ(meta.primary_address(), workers_[appendWins ? SOURCE_WORKER : TARGET_WORKER].ToString());
        std::string value;
        DS_ASSERT_OK(client->Get(key, value));
        EXPECT_EQ(value, appendWins ? "appended" : "set");
    }
}

}  // namespace st
}  // namespace datasystem
