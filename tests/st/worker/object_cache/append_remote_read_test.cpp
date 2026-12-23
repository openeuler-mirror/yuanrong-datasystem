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
#include <functional>
#include <future>
#include <map>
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
#include "datasystem/common/util/hash_algorithm.h"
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
constexpr int ADDED_WORKER = 2;
constexpr char RING_REFRESH[] = "HashRingRefresher.RefreshLoop.afterDeadlineRead";
constexpr int RPC_TIMEOUT_MS = 30'000;
constexpr int WAIT_SEC = 25;
constexpr int TOPOLOGY_TEST_DURATION_SEC = 120;
constexpr char HOST_ID_ENV[] = "append_topology_st_host_id";
constexpr char WORKER_GET[] = "client.transport.worker_oc_get";
constexpr char CLIENT_QAG[] = "client.transport.query_and_get";
constexpr char PULL_REMOTE[] = "worker.before_GetObjectFromRemoteWorkerAndDump";
constexpr char UNCERTAIN_CREATE[] = "master.create_meta_failure";
constexpr char CREATE_BEGIN[] = "worker.Create.begin";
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
        ASSERT_FALSE(hashTokens_.empty());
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

    static const std::string &OwnerForHash(const std::map<uint32_t, std::string> &tokens, uint32_t hash)
    {
        auto it = tokens.lower_bound(hash);
        return (it == tokens.end() ? tokens.begin() : it)->second;
    }

    std::string FindKeyOwnedBy(uint32_t worker)
    {
        const auto prefix = ObjectKey();
        const auto address = workers_[worker].ToString();
        for (int i = 0; i < 1000; ++i) {
            const auto key = prefix + "-" + std::to_string(i);
            if (OwnerForHash(hashTokens_, MurmurHash3_32(key)) == address) {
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

    static Status ArmClientPause(const char *point, std::future<void> &entered)
    {
        auto signal = std::make_shared<std::promise<void>>();
        entered = signal->get_future();
        RETURN_IF_NOT_OK(inject::Set(point, "1*pause()"));
        return inject::SetPauseEnteredHook(point, [signal] { signal->set_value(); });
    }

    void CheckWorkerCount(uint32_t worker, const char *point, uint64_t expected)
    {
        uint64_t count = 0;
        DS_ASSERT_OK(cluster_->GetInjectActionExecuteCount(WORKER, worker, point, count));
        ASSERT_EQ(count, expected) << "worker=" << worker << ", point=" << point;
    }

    Status AwaitWorkerPoint(uint32_t worker, const char *point, uint64_t expected = 1)
    {
        return cluster_->WaitForExpectedResult([&] {
            uint64_t count = 0;
            RETURN_IF_NOT_OK(cluster_->GetInjectActionExecuteCount(WORKER, worker, point, count));
            return count < expected ? Status(K_TRY_AGAIN, point) : Status::OK();
        }, WAIT_SEC, K_OK);
    }

    Status ReadDirectory(uint32_t owner, const std::string &key, ObjectMetaPb &meta)
    {
        ScopedRequestContext scope;
        GetRequestContext()->reqTimeoutDuration.Init(RPC_TIMEOUT_MS);
        HostPort address;
        RETURN_IF_NOT_OK(cluster_->GetWorkerAddr(owner, address));
        worker::WorkerRemoteMasterOCApi api(address, address);
        RETURN_IF_NOT_OK(api.Init());
        master::PureQueryMetaReqPb request;
        request.set_address(address.ToString());
        request.add_object_keys(key);
        master::PureQueryMetaRspPb response;
        RETURN_IF_NOT_OK(api.PureQueryMeta(request, response));
        CHECK_FAIL_RETURN_STATUS(response.query_metas_size() == 1, K_NOT_FOUND, "Append directory missing");
        meta = response.query_metas(0).meta();
        return Status::OK();
    }

    void PrepareAppendForRecovery(const ShmPeer &source, uint32_t initialTtl, uint32_t updatedTtl,
                                  ObjectMetaPb &original)
    {
        const auto key = FindKeyOwnedBy(TARGET_WORKER);
        ASSERT_FALSE(key.empty());
        AppendParam param;
        param.ttlSecond = initialTtl;
        AppendReservation first;
        DS_ASSERT_OK(ReserveAndUpload(source, key, "AB", param, first));
        DS_ASSERT_OK(Publish(source, key, "AB", first, param));
        DS_ASSERT_OK(ReadDirectory(TARGET_WORKER, key, original));
        ASSERT_TRUE(original.is_append());
        ASSERT_NE(original.version(), 0u);
        ASSERT_EQ(original.primary_address(), workers_[SOURCE_WORKER].ToString());
        ASSERT_EQ(original.ttl_second(), initialTtl);

        AppendReservation second;
        param.isUpdateTtl = updatedTtl != initialTtl;
        param.ttlSecond = updatedTtl;
        DS_ASSERT_OK(ReserveAndUpload(source, key, "CD", param, second));
        DS_ASSERT_OK(Publish(source, key, "CD", second, param));
        if (param.isUpdateTtl) {
            ObjectMetaPb refreshed;
            DS_ASSERT_OK(ReadDirectory(TARGET_WORKER, key, refreshed));
            ASSERT_EQ(refreshed.version(), original.version());
            if (updatedTtl == 0) {
                ASSERT_EQ(refreshed.ttl_second(), 0U);
            } else {
                ASSERT_GE(refreshed.ttl_second(), updatedTtl);
            }
            original.set_ttl_second(updatedTtl);
        }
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

    void AddThirdWorker()
    {
        workers_[ADDED_WORKER] = HostPort("127.0.0.1", GetFreePort());
        DS_ASSERT_OK(cluster_->AddNode(workers_[ADDED_WORKER].ToString()));
        DS_ASSERT_OK(cluster_->WaitNodeReady(WORKER, ADDED_WORKER, WAIT_SEC));
        ASSERT_NO_FATAL_FAILURE(WaitAllMembersJoinClusterTopology(3, WAIT_SEC));
        ASSERT_NO_FATAL_FAILURE(ObtainTokens());
        ASSERT_FALSE(hashTokens_.empty());
        ASSERT_NO_FATAL_FAILURE(InitWorkersInfoMap({ SOURCE_WORKER, TARGET_WORKER, ADDED_WORKER }));
    }

    void InitBeforeScaleOut(std::unique_ptr<KVClient> &client)
    {
        std::future<void> paused;
        DS_ASSERT_OK(ArmClientPause(RING_REFRESH, paused));
        ASSERT_NO_FATAL_FAILURE(InitRouted(TARGET_WORKER, client));
        ASSERT_EQ(paused.wait_for(std::chrono::seconds(WAIT_SEC)), std::future_status::ready);
        ASSERT_NO_FATAL_FAILURE(AddThirdWorker());
    }

    void PrepareLeavingKey(std::unique_ptr<KVClient> &contender, std::string &key)
    {
        const auto initialTokens = hashTokens_;
        ASSERT_NO_FATAL_FAILURE(InitBeforeScaleOut(contender));
        const auto initialOwner = workers_[TARGET_WORKER].ToString();
        const auto expandedOwner = workers_[ADDED_WORKER].ToString();
        constexpr size_t searchLimit = 100'000;
        for (size_t i = 0; i < searchLimit; ++i) {
            const auto candidate = "append-scale-in-" + std::to_string(i);
            const auto hash = MurmurHash3_32(candidate);
            if (OwnerForHash(initialTokens, hash) == initialOwner && OwnerForHash(hashTokens_, hash) == expandedOwner) {
                key = candidate;
                return;
            }
        }
        FAIL() << "No key moved from " << initialOwner << " to " << expandedOwner;
    }

    Status WaitForLeaving(const ShmPeer &source, const ShmPeer &target, const std::string &leaving)
    {
        return cluster_->WaitForExpectedResult([&] {
            for (const auto *peer : { &source, &target }) {
                GetHashRingRspPb ring;
                RETURN_IF_NOT_OK(peer->rpc->InvokeGetHashRing(0, ring));
                const auto &members = ring.hash_ring().members();
                auto it = members.find(leaving);
                CHECK_FAIL_RETURN_STATUS(it != members.end() && it->second.state() == MembershipPb::LEAVING,
                                         K_TRY_AGAIN, "Waiting for both Workers to observe LEAVING");
            }
            return Status::OK();
        }, WAIT_SEC, K_OK);
    }

    void CheckRedirectToSource(const Status &rc)
    {
        ASSERT_EQ(rc.GetCode(), K_SCALE_DOWN) << rc.ToString();
        WorkerRedirectPb redirect;
        ASSERT_TRUE(rc.HasExtra() && redirect.ParseFromString(rc.GetExtra()));
        ASSERT_TRUE(redirect.request_not_executed());
        ASSERT_EQ(redirect.candidate_addresses_size(), 1);
        ASSERT_EQ(redirect.candidate_addresses(0), workers_[SOURCE_WORKER].ToString());
    }

    void CheckFirstPublishConflict(bool ambiguous)
    {
        std::unique_ptr<KVClient> contender;
        ASSERT_NO_FATAL_FAILURE(InitRouted(TARGET_WORKER, contender));
        const auto key = FindKeyOwnedBy(TARGET_WORKER);
        ASSERT_FALSE(key.empty());
        ShmPeer source;
        ASSERT_NO_FATAL_FAILURE(InitPeer(SOURCE_WORKER, source));
        ASSERT_NO_FATAL_FAILURE(RunFirstPublishConflict(source, *contender, key, ambiguous));
        std::string value;
        DS_ASSERT_OK(contender->Get(key, value));
        EXPECT_EQ(value, ambiguous ? "A" : "AB");
    }

    void RunFirstPublishConflict(const ShmPeer &source, KVClient &contender, const std::string &key,
                                 bool ambiguous, const std::function<void()> &beforeResume = {})
    {
        AppendReservation first;
        DS_ASSERT_OK(ReserveAndUpload(source, key, "A", AppendParam{}, first));

        std::future<Status> second;
        std::future<void> paused;
        Raii clear([&] {
            (void)inject::Clear(BEFORE_PUBLISH);
            (void)cluster_->ClearInjectAction(WORKER, TARGET_WORKER, UNCERTAIN_CREATE);
            (void)cluster_->ClearInjectAction(WORKER, TARGET_WORKER, CREATE_BEGIN);
            (void)cluster_->ClearInjectAction(WORKER, SOURCE_WORKER, CREATE_BEGIN);
        });
        DS_ASSERT_OK(ArmClientPause(BEFORE_PUBLISH, paused));
        DS_ASSERT_OK(cluster_->SetInjectAction(WORKER, TARGET_WORKER, CREATE_BEGIN, "call()"));
        DS_ASSERT_OK(cluster_->SetInjectAction(WORKER, SOURCE_WORKER, CREATE_BEGIN, "call()"));
        second = std::async(std::launch::async, [&] { return contender.Append(key, "B", AppendParam{}); });
        ASSERT_EQ(paused.wait_for(std::chrono::seconds(WAIT_SEC)), std::future_status::ready);
        DS_ASSERT_OK(AwaitWorkerPoint(TARGET_WORKER, CREATE_BEGIN));
        DS_ASSERT_OK(Publish(source, key, "A", first));
        if (beforeResume) {
            ASSERT_NO_FATAL_FAILURE(beforeResume());
        }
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
        ASSERT_NO_FATAL_FAILURE(CheckWorkerCount(SOURCE_WORKER, CREATE_BEGIN, ambiguous ? 0U : 1U));
        ObjectMetaPb meta;
        DS_ASSERT_OK(ReadDirectory(TARGET_WORKER, key, meta));
        EXPECT_EQ(meta.primary_address(), workers_[SOURCE_WORKER].ToString());
    }

    void PrepareAppendBatch(const std::string &key, const std::string &second)
    {
        ShmPeer source;
        ASSERT_NO_FATAL_FAILURE(InitPeer(SOURCE_WORKER, source));
        AppendParam param;
        param.initialCapacityBytes = 8;
        param.maxTotalSizeBytes = 8;
        param.ttlSecond = 60;
        param.isUpdateTtl = true;
        AppendReservation first;
        AppendReservation gap;
        AppendReservation earlier;
        AppendReservation later;
        DS_ASSERT_OK(ReserveAndUpload(source, key, "AB", param, first));
        DS_ASSERT_OK(Publish(source, key, "AB", first, param));
        {
            ScopedRequestContext scope;
            ApiDeadlineGuard deadline(RPC_TIMEOUT_MS);
            constexpr int gapTimeoutMs = 500;
            DS_ASSERT_OK(ReserveSuffix(*source.rpc, source.context, key, 2, param, gapTimeoutMs, gap));
        }
        DS_ASSERT_OK(ReserveAndUpload(source, key, "CD", param, earlier));
        DS_ASSERT_OK(ReserveAndUpload(source, key, "EF", param, later));
        DS_ASSERT_OK(Publish(source, key, "EF", later, param));
        DS_ASSERT_OK(Publish(source, key, "CD", earlier, param));
        DS_ASSERT_OK(AppendSuffixes(source, second, { "1", "234" }));
        source.connection->Teardown();
    }

    void CheckCompactedAppend(const std::string &key, const ObjectMetaPb &original)
    {
        ObjectMetaPb migrated;
        DS_ASSERT_OK(ReadDirectory(TARGET_WORKER, key, migrated));
        EXPECT_EQ(migrated.version(), original.version());
        EXPECT_EQ(migrated.primary_address(), workers_[TARGET_WORKER].ToString());
        EXPECT_EQ(migrated.data_size(), original.data_size());
        EXPECT_EQ(migrated.ttl_second(), original.ttl_second());
        ShmPeer target;
        ASSERT_NO_FATAL_FAILURE(InitPeer(TARGET_WORKER, target));
        QueryAndGetRspPb response;
        DS_ASSERT_OK(ReadLocations(target, key, response));
        ASSERT_EQ(response.results_size(), 1);
        const auto &info = response.results(0).data_result().shm_info();
        ASSERT_EQ(info.append_record_size(), 1);
        EXPECT_EQ(info.append_record(0).offset(), 0u);
        EXPECT_EQ(info.append_record(0).data_size(), 6u);
    }

    HostPort workers_[ADDED_WORKER + 1];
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

TEST_F(AppendTopologyTest, LEVEL1_MetadataOwnerRestartRebuildsAppendDirectory)
{
    constexpr char push[] = "WorkerRemote.PushMetadataToMaster";
    constexpr uint32_t initialTtl = 120;
    constexpr uint32_t refreshedTtl = 240;
    const std::string expected = "ABCD";
    ShmPeer source;
    ASSERT_NO_FATAL_FAILURE(InitPeer(SOURCE_WORKER, source));
    std::vector<ObjectMetaPb> originals;
    ASSERT_NO_FATAL_FAILURE(PrepareAppendForRecovery(source, 0, 0, originals.emplace_back()));
    ASSERT_NO_FATAL_FAILURE(PrepareAppendForRecovery(source, initialTtl, initialTtl, originals.emplace_back()));
    ASSERT_NO_FATAL_FAILURE(PrepareAppendForRecovery(source, initialTtl, refreshedTtl, originals.emplace_back()));
    ASSERT_NO_FATAL_FAILURE(PrepareAppendForRecovery(source, 0, refreshedTtl, originals.emplace_back()));
    ASSERT_NO_FATAL_FAILURE(PrepareAppendForRecovery(source, initialTtl, 0, originals.emplace_back()));

    DS_ASSERT_OK(cluster_->SetInjectAction(WORKER, SOURCE_WORKER, push, "call()"));
    Raii clear([&] { (void)cluster_->ClearInjectAction(WORKER, SOURCE_WORKER, push); });
    DS_ASSERT_OK(cluster_->KillWorker(TARGET_WORKER));
    DS_ASSERT_OK(cluster_->StartNode(WORKER, TARGET_WORKER, ""));
    DS_ASSERT_OK(cluster_->WaitNodeReady(WORKER, TARGET_WORKER, WAIT_SEC));
    ASSERT_NO_FATAL_FAILURE(WaitAllMembersJoinClusterTopology(2, WAIT_SEC));
    DS_ASSERT_OK(AwaitWorkerPoint(SOURCE_WORKER, push));

    std::unique_ptr<KVClient> reader;
    ASSERT_NO_FATAL_FAILURE(InitRouted(TARGET_WORKER, reader));
    for (const auto &original : originals) {
        const auto &key = original.object_key();
        SCOPED_TRACE(key);
        ObjectMetaPb restored;
        DS_ASSERT_OK(cluster_->WaitForExpectedResult([&] {
            return ReadDirectory(TARGET_WORKER, key, restored);
        }, WAIT_SEC, K_OK));
        ASSERT_TRUE(restored.is_append());
        EXPECT_EQ(restored.version(), original.version());
        EXPECT_EQ(restored.primary_address(), original.primary_address());
        EXPECT_EQ(restored.data_size(), expected.size());
        if (original.ttl_second() == refreshedTtl) {
            EXPECT_GE(restored.ttl_second(), refreshedTtl);
        } else {
            EXPECT_EQ(restored.ttl_second(), original.ttl_second());
        }

        std::string value;
        DS_ASSERT_OK(reader->Get(key, value));
        EXPECT_EQ(value, expected);
        AppendParam renew;
        renew.isUpdateTtl = true;
        renew.ttlSecond = original.ttl_second();
        DS_ASSERT_OK(reader->Append(key, "EF", renew));
        DS_ASSERT_OK(reader->Get(key, value));
        EXPECT_EQ(value, expected + "EF");
    }
}

TEST_F(AppendTopologyTest, LEVEL1_ScaleOutAndMasterExitKeepTheAppendDataWorker)
{
    constexpr size_t keyCount = 64;
    ShmPeer source;
    ASSERT_NO_FATAL_FAILURE(InitPeer(SOURCE_WORKER, source));
    std::vector<ObjectMetaPb> directories;
    for (size_t i = 0; i < keyCount; ++i) {
        const auto key = NewObjectKey();
        DS_ASSERT_OK(AppendSuffixes(source, key, { "AB" }));
        WorkerEntry owner;
        ASSERT_NO_FATAL_FAILURE(GetMetaLocationById(key, { SOURCE_WORKER, TARGET_WORKER }, owner));
        DS_ASSERT_OK(ReadDirectory(owner.index, key, directories.emplace_back()));
    }

    ASSERT_NO_FATAL_FAILURE(AddThirdWorker());
    for (const auto &original : directories) {
        const auto &key = original.object_key();
        WorkerEntry owner;
        ASSERT_NO_FATAL_FAILURE(GetMetaLocationById(key, { SOURCE_WORKER, TARGET_WORKER, ADDED_WORKER }, owner));
        if (owner.index != ADDED_WORKER) {
            continue;
        }
        ObjectMetaPb moved;
        DS_ASSERT_OK(ReadDirectory(ADDED_WORKER, key, moved));
        EXPECT_TRUE(moved.is_append());
        EXPECT_EQ(moved.version(), original.version());
        EXPECT_EQ(moved.primary_address(), workers_[SOURCE_WORKER].ToString());
        DS_ASSERT_OK(AppendSuffixes(source, key, { "C" }));
        VoluntaryScaleDownInject(ADDED_WORKER);
        ASSERT_NO_FATAL_FAILURE(WaitAllMembersJoinClusterTopology(2, WAIT_SEC));
        std::unique_ptr<KVClient> reader;
        ASSERT_NO_FATAL_FAILURE(InitRouted(TARGET_WORKER, reader));
        std::string value;
        DS_ASSERT_OK(reader->Get(key, value));
        EXPECT_EQ(value, "ABC");
        return;
    }
    FAIL() << "No Append directory moved to the joining worker";
}

TEST_F(AppendTopologyTest, LEVEL1_ScaleInCompactsAppendWithoutBlockingGet)
{
    const auto key = FindKeyOwnedBy(SOURCE_WORKER);
    ASSERT_FALSE(key.empty());
    const auto second = FindKeyOwnedBy(SOURCE_WORKER);
    ASSERT_FALSE(second.empty());
    ASSERT_NE(key, second);
    ASSERT_NO_FATAL_FAILURE(PrepareAppendBatch(key, second));
    ObjectMetaPb original;
    DS_ASSERT_OK(ReadDirectory(SOURCE_WORKER, key, original));
    ASSERT_EQ(original.primary_address(), workers_[SOURCE_WORKER].ToString());
    std::unique_ptr<KVClient> reader;
    ASSERT_NO_FATAL_FAILURE(InitRouted(TARGET_WORKER, reader));
    constexpr std::pair<const char *, uint64_t> expectedCalls[] = {
        { "worker.Append.pushedByTcp", 1 },
        { "WorkerOCServiceImpl.NotifyRemoteGet.afterAdmission", 0 },
        { PULL_REMOTE, 0 },
    };
    constexpr char frozen[] = "worker.Append.beforeHandoff";
    DS_ASSERT_OK(cluster_->SetInjectAction(WORKER, SOURCE_WORKER, frozen, "1*pause()"));
    DS_ASSERT_OK(cluster_->SetInjectAction(WORKER, SOURCE_WORKER, "worker.Append.afterHandoff",
                                           "1*return(K_RPC_UNAVAILABLE)"));
    const auto start = std::chrono::steady_clock::now();
    VoluntaryScaleDownInject(SOURCE_WORKER);
    std::string value;
    {
        Raii resume([&] { (void)cluster_->ClearInjectAction(WORKER, SOURCE_WORKER, frozen); });
        DS_ASSERT_OK(AwaitWorkerPoint(SOURCE_WORKER, frozen));
        EXPECT_GE(std::chrono::steady_clock::now() - start, std::chrono::seconds(2));
        DS_ASSERT_OK(reader->Get(key, value));
        EXPECT_EQ(value, "ABEFCD");
        for (const auto &call : expectedCalls) {
            DS_ASSERT_OK(cluster_->SetInjectAction(WORKER, TARGET_WORKER, call.first, "call()"));
        }
    }
    ASSERT_NO_FATAL_FAILURE(WaitAllMembersJoinClusterTopology(1, WAIT_SEC));
    for (const auto &[point, expected] : expectedCalls) {
        uint64_t count = 0;
        DS_ASSERT_OK(cluster_->GetInjectActionExecuteCount(WORKER, TARGET_WORKER, point, count));
        EXPECT_EQ(count, expected) << point;
    }
    ASSERT_NO_FATAL_FAILURE(CheckCompactedAppend(key, original));
    DS_ASSERT_OK(reader->Append(key, "GH", {}));
    DS_ASSERT_OK(reader->Get(key, value));
    EXPECT_EQ(value, "ABEFCDGH");
    EXPECT_EQ(reader->Append(key, "I", {}).GetCode(), K_OUT_OF_RANGE);
    DS_ASSERT_OK(reader->Append(second, "5", {}));
    DS_ASSERT_OK(reader->Get(second, value));
    EXPECT_EQ(value, "12345");
}

class AppendTcpScaleInTest : public AppendTopologyTest {
protected:
    void SetClusterSetupOptions(ExternalClusterOptions &opts) override
    {
        AppendTopologyTest::SetClusterSetupOptions(opts);
        for (auto worker : { SOURCE_WORKER, TARGET_WORKER }) {
            opts.workerSpecifyGflagParams[worker] = "-ipc_through_shared_memory=false -host_id_env_name=";
        }
    }

    void InitAppendKeys(KVClient &client, const std::vector<std::string> &keys, const AppendParam &param)
    {
        ASSERT_NE(keys.front(), keys.back());
        for (const auto &key : keys) {
            ASSERT_FALSE(key.empty());
            DS_ASSERT_OK(client.Append(key, "AB", param));
            ASSERT_EQ(AccessTransportTracker::ToString(), "TCP");
            ObjectMetaPb meta;
            DS_ASSERT_OK(ReadDirectory(SOURCE_WORKER, key, meta));
            ASSERT_EQ(meta.primary_address(), workers_[SOURCE_WORKER].ToString());
        }
    }

    void CheckWritesDuringDrain(KVClient &client, const std::vector<std::string> &keys,
                                std::vector<std::future<Status>> &writes, size_t &frozen)
    {
        auto ready = [](std::future<Status> &write) {
            return write.wait_for(std::chrono::seconds(0)) == std::future_status::ready;
        };
        // The batch order is unspecified. Only the second key in the batch can publish EF immediately.
        DS_ASSERT_OK(cluster_->WaitForExpectedResult([&] {
            const bool finished = ready(writes.front()) || ready(writes.back());
            return finished ? Status::OK() : Status(K_TRY_AGAIN, "Waiting for the unfrozen Append");
        }, WAIT_SEC, K_OK));
        frozen = ready(writes.front()) ? 1 : 0;
        DS_ASSERT_OK(writes[1 - frozen].get());
        std::string value;
        DS_ASSERT_OK(client.Get(keys[frozen], value));
        EXPECT_EQ(value, "AB");
        DS_ASSERT_OK(client.Get(keys[1 - frozen], value));
        EXPECT_EQ(value, "ABEF");
        ASSERT_FALSE(ready(writes[frozen]));
    }
};

TEST_F(AppendTcpScaleInTest, LEVEL1_ScaleInDrainsReservationsAndRedirectsFrozenAppend)
{
    constexpr char snapshot[] = "WorkerOCServiceImpl.DrainTopologyScaleInData.beforeSnapshot";
    constexpr char update[] = "master.UpdateMeta";
    constexpr char draining[] = "worker.Append.drainingReservations";
    constexpr char waiting[] = "worker.Append.waitForHandoff";
    const std::vector<std::string> keys{ FindKeyOwnedBy(SOURCE_WORKER), FindKeyOwnedBy(SOURCE_WORKER) };
    std::unique_ptr<KVClient> client;
    ASSERT_NO_FATAL_FAILURE(InitRouted(TARGET_WORKER, client));
    AppendParam param;
    param.initialCapacityBytes = 8;
    param.ttlSecond = 60;
    param.isUpdateTtl = true;
    ASSERT_NO_FATAL_FAILURE(InitAppendKeys(*client, keys, param));

    std::vector<std::future<Status>> pending;
    std::vector<std::future<Status>> writes;
    RaiiPlus resume([&] {
        (void)cluster_->ClearInjectAction(WORKER, SOURCE_WORKER, snapshot);
        (void)cluster_->ClearInjectAction(WORKER, TARGET_WORKER, update);
    });
    DS_ASSERT_OK(cluster_->SetInjectAction(WORKER, SOURCE_WORKER, snapshot, "1*pause()"));
    DS_ASSERT_OK(cluster_->SetInjectAction(WORKER, SOURCE_WORKER, draining, "call()"));
    DS_ASSERT_OK(cluster_->SetInjectAction(WORKER, SOURCE_WORKER, waiting, "call()"));
    VoluntaryScaleDownInject(SOURCE_WORKER);
    DS_ASSERT_OK(AwaitWorkerPoint(SOURCE_WORKER, snapshot));
    DS_ASSERT_OK(cluster_->SetInjectAction(WORKER, TARGET_WORKER, update, "2*pause()"));
    for (const auto &key : keys) {
        pending.emplace_back(std::async(std::launch::async, [&, key] { return client->Append(key, "CD", param); }));
    }
    DS_ASSERT_OK(AwaitWorkerPoint(TARGET_WORKER, update, keys.size()));
    DS_ASSERT_OK(cluster_->ClearInjectAction(WORKER, SOURCE_WORKER, snapshot));
    DS_ASSERT_OK(AwaitWorkerPoint(SOURCE_WORKER, draining));
    for (const auto &key : keys) {
        writes.emplace_back(std::async(std::launch::async, [&, key] { return client->Append(key, "EF", {}); }));
    }
    DS_ASSERT_OK(AwaitWorkerPoint(SOURCE_WORKER, waiting));
    size_t frozen = 0;
    ASSERT_NO_FATAL_FAILURE(CheckWritesDuringDrain(*client, keys, writes, frozen));
    DS_ASSERT_OK(cluster_->ClearInjectAction(WORKER, TARGET_WORKER, update));
    resume.ClearAllTask();
    for (auto &write : pending) {
        DS_ASSERT_OK(write.get());
    }
    DS_ASSERT_OK(writes[frozen].get());
    ASSERT_NO_FATAL_FAILURE(WaitAllMembersJoinClusterTopology(1, WAIT_SEC));
    std::vector<std::string> values;
    DS_ASSERT_OK(client->Get({ keys[frozen], keys[1 - frozen] }, values));
    EXPECT_EQ(values, (std::vector<std::string>{ "ABCDEF", "ABEFCD" }));
}

TEST_F(AppendTopologyTest, LEVEL1_ScaleInGetWhilePrimarySwitchReplyPending)
{
    const auto key = FindKeyOwnedBy(TARGET_WORKER);
    ASSERT_FALSE(key.empty());
    ShmPeer source;
    ASSERT_NO_FATAL_FAILURE(InitPeer(SOURCE_WORKER, source));
    DS_ASSERT_OK(AppendSuffixes(source, key, { "AB", "CD" }));
    source.connection->Teardown();
    std::unique_ptr<KVClient> reader;
    ASSERT_NO_FATAL_FAILURE(InitRouted(TARGET_WORKER, reader));

    constexpr char committed[] = "OCMetadataManager.ReplacePrimary.beforeReply";
    DS_ASSERT_OK(cluster_->SetInjectAction(WORKER, TARGET_WORKER, committed, "1*pause()"));
    std::string value;
    {
        Raii resume([&] { (void)cluster_->ClearInjectAction(WORKER, TARGET_WORKER, committed); });
        VoluntaryScaleDownInject(SOURCE_WORKER);
        DS_ASSERT_OK(AwaitWorkerPoint(TARGET_WORKER, committed));
        ObjectMetaPb meta;
        DS_ASSERT_OK(ReadDirectory(TARGET_WORKER, key, meta));
        ASSERT_EQ(meta.primary_address(), workers_[TARGET_WORKER].ToString());
        // Read through SHM before another operation can activate the staged copy.
        DS_ASSERT_OK(reader->Get(key, value));
        EXPECT_EQ(AccessTransportTracker::ToString(), "SHM");
        EXPECT_EQ(value, "ABCD");
    }
    ASSERT_NO_FATAL_FAILURE(WaitAllMembersJoinClusterTopology(1, WAIT_SEC));
    DS_ASSERT_OK(reader->Append(key, "EF", {}));
    DS_ASSERT_OK(reader->Get(key, value));
    EXPECT_EQ(value, "ABCDEF");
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

TEST_F(AppendTopologyTest, LEVEL1_AppendRedirectToWorkerMissingFromClientSnapshot)
{
    constexpr char published[] = "worker.after_publish";
    constexpr char admission[] = "DataPlaneManager.GetOrCreateEntry.afterDegradedAdmission";
    std::unique_ptr<KVClient> writer;
    Raii resume([] { (void)inject::Clear(RING_REFRESH); });
    ASSERT_NO_FATAL_FAILURE(InitBeforeScaleOut(writer));

    ShmPeer added;
    ASSERT_NO_FATAL_FAILURE(InitPeer(ADDED_WORKER, added));
    const auto key = FindKeyOwnedBy(TARGET_WORKER);
    ASSERT_FALSE(key.empty());
    DS_ASSERT_OK(AppendSuffixes(added, key, { "A" }));
    ObjectMetaPb before;
    DS_ASSERT_OK(ReadDirectory(TARGET_WORKER, key, before));
    ASSERT_EQ(before.primary_address(), workers_[ADDED_WORKER].ToString());

    // The writer still knows only the two original Workers.
    DS_ASSERT_OK(cluster_->SetInjectAction(WORKER, ADDED_WORKER, published, "call()"));
    Raii clear([&] {
        (void)inject::Clear(admission);
        (void)cluster_->ClearInjectAction(WORKER, ADDED_WORKER, published);
    });
    DS_ASSERT_OK(inject::Set(admission, "call()"));
    const auto rc = writer->Append(key, "B", {});
    EXPECT_EQ(inject::GetExecuteCount(admission), 0U);
    DS_ASSERT_OK(rc);
    ASSERT_NO_FATAL_FAILURE(CheckWorkerCount(ADDED_WORKER, published, 1));
    ObjectMetaPb after;
    DS_ASSERT_OK(ReadDirectory(TARGET_WORKER, key, after));
    EXPECT_EQ(after.primary_address(), before.primary_address());
    EXPECT_EQ(after.version(), before.version());

    DS_ASSERT_OK(inject::Clear(RING_REFRESH));
    std::string value;
    DS_ASSERT_OK(writer->Get(key, value));
    EXPECT_EQ(value, "AB");
}

TEST_F(AppendTopologyTest, LEVEL1_AppendRelocatesDemotedPlaceholderDuringReservation)
{
    constexpr char reserve[] = "SafeTable.ReserveGetAndLock.return";
    constexpr char query[] = "redirect.query.delete";
    const auto key = FindKeyOwnedBy(TARGET_WORKER);
    ASSERT_FALSE(key.empty());
    ShmPeer source;
    ShmPeer target;
    ASSERT_NO_FATAL_FAILURE(InitPeer(SOURCE_WORKER, source));
    ASSERT_NO_FATAL_FAILURE(InitPeer(TARGET_WORKER, target));
    std::unique_ptr<KVClient> writer;
    ASSERT_NO_FATAL_FAILURE(InitRouted(TARGET_WORKER, writer));

    // Pause after the first empty directory lookup, before the local entry is acquired.
    std::future<Status> pending;
    Raii resume([&] {
        (void)cluster_->ClearInjectAction(WORKER, TARGET_WORKER, reserve);
        (void)cluster_->ClearInjectAction(WORKER, TARGET_WORKER, CREATE_BEGIN);
        (void)cluster_->ClearInjectAction(WORKER, SOURCE_WORKER, CREATE_BEGIN);
        (void)cluster_->ClearInjectAction(WORKER, TARGET_WORKER, query);
        (void)cluster_->ClearInjectAction(WORKER, TARGET_WORKER, UNCERTAIN_CREATE);
    });
    DS_ASSERT_OK(cluster_->SetInjectAction(WORKER, TARGET_WORKER, CREATE_BEGIN, "call()"));
    DS_ASSERT_OK(cluster_->SetInjectAction(WORKER, TARGET_WORKER, query, "print()"));
    DS_ASSERT_OK(cluster_->SetInjectAction(WORKER, TARGET_WORKER, reserve, "1*pause()"));
    pending = std::async(std::launch::async, [&] { return writer->Append(key, "B", {}); });
    DS_ASSERT_OK(AwaitWorkerPoint(TARGET_WORKER, reserve));
    ASSERT_NO_FATAL_FAILURE(CheckWorkerCount(TARGET_WORKER, CREATE_BEGIN, 1));
    ASSERT_NO_FATAL_FAILURE(CheckWorkerCount(TARGET_WORKER, query, 1));

    // Keep one reservation alive so the losing Publish cannot reap the demoted placeholder.
    AppendReservation losing;
    AppendReservation held;
    DS_ASSERT_OK(ReserveAndUpload(target, key, "X", {}, losing));
    DS_ASSERT_OK(ReserveAndUpload(target, key, "Y", {}, held));
    DS_ASSERT_OK(AppendSuffixes(source, key, { "A" }));
    ASSERT_NO_FATAL_FAILURE(CheckRedirectToSource(Publish(target, key, "X", losing)));

    // Reset counts after setup. The resumed Create must re-query the directory without another CreateMeta.
    DS_ASSERT_OK(cluster_->SetInjectAction(WORKER, TARGET_WORKER, CREATE_BEGIN, "call()"));
    DS_ASSERT_OK(cluster_->SetInjectAction(WORKER, SOURCE_WORKER, CREATE_BEGIN, "call()"));
    DS_ASSERT_OK(cluster_->SetInjectAction(WORKER, TARGET_WORKER, query, "print()"));
    DS_ASSERT_OK(cluster_->SetInjectAction(WORKER, TARGET_WORKER, UNCERTAIN_CREATE, "print()"));
    DS_ASSERT_OK(cluster_->ClearInjectAction(WORKER, TARGET_WORKER, reserve));
    DS_ASSERT_OK(pending.get());
    ASSERT_NO_FATAL_FAILURE(CheckWorkerCount(TARGET_WORKER, CREATE_BEGIN, 0));
    ASSERT_NO_FATAL_FAILURE(CheckWorkerCount(TARGET_WORKER, query, 1));
    ASSERT_NO_FATAL_FAILURE(CheckWorkerCount(TARGET_WORKER, UNCERTAIN_CREATE, 0));
    ASSERT_NO_FATAL_FAILURE(CheckWorkerCount(SOURCE_WORKER, CREATE_BEGIN, 1));
    ObjectMetaPb meta;
    DS_ASSERT_OK(ReadDirectory(TARGET_WORKER, key, meta));
    EXPECT_EQ(meta.primary_address(), workers_[SOURCE_WORKER].ToString());
    std::string value;
    DS_ASSERT_OK(writer->Get(key, value));
    EXPECT_EQ(value, "AB");
}

TEST_F(AppendTopologyTest, LEVEL1_AppendFirstPublishConflictDuringMasterScaleIn)
{
    constexpr char drain[] = "WorkerOCServiceImpl.DrainTopologyScaleInData.beforeSnapshot";
    constexpr char query[] = "redirect.query.delete";
    std::unique_ptr<KVClient> contender;
    Raii resume([] { (void)inject::Clear(RING_REFRESH); });
    std::string key;
    ASSERT_NO_FATAL_FAILURE(PrepareLeavingKey(contender, key));
    ShmPeer source;
    ShmPeer target;
    ASSERT_NO_FATAL_FAILURE(InitPeer(SOURCE_WORKER, source));
    ASSERT_NO_FATAL_FAILURE(InitPeer(TARGET_WORKER, target));
    {
        Raii release([&] {
            (void)cluster_->ClearInjectAction(WORKER, ADDED_WORKER, query);
            (void)cluster_->ClearInjectAction(WORKER, ADDED_WORKER, drain);
        });
        DS_ASSERT_OK(cluster_->SetInjectAction(WORKER, ADDED_WORKER, drain, "1*pause()"));
        VoluntaryScaleDownInject(ADDED_WORKER);
        DS_ASSERT_OK(AwaitWorkerPoint(ADDED_WORKER, drain));
        const auto leaving = workers_[ADDED_WORKER].ToString();
        DS_ASSERT_OK(WaitForLeaving(source, target, leaving));

        AppendReservation held;
        auto beforeResume = [&] {
            ObjectMetaPb meta;
            ASSERT_EQ(ReadDirectory(ADDED_WORKER, key, meta).GetCode(), K_NOT_FOUND);
            DS_ASSERT_OK(ReadDirectory(TARGET_WORKER, key, meta));
            ASSERT_EQ(meta.primary_address(), workers_[SOURCE_WORKER].ToString());
            DS_ASSERT_OK(ReserveAndUpload(target, key, "X", {}, held));
            // A lookup sent back to the leaving Master would return its empty local directory.
            DS_ASSERT_OK(cluster_->SetInjectAction(WORKER, ADDED_WORKER, query, "call(" + leaving + ")"));
        };
        ASSERT_NO_FATAL_FAILURE(RunFirstPublishConflict(source, *contender, key, false, beforeResume));
        // The held reservation keeps the demoted placeholder alive for a second Create.
        AppendReservation retry;
        ASSERT_NO_FATAL_FAILURE(CheckRedirectToSource(ReserveAndUpload(target, key, "Y", {}, retry)));
        ASSERT_NO_FATAL_FAILURE(CheckWorkerCount(ADDED_WORKER, query, 0));
    }
    DS_ASSERT_OK(inject::Clear(RING_REFRESH));
    ASSERT_NO_FATAL_FAILURE(WaitAllMembersJoinClusterTopology(2, WAIT_SEC));
    std::string value;
    DS_ASSERT_OK(contender->Get(key, value));
    EXPECT_EQ(value, "AB");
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
