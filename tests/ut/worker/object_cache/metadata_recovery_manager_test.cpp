/**
 * Copyright (c) Huawei Technologies Co., Ltd. 2026. All rights reserved.
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 * http://www.apache.org/licenses/LICENSE-2.0
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

/**
 * Description: Unit tests for metadata recovery manager.
 */
#include <atomic>
#include <condition_variable>
#include <functional>
#include <future>
#include <memory>
#include <mutex>
#include <optional>
#include <thread>
#include <tuple>
#include <string>
#include <unordered_map>
#include <unordered_set>
#include <vector>

#include <gmock/gmock.h>
#include <gtest/gtest.h>

#include "ut/common.h"
#include "datasystem/common/inject/inject_point.h"
#include "datasystem/common/parallel/parallel_for.h"
#include "datasystem/common/signal/signal.h"
#include "datasystem/common/shared_memory/allocator.h"
#include "datasystem/common/util/request_context.h"
#include "datasystem/common/util/raii.h"
#include "datasystem/common/util/thread_local.h"
#include "datasystem/cluster/routing/placement_facade.h"
#define private public
#include "datasystem/worker/object_cache/worker_master_oc_api.h"
#include "datasystem/worker/object_cache/metadata_recovery_manager.h"
#include "datasystem/worker/object_cache/metadata_recovery_selector.h"
#undef private
#include "datasystem/worker/object_cache/obj_cache_shm_unit.h"
#include "tests/ut/worker/object_cache/test_placement_facade.h"
#include "tests/ut/worker/object_cache/test_metadata_route.h"

using namespace ::testing;
using namespace datasystem::object_cache;

namespace datasystem {
namespace ut {
using MetadataTestPlacementFacade = TestPlacementFacade;

class TestWorkerMasterApiManager : public worker::WorkerMasterApiManagerBase<worker::WorkerMasterOCApi> {
public:
    TestWorkerMasterApiManager(HostPort &workerAddr, const worker::MetadataRouteResolver &metadataRoute)
        : WorkerMasterApiManagerBase<worker::WorkerMasterOCApi>(workerAddr, metadataRoute)
    {
    }

    std::shared_ptr<worker::WorkerMasterOCApi> CreateWorkerMasterApi(const HostPort &masterAddress) override
    {
        auto iter = apiByAddr_.find(masterAddress.ToString());
        return iter == apiByAddr_.end() ? nullptr : iter->second;
    }

    std::shared_ptr<worker::WorkerMasterOCApi> GetWorkerMasterApi(const HostPort &masterAddress) override
    {
        auto iter = apiByAddr_.find(masterAddress.ToString());
        return iter == apiByAddr_.end() ? nullptr : iter->second;
    }

    void SetApi(const HostPort &masterAddress, const std::shared_ptr<worker::WorkerMasterOCApi> &api)
    {
        apiByAddr_[masterAddress.ToString()] = api;
    }

private:
    std::unordered_map<std::string, std::shared_ptr<worker::WorkerMasterOCApi>> apiByAddr_;
};

#define RETURN_UNSUPPORTED_MASTER_API(method, ...)                                      \
    Status method(__VA_ARGS__) override                                                \
    {                                                                                  \
        return Status(K_RUNTIME_ERROR, "unsupported test master API: " #method);        \
    }

class TestWorkerMasterOCApi : public worker::WorkerMasterOCApi {
public:
    using PushHandler = std::function<Status(master::PushMetaToMasterReqPb &, master::PushMetaToMasterRspPb &)>;

    TestWorkerMasterOCApi(const HostPort &masterAddr, const HostPort &localAddr)
        : WorkerMasterOCApi(localAddr), masterAddr_(masterAddr)
    {
    }

    Status Init() override
    {
        return Status::OK();
    }

    RETURN_UNSUPPORTED_MASTER_API(CreateMeta, master::CreateMetaReqPb &, master::CreateMetaRspPb &)
    RETURN_UNSUPPORTED_MASTER_API(ReportResource, master::ResourceReportReqPb &, master::ResourceReportRspPb &)
    RETURN_UNSUPPORTED_MASTER_API(ReportRebalanceResult, master::ReportRebalanceResultReqPb &,
                                  master::ReportRebalanceResultRspPb &)
    RETURN_UNSUPPORTED_MASTER_API(CreateMultiMeta, master::CreateMultiMetaReqPb &, master::CreateMultiMetaRspPb &, bool)
    RETURN_UNSUPPORTED_MASTER_API(CreateCopyMeta, master::CreateCopyMetaReqPb &, master::CreateCopyMetaRspPb &)
    RETURN_UNSUPPORTED_MASTER_API(CreateMultiCopyMeta, master::CreateMultiCopyMetaReqPb &,
                                  master::CreateMultiCopyMetaRspPb &)
    RETURN_UNSUPPORTED_MASTER_API(QueryMeta, master::QueryMetaReqPb &, uint64_t, master::QueryMetaRspPb &,
                                  std::vector<RpcMessage> &)
    RETURN_UNSUPPORTED_MASTER_API(RemoveMeta, master::RemoveMetaReqPb &, master::RemoveMetaRspPb &)
    RETURN_UNSUPPORTED_MASTER_API(GIncNestedRef, master::GIncNestedRefReqPb &, master::GIncNestedRefRspPb &)
    RETURN_UNSUPPORTED_MASTER_API(GDecNestedRef, master::GDecNestedRefReqPb &, master::GDecNestedRefRspPb &)
    RETURN_UNSUPPORTED_MASTER_API(UpdateMeta, master::UpdateMetaReqPb &, master::UpdateMetaRspPb &)
    RETURN_UNSUPPORTED_MASTER_API(DeleteAllCopyMeta, master::DeleteAllCopyMetaReqPb &,
                                  master::DeleteAllCopyMetaRspPb &, worker::RpcAttemptObservation * = nullptr)
    RETURN_UNSUPPORTED_MASTER_API(GDecreaseMasterRef, const std::vector<std::string> &,
                                  std::unordered_set<std::string> &, std::vector<std::string> &,
                                  const std::string &)
    RETURN_UNSUPPORTED_MASTER_API(ReleaseGRefs, master::ReleaseGRefsReqPb &, master::ReleaseGRefsRspPb &)
    RETURN_UNSUPPORTED_MASTER_API(GIncreaseMasterRef, master::GIncreaseReqPb &, master::GIncreaseRspPb &)
    RETURN_UNSUPPORTED_MASTER_API(GDecreaseMasterRef, master::GDecreaseReqPb &, master::GDecreaseRspPb &)
    RETURN_UNSUPPORTED_MASTER_API(QueryGlobalRefNum, QueryGlobalRefNumReqPb &, QueryGlobalRefNumRspCollectionPb &)

    Status PushMetadataToMaster(master::PushMetaToMasterReqPb &req, master::PushMetaToMasterRspPb &rsp) override
    {
        for (const auto &meta : req.metas()) {
            isRecoveredFlags_.emplace_back(meta.is_recovered());
        }
        batchSizes_.emplace_back(req.metas_size());
        if (pushHandler_) {
            return pushHandler_(req, rsp);
        }
        if (returnStatus_.IsOk() && req.report_recovery_errors()) {
            rsp.set_recovery_errors_reported(true);
        }
        return returnStatus_;
    }

    RETURN_UNSUPPORTED_MASTER_API(Expire, master::ExpireReqPb &, master::ExpireRspPb &)
    RETURN_UNSUPPORTED_MASTER_API(ReconcileMembershipChange, master::ReconciliationQueryPb &,
                                  master::ReconciliationRspPb &)

    std::string GetHostPort() override
    {
        return masterAddr_.ToString();
    }

    RETURN_UNSUPPORTED_MASTER_API(PutP2PMeta, PutP2PMetaReqPb &, PutP2PMetaRspPb &)
    RETURN_UNSUPPORTED_MASTER_API(SubscribeReceiveEvent, SubscribeReceiveEventReqPb &,
                                  std::shared_ptr<ServerUnaryWriterReader<SubscribeReceiveEventRspPb,
                                                                           SubscribeReceiveEventReqPb>>,
                                  std::shared_ptr<AsyncRpcRequestManager> &)
    RETURN_UNSUPPORTED_MASTER_API(GetP2PMeta, GetP2PMetaReqPb &,
                                  std::shared_ptr<ServerUnaryWriterReader<GetP2PMetaRspPb, GetP2PMetaReqPb>>,
                                  std::shared_ptr<AsyncRpcRequestManager> &)
    RETURN_UNSUPPORTED_MASTER_API(SendRootInfo, SendRootInfoReqPb &, SendRootInfoRspPb &)
    RETURN_UNSUPPORTED_MASTER_API(RecvRootInfo, RecvRootInfoReqPb &,
                                  std::shared_ptr<ServerUnaryWriterReader<RecvRootInfoRspPb, RecvRootInfoReqPb>>,
                                  std::shared_ptr<AsyncRpcRequestManager> &)
    RETURN_UNSUPPORTED_MASTER_API(GetDataInfo, GetDataInfoReqPb &,
                                  std::shared_ptr<ServerUnaryWriterReader<GetDataInfoRspPb, GetDataInfoReqPb>> &,
                                  const int64_t, std::shared_ptr<AsyncRpcRequestManager> &)
    RETURN_UNSUPPORTED_MASTER_API(AckRecvFinish, AckRecvFinishReqPb &, AckRecvFinishRspPb &)
    RETURN_UNSUPPORTED_MASTER_API(RemoveP2PLocation, RemoveP2PLocationReqPb &, RemoveP2PLocationRspPb &)
    RETURN_UNSUPPORTED_MASTER_API(GetObjectLocations, master::GetObjectLocationsReqPb &,
                                  master::GetObjectLocationsRspPb &)
    RETURN_UNSUPPORTED_MASTER_API(GetObjectLocations, master::GetObjectLocationsReqPb &,
                                  master::GetObjectLocationsRspPb &, int64_t)
    RETURN_UNSUPPORTED_MASTER_API(ReleaseMetaData, ReleaseMetaDataReqPb &, ReleaseMetaDataRspPb &)
    RETURN_UNSUPPORTED_MASTER_API(ReplacePrimary, master::ReplacePrimaryReqPb &, master::ReplacePrimaryRspPb &)
    RETURN_UNSUPPORTED_MASTER_API(PureQueryMeta, master::PureQueryMetaReqPb &, master::PureQueryMetaRspPb &)
    RETURN_UNSUPPORTED_MASTER_API(BatchExists, master::BatchExistsReqPb &, master::BatchExistsRspPb &)
    RETURN_UNSUPPORTED_MASTER_API(CheckObjectDataLocation, master::CheckObjectDataLocationReqPb &,
                                  master::CheckObjectDataLocationRspPb &)
    RETURN_UNSUPPORTED_MASTER_API(RollbackMultiMeta, master::RollbackMultiMetaReqPb &,
                                  master::RollbackMultiMetaRspPb &)
    RETURN_UNSUPPORTED_MASTER_API(GetMetaInfo, GetMetaInfoReqPb &, GetMetaInfoRspPb &)

    const std::vector<int> &GetBatchSizes() const
    {
        return batchSizes_;
    }

    const std::vector<bool> &GetIsRecoveredFlags() const
    {
        return isRecoveredFlags_;
    }

    void SetPushHandler(PushHandler handler)
    {
        pushHandler_ = std::move(handler);
    }

private:
    HostPort masterAddr_;
    Status returnStatus_{ Status::OK() };
    PushHandler pushHandler_;
    std::vector<int> batchSizes_;
    std::vector<bool> isRecoveredFlags_;
};

class WorkerRemoteMasterRpcDiagnosticTest : public CommonTest {};

TEST_F(WorkerRemoteMasterRpcDiagnosticTest, ShutdownDuringAttemptStopsInnerRetriesAndRebuild)
{
    constexpr int budgetMs = 350;
    constexpr char recovery[] = "RpcStubCacheMgr.CreateMasterRecoveryChannel";
    const auto savedExit = g_exitFlag;
    Raii restore([&] {
        g_exitFlag = savedExit;
        (void)inject::Clear(recovery);
    });
    DS_ASSERT_OK(inject::Set(recovery, "off"));
    const HostPort local("127.0.0.1", 18500);
    const HostPort remote("127.0.0.1", 18501);
    worker::WorkerRemoteMasterOCApi api(remote, local);
    const std::unordered_set<StatusCode> retryOn{ K_RPC_UNAVAILABLE, K_RPC_CANCELLED, K_NOT_FOUND, K_TRY_AGAIN };
    for (auto code :
         { K_RPC_NETWORK_BLIP, K_NOT_FOUND, K_TRY_AGAIN, K_RPC_CANCELLED, K_RPC_PEER_DEAD, K_INVALID, K_OK }) {
        g_exitFlag = 0;
        int attempts = 0;
        auto rpc = [&](int32_t) {
            ++attempts;
            g_exitFlag = 1;
            return code == K_OK ? Status::OK() : Status(code, "Injected RPC failure");
        };
        auto rc = api.RetryWithStubRebuild(budgetMs, rpc, retryOn, "ReconcileMembershipChange");
        const auto expected = code == K_OK || code == K_INVALID ? code : K_RPC_CANCELLED;
        EXPECT_EQ(rc.GetCode(), expected) << rc.ToString();
        EXPECT_EQ(attempts, 1);
        EXPECT_EQ(inject::GetExecuteCount(recovery), 0u);
    }
}

TEST_F(WorkerRemoteMasterRpcDiagnosticTest, RpcCancellationWithoutShutdownStillRetries)
{
    constexpr int budgetMs = 350;
    constexpr int expectedAttempts = 2;
    const HostPort local("127.0.0.1", 18500);
    const HostPort remote("127.0.0.1", 18501);
    worker::WorkerRemoteMasterOCApi api(remote, local);
    int attempts = 0;
    auto rpc = [&](int32_t) {
        return ++attempts == 1 ? Status(K_RPC_CANCELLED, "Transient cancellation") : Status::OK();
    };
    DS_ASSERT_OK(api.RetryWithStubRebuild(budgetMs, rpc, { K_RPC_CANCELLED }, "PushMetadataToMaster"));
    EXPECT_EQ(attempts, expectedAttempts);
}

TEST_F(WorkerRemoteMasterRpcDiagnosticTest, CreateMetaDeadlineExhaustedFailsFast)
{
    HostPort local("127.0.0.1", 18500);
    HostPort master("127.0.0.1", 18501);
    worker::WorkerRemoteMasterOCApi api(master, local);
    master::CreateMetaReqPb req;
    master::CreateMetaRspPb rsp;

    GetRequestContext()->reqTimeoutDuration.Init(0);
    Status rc = api.CreateMeta(req, rsp);
    GetRequestContext()->reqTimeoutDuration.Init();

    ASSERT_EQ(rc.GetCode(), StatusCode::K_RPC_DEADLINE_EXCEEDED);
}

#undef RETURN_UNSUPPORTED_MASTER_API

class MetaDataRecoveryManagerTest : public CommonTest {
public:
    static void SetUpTestSuite()
    {
        Parallel::InitParallelThreadPool(1);
        DS_ASSERT_OK(datasystem::memory::Allocator::Instance()->Init(64UL * 1024UL * 1024UL));
    }

    static void TearDownTestSuite()
    {
        datasystem::memory::Allocator::Instance()->Shutdown();
    }

    void SetUp() override
    {
        CommonTest::SetUp();

        localAddress_ = HostPort("127.0.0.1", 18500);
        objectTable_ = std::make_shared<ObjectTable>();
        memCpyThreadPool_ = std::make_shared<ThreadPool>(1);
        workerMasterApiManager_ =
            std::make_shared<TestWorkerMasterApiManager>(localAddress_, GetTestMetadataRoute());
        clusterAccess_.checkConnection = [](const HostPort &) { return Status::OK(); };
        recoveredContentSaver_ = [this](const ObjectMetaPb &meta,
                                         const std::shared_ptr<std::stringstream> &contentStream,
                                         const std::shared_ptr<SafeObjType> &entry) {
            const auto content = contentStream->str();
            std::vector<RpcMessage> payloads;
            RETURN_IF_NOT_OK(CopyAndSplitBuffer("", content.data(), content.size(), payloads));
            ObjectKV objectKV(meta.object_key(), *entry);
            RETURN_IF_NOT_OK(SaveBinaryObjectToMemory(objectKV, payloads, nullptr, memCpyThreadPool_, false));
            (*entry)->stateInfo.SetCacheInvalid(false);
            (*entry)->stateInfo.SetIncompleted(false);
            return Status::OK();
        };
        manager_ = std::make_unique<MetaDataRecoveryManager>(localAddress_, objectTable_, clusterAccess_,
                                                             workerMasterApiManager_, GetTestMetadataRoute(), 128,
                                                             nullptr, memCpyThreadPool_, recoveredContentSaver_);
    }

    void TearDown() override
    {
        manager_.reset();
        memCpyThreadPool_.reset();
        CommonTest::TearDown();
    }

    void AddObject(const std::string &objectKey, uint64_t version = 1, uint64_t dataSize = 1024)
    {
        auto obj = std::make_unique<ObjCacheShmUnit>();
        obj->SetDataSize(dataSize);
        obj->SetCreateTime(version);
        obj->SetLifeState(ObjectLifeState::OBJECT_PUBLISHED);
        obj->modeInfo.SetWriteMode(WriteMode::NONE_L2_CACHE);
        obj->stateInfo.SetDataFormat(DataFormat::BINARY);
        obj->stateInfo.SetPrimaryCopy(true);
        objectTable_->Insert(objectKey, std::move(obj));
    }

protected:
    HostPort localAddress_;
    std::shared_ptr<ObjectTable> objectTable_;
    std::shared_ptr<ThreadPool> memCpyThreadPool_;
    std::shared_ptr<TestWorkerMasterApiManager> workerMasterApiManager_;
    MetaDataRecoveryManager::ClusterAccess clusterAccess_;
    MetaDataRecoveryManager::RecoveredContentSaver recoveredContentSaver_;
    std::unique_ptr<MetaDataRecoveryManager> manager_;
};

TEST_F(MetaDataRecoveryManagerTest, BuildGroupedByMasterUsesTopologyPlacement)
{
    MetadataTestPlacementFacade placement;
    HostPort masterAddr;
    masterAddr.ParseString("127.0.0.1:18501");
    placement.SetOwner("key-ok", masterAddr);

    worker::MetadataRouteResolver metadataRoute(&placement);
    MetaDataRecoveryManager manager(localAddress_, objectTable_, clusterAccess_, workerMasterApiManager_,
                                    metadataRoute, 128, nullptr, memCpyThreadPool_, recoveredContentSaver_);
    auto grouped = manager.BuildGroupedByMaster({ "key-ok", "key-missing" }, "");

    ASSERT_NE(grouped.find(masterAddr), grouped.end());
    EXPECT_THAT(grouped[masterAddr], ElementsAre("key-ok"));
    ASSERT_NE(grouped.find(HostPort()), grouped.end());
    EXPECT_THAT(grouped[HostPort()], ElementsAre("key-missing"));
}

TEST_F(MetaDataRecoveryManagerTest, UnconfirmedMigrationRecoveryRequiresCompletePayload)
{
    const std::string key = "unconfirmed-migration";
    AddObject(key, 7, 1024);
    std::shared_ptr<SafeObjType> entry;
    DS_ASSERT_OK(objectTable_->Get(key, entry));
    (*entry)->stateInfo.SetPrimaryCopy(false);
    (*entry)->stateInfo.SetMigrationUnconfirmed(true);
    (*entry)->stateInfo.SetNeedToDelete(true);
    ObjectMetaPb meta;
    EXPECT_FALSE(manager_->FillRecoveredMeta(key, meta));
    auto *object = SafeObjType::GetDerived<ObjCacheShmUnit>(*entry);
    ASSERT_NE(object, nullptr);
    object->SetShmUnit(std::make_shared<ShmUnit>());
    object->stateInfo.SetIncompleted(true);
    EXPECT_FALSE(manager_->FillRecoveredMeta(key, meta));
    object->stateInfo.SetIncompleted(false);
    object->stateInfo.SetCacheInvalid(true);
    EXPECT_FALSE(manager_->FillRecoveredMeta(key, meta));
    object->stateInfo.SetCacheInvalid(false);
    ASSERT_TRUE(manager_->FillRecoveredMeta(key, meta));
    EXPECT_FALSE(meta.config().is_replica());
    EXPECT_EQ(meta.primary_address(), localAddress_.ToString());
    EXPECT_EQ(meta.data_size(), 1024U);
    EXPECT_EQ(meta.version(), 7U);
    EXPECT_TRUE(object->stateInfo.IsMigrationUnconfirmed());
    EXPECT_TRUE(object->stateInfo.IsNeedToDelete());
    EXPECT_FALSE(object->stateInfo.IsPrimaryCopy());
    object->stateInfo.SetMigrationExpired(true);
    EXPECT_FALSE(manager_->FillRecoveredMeta(key, meta));
}

ObjectMetaPb BuildRecoverMeta(const std::string &objectKey, WriteMode writeMode,
                              const std::string &primaryAddress = "127.0.0.1:18500")
{
    ObjectMetaPb meta;
    meta.set_object_key(objectKey);
    meta.set_data_size(2048);
    meta.set_version(9);
    meta.set_life_state(2u);  // legacy persisted OBJECT_SEALED; recovery must normalize to PUBLISHED
    meta.set_primary_address(primaryAddress);
    auto *config = meta.mutable_config();
    config->set_write_mode(static_cast<uint32_t>(writeMode));
    config->set_data_format(static_cast<uint32_t>(DataFormat::BINARY));
    config->set_consistency_type(static_cast<uint32_t>(ConsistencyType::PRAM));
    return meta;
}

class RecoveryTraceTest : public MetaDataRecoveryManagerTest,
                          public ::testing::WithParamInterface<std::tuple<int, int, int>> {
public:
    void CheckRecoveryTraceId();
};

void RecoveryTraceTest::CheckRecoveryTraceId()
{
    const auto [path, parentMode, groupCount] = GetParam();
    SetRequestContext(nullptr);
    Trace::Instance().Invalidate();
    Raii clearContext([] { SetRequestContext(nullptr); Trace::Instance().Invalidate(); });
    std::optional<ScopedRequestContext> request;
    if (parentMode == 1) {
        request.emplace("recovery-parent");
    }
    auto parentGuard = Trace::Instance().SetTraceNewID(parentMode == 0 ? "" : "recovery-parent");
    const auto callerThread = std::this_thread::get_id();
    MetadataTestPlacementFacade placement;
    worker::MetadataRouteResolver route(&placement);
    MetaDataRecoveryManager manager(localAddress_, objectTable_, clusterAccess_, workerMasterApiManager_,
                                    route, 128, nullptr, memCpyThreadPool_, recoveredContentSaver_);
    struct Observations {
        std::mutex mutex;
        std::condition_variable cv;
        std::vector<std::string> traces;
        bool sawPoolThread = false;
    };
    auto observed = std::make_shared<Observations>();
    std::vector<std::string> keys;
    std::vector<ObjectMetaPb> metas;
    std::vector<std::shared_ptr<TestWorkerMasterOCApi>> apis;
    Raii clearHandlers([&apis] {
        for (const auto &api : apis) {
            api->SetPushHandler(nullptr);
        }
    });
    for (int index = 0; index < groupCount; ++index) {
        HostPort masterAddr("127.0.0.1", 18501 + index);
        const auto key = "trace-recovery-" + std::to_string(index);
        placement.SetOwner(key, masterAddr);
        AddObject(key);
        keys.emplace_back(key);
        metas.emplace_back(BuildRecoverMeta(key, WriteMode::NONE_L2_CACHE));
        auto api = std::make_shared<TestWorkerMasterOCApi>(masterAddr, localAddress_);
        api->SetPushHandler([observed, callerThread, groupCount](master::PushMetaToMasterReqPb &,
                                                                          master::PushMetaToMasterRspPb &) {
            EXPECT_NE(GetActiveRequestContext(), nullptr);
            std::unique_lock<std::mutex> lock(observed->mutex);
            observed->traces.emplace_back(Trace::Instance().GetTraceID());
            observed->sawPoolThread |= std::this_thread::get_id() != callerThread;
            observed->cv.notify_all();
            EXPECT_TRUE(observed->cv.wait_for(lock, std::chrono::seconds(10), [observed, groupCount] {
                return observed->traces.size() == static_cast<size_t>(groupCount);
            }));
            return Status(K_RPC_UNAVAILABLE, "injected recovery failure");
        });
        apis.emplace_back(api);
        workerMasterApiManager_->SetApi(masterAddr, api);
    }
    std::vector<std::string> failedIds;
    if (path == 0) {
        failedIds = manager.RecoverMetadataWithSummary(keys, "", true).failedIds;
    } else if (path == 1) {
        failedIds = manager.RecoverMetadataWithSummary(metas).failedIds;
    } else {
        DS_ASSERT_NOT_OK(manager.RecoverMetadata(metas, failedIds));
    }
    EXPECT_THAT(failedIds, UnorderedElementsAreArray(keys));
    ASSERT_EQ(observed->traces.size(), static_cast<size_t>(groupCount));
    EXPECT_FALSE(observed->traces.front().empty());
    for (const auto &trace : observed->traces) {
        EXPECT_EQ(trace, observed->traces.front());
        if (parentMode != 0) {
            EXPECT_EQ(trace, "recovery-parent");
        }
    }
    EXPECT_EQ(observed->sawPoolThread, groupCount > 1);
    const auto poolSize = Parallel::ParallelThreadPool::Instance()->GetThreadNum();
    auto ready = std::make_shared<std::atomic<int>>(0);
    std::vector<std::future<void>> probes;
    for (int index = 0; index < poolSize; ++index) {
        auto done = std::make_shared<std::promise<void>>();
        probes.emplace_back(done->get_future());
        Parallel::ParallelThreadPool::Instance()->LocalSubmit([ready, done, poolSize] {
            EXPECT_EQ(GetActiveRequestContext(), nullptr);
            EXPECT_TRUE(Trace::Instance().GetTraceID().empty());
            EXPECT_FALSE(Trace::Instance().IsRequestLogTrace());
            ++*ready;
            const auto deadline = std::chrono::steady_clock::now() + std::chrono::seconds(10);
            while (ready->load() < poolSize && std::chrono::steady_clock::now() < deadline) {
                std::this_thread::yield();
            }
            EXPECT_EQ(ready->load(), poolSize);
            done->set_value();
        });
    }
    for (auto &probe : probes) {
        probe.get();
    }
}

TEST_P(RecoveryTraceTest, PropagatesTraceId)
{
    CheckRecoveryTraceId();
}

TEST_P(RecoveryTraceTest, PropagatesTraceIdFromBthread)
{
    bthread_t thread;
    ASSERT_EQ(bthread_start_background(&thread, nullptr, [](void *self) -> void * {
        static_cast<RecoveryTraceTest *>(self)->CheckRecoveryTraceId();
        return nullptr;
    }, this), 0);
    ASSERT_EQ(bthread_join(thread, nullptr), 0);
}

INSTANTIATE_TEST_SUITE_P(RecoveryPaths, RecoveryTraceTest,
                        ::testing::Combine(::testing::Values(0, 1, 2), ::testing::Values(0, 1, 2),
                                           ::testing::Values(1, 2)));

TEST_F(MetaDataRecoveryManagerTest, RecoverMetadataBatchSizeShouldNotExceed500)
{
    constexpr size_t totalObjects = 1201;
    std::vector<std::string> objectKeys;
    objectKeys.reserve(totalObjects);
    for (size_t i = 0; i < totalObjects; ++i) {
        auto objectKey = "recovery_obj_" + std::to_string(i);
        AddObject(objectKey);
        objectKeys.emplace_back(std::move(objectKey));
    }

    HostPort masterAddr("127.0.0.1", 18501);
    auto workerMasterApi = std::make_shared<TestWorkerMasterOCApi>(masterAddr, localAddress_);
    workerMasterApiManager_->SetApi(masterAddr, workerMasterApi);

    auto result = manager_->SendRecoverRequest(masterAddr, objectKeys);
    DS_ASSERT_OK(result.status);
    EXPECT_TRUE(result.failedIds.empty());

    const auto &batchSizes = workerMasterApi->GetBatchSizes();
    ASSERT_THAT(batchSizes, ElementsAre(500, 500, 201));
    for (const auto isRecovered : workerMasterApi->GetIsRecoveredFlags()) {
        EXPECT_TRUE(isRecovered);
    }
}

TEST_F(MetaDataRecoveryManagerTest, RecoverMetadataShouldReturnAllFailedIdsWhenMasterUnreachable)
{
    std::vector<std::string> objectKeys{ "obj_failed_1", "obj_failed_2", "obj_failed_3" };
    for (const auto &objectKey : objectKeys) {
        AddObject(objectKey);
    }

    HostPort unreachableMaster("127.0.0.1", 18502);
    auto result = manager_->SendRecoverRequest(unreachableMaster, objectKeys);
    DS_ASSERT_NOT_OK(result.status);
    EXPECT_EQ(result.status.GetCode(), K_RPC_UNAVAILABLE);
    EXPECT_EQ(result.failedIds.size(), objectKeys.size());
}

TEST_F(MetaDataRecoveryManagerTest, StrictRecoveryReportsOnlyRejectedKeys)
{
    const std::vector<std::string> objectKeys{ "recovered", "rejected" };
    for (const auto &objectKey : objectKeys) {
        AddObject(objectKey);
    }
    HostPort masterAddr("127.0.0.1", 18501);
    auto api = std::make_shared<TestWorkerMasterOCApi>(masterAddr, localAddress_);
    api->SetPushHandler([](master::PushMetaToMasterReqPb &req, master::PushMetaToMasterRspPb &rsp) {
        EXPECT_TRUE(req.report_recovery_errors());
        rsp.set_recovery_errors_reported(true);
        rsp.add_failed_object_keys("rejected");
        return Status::OK();
    });
    workerMasterApiManager_->SetApi(masterAddr, api);

    auto result = manager_->SendRecoverRequest(masterAddr, objectKeys, true);

    DS_EXPECT_OK(result.status);
    EXPECT_THAT(result.failedIds, ElementsAre("rejected"));
    EXPECT_EQ(result.recoveredCount, 1U);
}

TEST_F(MetaDataRecoveryManagerTest, StrictRecoveryRejectsLegacyReceiverWithoutAcknowledgement)
{
    const std::vector<std::string> objectKeys{ "legacy-a", "legacy-b" };
    for (const auto &objectKey : objectKeys) {
        AddObject(objectKey);
    }
    HostPort masterAddr("127.0.0.1", 18501);
    auto api = std::make_shared<TestWorkerMasterOCApi>(masterAddr, localAddress_);
    api->SetPushHandler([](master::PushMetaToMasterReqPb &req, master::PushMetaToMasterRspPb &) {
        EXPECT_TRUE(req.report_recovery_errors());
        return Status::OK();
    });
    workerMasterApiManager_->SetApi(masterAddr, api);

    auto result = manager_->SendRecoverRequest(masterAddr, objectKeys, true);

    EXPECT_EQ(result.status.GetCode(), K_TRY_AGAIN);
    EXPECT_THAT(result.failedIds, UnorderedElementsAreArray(objectKeys));
    EXPECT_EQ(result.recoveredCount, 0U);
}

TEST_F(MetaDataRecoveryManagerTest, StrictRecoveryRejectsUnknownFailureKey)
{
    const std::vector<std::string> objectKeys{ "requested" };
    AddObject(objectKeys.front());
    HostPort masterAddr("127.0.0.1", 18501);
    auto api = std::make_shared<TestWorkerMasterOCApi>(masterAddr, localAddress_);
    api->SetPushHandler([](master::PushMetaToMasterReqPb &, master::PushMetaToMasterRspPb &rsp) {
        rsp.set_recovery_errors_reported(true);
        rsp.add_failed_object_keys("not-requested");
        return Status::OK();
    });
    workerMasterApiManager_->SetApi(masterAddr, api);

    auto result = manager_->SendRecoverRequest(masterAddr, objectKeys, true);

    EXPECT_EQ(result.status.GetCode(), K_RUNTIME_ERROR);
    EXPECT_THAT(result.failedIds, ElementsAre("requested"));
    EXPECT_EQ(result.recoveredCount, 0U);
}

TEST_F(MetaDataRecoveryManagerTest, RecoverLocalEntries)
{
    std::vector<ObjectMetaPb> recoverMetas;
    recoverMetas.emplace_back(BuildRecoverMeta("obj_l2", WriteMode::WRITE_THROUGH_L2_CACHE, "127.0.0.1:18501"));
    recoverMetas.emplace_back(BuildRecoverMeta("obj_mem_only", WriteMode::NONE_L2_CACHE));

    std::vector<std::string> recoveredObjectKeys;
    DS_ASSERT_OK(manager_->RecoverLocalEntries(recoverMetas, recoveredObjectKeys));
    ASSERT_EQ(recoveredObjectKeys, std::vector<std::string>({ "obj_l2" }));

    std::shared_ptr<SafeObjType> entry;
    DS_ASSERT_OK(objectTable_->Get("obj_l2", entry));
    ASSERT_TRUE(entry->RLock().IsOk());
    EXPECT_EQ((*entry)->GetDataSize(), 2048);
    EXPECT_EQ((*entry)->GetCreateTime(), 9);
    EXPECT_EQ((*entry)->GetLifeState(), ObjectLifeState::OBJECT_PUBLISHED);
    EXPECT_EQ((*entry)->GetMetadataSize(), 128);
    EXPECT_EQ((*entry)->GetAddress(), "127.0.0.1:18500");
    EXPECT_TRUE((*entry)->stateInfo.IsPrimaryCopy());
    EXPECT_FALSE((*entry)->stateInfo.IsCacheInvalid());
    EXPECT_FALSE((*entry)->stateInfo.IsIncomplete());
    EXPECT_TRUE((*entry)->HasL2Cache());
    entry->RUnlock();

    std::shared_ptr<SafeObjType> skippedEntry;
    EXPECT_EQ(objectTable_->Get("obj_mem_only", skippedEntry).GetCode(), K_NOT_FOUND);
}

TEST_F(MetaDataRecoveryManagerTest, RecoverLocalEntriesLoadsPayloadIntoMemory)
{
    std::vector<ObjectMetaPb> recoverMetas;
    recoverMetas.emplace_back(BuildRecoverMeta("tenant/payload_obj", WriteMode::WRITE_THROUGH_L2_CACHE));
    auto content = std::make_shared<std::stringstream>();
    const std::string expected = "payload_for_restart_recovery";
    (*content) << expected;
    std::unordered_map<std::string, std::shared_ptr<std::stringstream>> recoveredContents{
        { "tenant/payload_obj", content }
    };

    std::vector<std::string> recoveredObjectKeys;
    DS_ASSERT_OK(manager_->RecoverLocalEntries(recoverMetas, recoveredContents, recoveredObjectKeys));
    ASSERT_EQ(recoveredObjectKeys, std::vector<std::string>({ "tenant/payload_obj" }));

    std::shared_ptr<SafeObjType> entry;
    DS_ASSERT_OK(objectTable_->Get("tenant/payload_obj", entry));
    ASSERT_TRUE(entry->RLock().IsOk());
    ASSERT_NE((*entry)->GetShmUnit(), nullptr);
    ASSERT_EQ((*entry)->GetDataSize(), expected.size());
    ASSERT_FALSE((*entry)->stateInfo.IsCacheInvalid());
    auto *data = static_cast<const char *>((*entry)->GetShmUnit()->GetPointer()) + (*entry)->GetMetadataSize();
    EXPECT_EQ(std::string(data, expected.size()), expected);
    entry->RUnlock();
}

// Metadata persisted before the shared-disk cut carries config.cache_type=1 (ConfigPb field 4, now
// reserved). Recovery must parse those bytes cleanly and treat the object as an ordinary memory entry.
TEST_F(MetaDataRecoveryManagerTest, RecoverLocalEntriesNormalizesLegacyCacheType)
{
    ObjectMetaPb meta = BuildRecoverMeta("tenant/legacy_cache_type", WriteMode::WRITE_THROUGH_L2_CACHE);
    std::string configBytes = meta.config().SerializeAsString();
    configBytes.push_back('\x20');  // tag: ConfigPb field 4, varint
    configBytes.push_back('\x01');  // legacy cache_type value (disk)
    ASSERT_TRUE(meta.mutable_config()->ParseFromString(configBytes));

    std::vector<ObjectMetaPb> recoverMetas{ meta };
    std::vector<std::string> recoveredObjectKeys;
    DS_ASSERT_OK(manager_->RecoverLocalEntries(recoverMetas, recoveredObjectKeys));
    ASSERT_EQ(recoveredObjectKeys, std::vector<std::string>({ "tenant/legacy_cache_type" }));

    std::shared_ptr<SafeObjType> entry;
    DS_ASSERT_OK(objectTable_->Get("tenant/legacy_cache_type", entry));
    ASSERT_TRUE(entry->RLock().IsOk());
    EXPECT_TRUE((*entry)->HasL2Cache());
    EXPECT_TRUE((*entry)->stateInfo.IsPrimaryCopy());
    EXPECT_FALSE((*entry)->stateInfo.IsCacheInvalid());
    entry->RUnlock();
}

TEST_F(MetaDataRecoveryManagerTest, RecoverLocalEntriesSkipsOlderMetaWhenLocalEntryIsNewer)
{
    const std::string objectKey = "tenant/newer_local_obj";
    constexpr uint64_t newerVersion = 10;
    constexpr uint64_t newerDataSize = 4096;
    AddObject(objectKey, newerVersion, newerDataSize);

    auto oldMeta = BuildRecoverMeta(objectKey, WriteMode::WRITE_THROUGH_L2_CACHE);
    oldMeta.set_version(newerVersion - 1);
    oldMeta.set_data_size(2048);
    auto oldContent = std::make_shared<std::stringstream>();
    (*oldContent) << "old_payload";
    std::unordered_map<std::string, std::shared_ptr<std::stringstream>> recoveredContents{
        { objectKey, oldContent }
    };

    std::vector<std::string> recoveredObjectKeys;
    DS_ASSERT_OK(manager_->RecoverLocalEntries({ oldMeta }, recoveredContents, recoveredObjectKeys));
    EXPECT_TRUE(recoveredObjectKeys.empty());

    std::shared_ptr<SafeObjType> entry;
    DS_ASSERT_OK(objectTable_->Get(objectKey, entry));
    ASSERT_TRUE(entry->RLock().IsOk());
    EXPECT_EQ((*entry)->GetCreateTime(), newerVersion);
    EXPECT_EQ((*entry)->GetDataSize(), newerDataSize);
    EXPECT_TRUE((*entry)->stateInfo.IsPrimaryCopy());
    entry->RUnlock();
}

class MetadataRecoverySelectorTest : public CommonTest {
public:
    void SetUp() override
    {
        CommonTest::SetUp();
        objectTable_ = std::make_shared<ObjectTable>();
        selector_ = std::make_unique<MetadataRecoverySelector>(objectTable_);
    }

    void AddObject(const std::string &objectKey, WriteMode writeMode)
    {
        auto obj = std::make_unique<ObjCacheShmUnit>();
        obj->modeInfo.SetWriteMode(writeMode);
        obj->stateInfo.SetDataFormat(DataFormat::BINARY);
        obj->SetLifeState(ObjectLifeState::OBJECT_PUBLISHED);
        DS_ASSERT_OK(objectTable_->Insert(objectKey, std::move(obj)));
    }

protected:
    std::shared_ptr<ObjectTable> objectTable_;
    std::unique_ptr<MetadataRecoverySelector> selector_;
};

TEST_F(MetadataRecoverySelectorTest, NamedSelectionsPreserveTopologyAndQuickRestartScopes)
{
    AddObject("mem_only", WriteMode::NONE_L2_CACHE);
    AddObject("l2_obj", WriteMode::WRITE_THROUGH_L2_CACHE);

    std::vector<std::string> objectKeys;
    selector_->SelectWithoutL2Cache([](const std::string &) { return true; }, objectKeys);
    std::sort(objectKeys.begin(), objectKeys.end());
    ASSERT_THAT(objectKeys, ElementsAre("mem_only"));

    objectKeys.clear();
    selector_->SelectAll([](const std::string &) { return true; }, objectKeys);
    std::sort(objectKeys.begin(), objectKeys.end());
    ASSERT_THAT(objectKeys, ElementsAre("l2_obj", "mem_only"));
}

TEST_F(MetadataRecoverySelectorTest, SelectionRequestShouldPreserveInputAndValidateRanges)
{
    ClearDataReqPb req;
    auto *range = req.add_ranges();
    range->set_from(10);
    range->set_end(20);
    auto selectReq = MetadataRecoverySelector::BuildSelectionRequest(req);
    ASSERT_FALSE(selectReq.Empty());
    ASSERT_EQ(selectReq.ranges.size(), 1);
    EXPECT_EQ(selectReq.ranges[0].first, 10);
    EXPECT_EQ(selectReq.ranges[0].second, 20);
    std::vector<std::string> objectKeys;
    auto status = selector_->Select(selectReq, objectKeys);
    DS_ASSERT_OK(status);
    EXPECT_TRUE(objectKeys.empty());

    MetadataRecoverySelector::SelectionRequest emptyReq;
    status = selector_->Select(emptyReq, objectKeys);
    DS_ASSERT_NOT_OK(status);
    EXPECT_EQ(status.GetCode(), K_INVALID);
}

}  // namespace ut
}  // namespace datasystem
