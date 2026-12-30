/**
 * Copyright (c) Huawei Technologies Co., Ltd. 2024. All rights reserved.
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
 * Description: Test interface to HashRingHealthCheck
 */

#include "datasystem/common/util/uuid_generator.h"
#include "datasystem/worker/object_cache/service/worker_oc_service_append_impl.h"

#include <atomic>
#include <chrono>
#include <cstddef>
#include <cstdint>
#include <functional>
#include <future>
#include <iterator>
#include <list>
#include <map>
#include <memory>
#include <set>
#include <string>
#include <thread>
#include <unordered_map>
#include <unordered_set>
#include <vector>

#include <gmock/gmock.h>
#include <gtest/gtest.h>

#include "securec.h"

#include "ut/common.h"
#include "eviction_manager_common.h"
#include "../../../common/binmock/binmock.h"
#include "cluster/test_port_allocator.h"
#include "datasystem/common/inject/inject_point.h"
#include "datasystem/common/perf/perf_manager.h"
#include "datasystem/common/object_cache/shm_guard.h"
#include "datasystem/common/flags/common_flags.h"
#include "datasystem/common/flags/eviction_heat.h"
#include "datasystem/common/shared_memory/allocator.h"
#include "datasystem/common/util/format.h"
#include "datasystem/common/util/raii.h"
#include "datasystem/common/util/net_util.h"
#include "datasystem/common/util/timer.h"
#include "datasystem/protos/worker_object.pb.h"
#include "datasystem/cluster/routing/placement_facade.h"
#include "datasystem/utils/status.h"
#include "datasystem/worker/object_cache/async_send_manager.h"
#include "datasystem/worker/object_cache/obj_cache_shm_unit.h"
#include "datasystem/worker/object_cache/object_endpoint_policy.h"
#include "datasystem/worker/object_cache/service/service_execution_policy.h"
#define private public
#include "datasystem/worker/object_cache/service/worker_oc_service_get_impl.h"
#undef private
#include "datasystem/worker/object_cache/service/worker_oc_service_migrate_impl.h"
#include "datasystem/worker/object_cache/spill/worker_oc_spill.h"
#include "datasystem/worker/object_cache/worker_request_manager.h"
#include "tests/ut/worker/object_cache/test_placement_facade.h"

DS_DECLARE_string(spill_directory);
DS_DECLARE_string(spill_io_mode);
DS_DECLARE_uint64(spill_size_limit);
DS_DECLARE_uint32(arena_per_tenant);
DS_DECLARE_uint32(data_migrate_rate_limit_mb);
DS_DECLARE_uint32(max_client_num);
DS_DECLARE_string(eviction_strategy);
DS_DECLARE_double(eviction_heat_initial_counter);
DS_DECLARE_uint32(eviction_heat_max_counter);
DS_DECLARE_int64(batch_get_threshold_mb);
DS_DECLARE_bool(enable_l2_cache_fallback);

using namespace ::testing;
using namespace datasystem::object_cache;
using namespace datasystem::worker;

namespace datasystem {
namespace ut {

constexpr int64_t K_INJECT_WAIT_POLL_MS = 1;
constexpr int64_t REMOTE_GET_CLEANUP_TIMEOUT_MS = 1'000;
bool WaitForInjectPointExecuteCount(const std::string &name, uint64_t expectedCount,
                                    std::chrono::milliseconds timeout)
{
    auto deadline = std::chrono::steady_clock::now() + timeout;
    while (std::chrono::steady_clock::now() < deadline) {
        if (inject::GetExecuteCount(name) >= expectedCount) {
            return true;
        }
        std::this_thread::sleep_for(std::chrono::milliseconds(K_INJECT_WAIT_POLL_MS));
    }
    return inject::GetExecuteCount(name) >= expectedCount;
}

using MigrateTestPlacementFacade = TestPlacementFacade;

#define RETURN_UNSUPPORTED_MASTER_API(method, ...)                                      \
    Status method(__VA_ARGS__) override                                                \
    {                                                                                  \
        return Status(K_RUNTIME_ERROR, "unsupported test master API: " #method);        \
    }

class MigrateTestWorkerMasterOCApi : public worker::WorkerMasterOCApi {
public:
    MigrateTestWorkerMasterOCApi(const HostPort &masterAddr, const HostPort &localAddr)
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
    Status CreateMultiCopyMeta(master::CreateMultiCopyMetaReqPb &req, master::CreateMultiCopyMetaRspPb &rsp) override
    {
        if (createMultiCopyMeta_) {
            return createMultiCopyMeta_(req, rsp);
        }
        return Status(K_RUNTIME_ERROR, "unsupported test master API: CreateMultiCopyMeta");
    }
    Status QueryMeta(master::QueryMetaReqPb &req, uint64_t subTimeout, master::QueryMetaRspPb &rsp,
                     std::vector<RpcMessage> &payloads) override
    {
        if (queryMeta_) {
            return queryMeta_(req, subTimeout, rsp, payloads);
        }
        return Status(K_RUNTIME_ERROR, "unsupported test master API: QueryMeta");
    }
    Status RemoveMeta(master::RemoveMetaReqPb &req, master::RemoveMetaRspPb &rsp) override
    {
        if (removeMeta_) {
            return removeMeta_(req, rsp);
        }
        return Status(K_RUNTIME_ERROR, "unsupported test master API: RemoveMeta");
    }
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
    RETURN_UNSUPPORTED_MASTER_API(PushMetadataToMaster, master::PushMetaToMasterReqPb &,
                                  master::PushMetaToMasterRspPb &)
    RETURN_UNSUPPORTED_MASTER_API(Expire, master::ExpireReqPb &, master::ExpireRspPb &)
    RETURN_UNSUPPORTED_MASTER_API(ReconcileMembershipChange, master::ReconciliationQueryPb &,
                                  master::ReconciliationRspPb &)

    std::string GetHostPort() override
    {
        return masterAddr_.ToString();
    }

    std::function<Status(master::CreateMultiCopyMetaReqPb &, master::CreateMultiCopyMetaRspPb &)>
        createMultiCopyMeta_;
    std::function<Status(master::RemoveMetaReqPb &, master::RemoveMetaRspPb &)> removeMeta_;
    std::function<Status(master::ReplacePrimaryReqPb &, master::ReplacePrimaryRspPb &)> replacePrimary_;
    std::function<Status(master::QueryMetaReqPb &, uint64_t, master::QueryMetaRspPb &, std::vector<RpcMessage> &)>
        queryMeta_;
    std::function<Status(master::PureQueryMetaReqPb &, master::PureQueryMetaRspPb &)> pureQueryMeta_;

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
    Status ReplacePrimary(master::ReplacePrimaryReqPb &req, master::ReplacePrimaryRspPb &rsp) override
    {
        if (replacePrimary_) {
            return replacePrimary_(req, rsp);
        }
        return Status(K_RUNTIME_ERROR, "unsupported test master API: ReplacePrimary");
    }
    Status PureQueryMeta(master::PureQueryMetaReqPb &req, master::PureQueryMetaRspPb &rsp) override
    {
        if (pureQueryMeta_) {
            return pureQueryMeta_(req, rsp);
        }
        return Status(K_RUNTIME_ERROR, "unsupported test master API: PureQueryMeta");
    }
    RETURN_UNSUPPORTED_MASTER_API(BatchExists, master::BatchExistsReqPb &, master::BatchExistsRspPb &)
    RETURN_UNSUPPORTED_MASTER_API(CheckObjectDataLocation, master::CheckObjectDataLocationReqPb &,
                                  master::CheckObjectDataLocationRspPb &)
    RETURN_UNSUPPORTED_MASTER_API(RollbackMultiMeta, master::RollbackMultiMetaReqPb &,
                                  master::RollbackMultiMetaRspPb &)
    RETURN_UNSUPPORTED_MASTER_API(GetMetaInfo, GetMetaInfoReqPb &, GetMetaInfoRspPb &)

private:
    HostPort masterAddr_;
};

#undef RETURN_UNSUPPORTED_MASTER_API

class MigrateTestWorkerMasterApiManager : public worker::WorkerMasterApiManagerBase<worker::WorkerMasterOCApi> {
public:
    MigrateTestWorkerMasterApiManager(HostPort &workerAddr, const worker::MetadataRouteResolver &metadataRoute)
        : WorkerMasterApiManagerBase<worker::WorkerMasterOCApi>(workerAddr, metadataRoute)
    {
    }

    std::shared_ptr<worker::WorkerMasterOCApi> CreateWorkerMasterApi(const HostPort &masterAddress) override
    {
        auto iter = apiByAddr_.find(masterAddress.ToString());
        return iter == apiByAddr_.end() ? defaultApi_ : iter->second;
    }

    Status GetWorkerMasterApi(const HostPort &masterAddress, std::shared_ptr<worker::WorkerMasterOCApi> &api) override
    {
        api = CreateWorkerMasterApi(masterAddress);
        CHECK_FAIL_RETURN_STATUS(api != nullptr, K_RUNTIME_ERROR, "test worker master API is not configured");
        return Status::OK();
    }

    std::shared_ptr<worker::WorkerMasterOCApi> GetWorkerMasterApi(const HostPort &masterAddress) override
    {
        std::shared_ptr<worker::WorkerMasterOCApi> api;
        LOG_IF_ERROR(GetWorkerMasterApi(masterAddress, api), "GetWorkerMasterApi failed");
        return api;
    }

    void SetDefaultApi(const std::shared_ptr<worker::WorkerMasterOCApi> &api)
    {
        defaultApi_ = api;
    }

    void SetApi(const HostPort &masterAddress, const std::shared_ptr<worker::WorkerMasterOCApi> &api)
    {
        apiByAddr_[masterAddress.ToString()] = api;
    }

private:
    std::shared_ptr<worker::WorkerMasterOCApi> defaultApi_;
    std::unordered_map<std::string, std::shared_ptr<worker::WorkerMasterOCApi>> apiByAddr_;
};

using PrimarySwitchOutcome = WorkerOcServiceMigrateImpl::PrimarySwitchOutcome;

class TestWorkerOcServiceMigrateImpl : public WorkerOcServiceMigrateImpl {
public:
    using WorkerOcServiceMigrateImpl::WorkerOcServiceMigrateImpl;

    void SetEvictionManager(std::shared_ptr<WorkerOcEvictionManager> manager)
    {
        evictionManager_ = std::move(manager);
    }

    void SetAsyncSendManager(std::shared_ptr<AsyncSendManager> manager)
    {
        asyncSendManager_ = std::move(manager);
    }
};

class MigrateDataServiceTest : public CommonTest, public EvictionManagerCommon {
public:
    void SetUp() override
    {
        CommonTest::SetUp();
        Init();
        const uint64_t memSize = 32 * 1024ul * 1024ul;
        FLAGS_arena_per_tenant = 1;
        allocator_ = datasystem::memory::Allocator::Instance();
        allocator_->Init(memSize);
        FLAGS_spill_directory = "./spill" + GetStringUuid();
        FLAGS_spill_size_limit = memSize;
        DS_ASSERT_OK(WorkerOcSpill::Instance()->Init());
    }

    void TearDown() override
    {
        RELEASE_STUBS
        impl_.reset();
        threadPool_.reset();
        rateController_.reset();
        evictionManager_.reset();
        workerMasterApiManager_.reset();
        objectTable_.reset();
        WorkerOcSpill::Instance()->ResetForTest();
        allocator_->ResetForTest();
        allocator_ = nullptr;
        FLAGS_eviction_strategy = "clock";
        RefreshHeatFactors();
        CommonTest::TearDown();
    }

    WorkerOcServiceCrudParam MigrationParam()
    {
        return WorkerOcServiceCrudParam{
            .workerMasterApiManager = workerMasterApiManager_,
            .workerRequestManager = requestManager_,
            .memoryRefTable = nullptr,
            .objectTable = objectTable_,
            .evictionManager = nullptr,
            .workerDevOcManager = nullptr,
            .asyncPersistenceDelManager = nullptr,
            .asyncSendManager = nullptr,
            .kvEventPublisher = {},
            .metadataSize = 0,
            .persistenceApi = nullptr,
            .metadataRouteResolver = &metadataRoute_,
            .endpointPolicy = nullptr,
            .exitRequested = &localExiting_,
            .metadataRpcObserver = {},
            .allowDirectoryLag = false,
            .metadataRpcFailureReported = {} };
    }

    template <typename Response>
    static void CheckAppendOom(const Status &rc, const Response &rsp, const std::unordered_set<std::string> &failed,
                               bool confirmed)
    {
        EXPECT_EQ(rc.GetCode(), confirmed ? K_OK : K_OUT_OF_MEMORY);
        EXPECT_EQ(rsp.remain_bytes(), 0U);
        EXPECT_EQ(rsp.limit_rate(), 0U);
        EXPECT_EQ(failed.count("key0"), confirmed ? 0U : 1U);
        EXPECT_EQ(failed.count("key1"), 1U);
        EXPECT_EQ(failed.count("key2"), 1U);
    }

    void CompleteEmptyAppends(const std::vector<std::string> &keys, std::unordered_set<std::string> &failed)
    {
        ScopedRequestContext ctx;
        GetRequestContext()->reqTimeoutDuration.Init(10'000);
        auto param = MigrationParam();
        WorkerOcServiceAppendImpl append(param, localAddress_);
        WorkerOcServiceMigrateImpl receiver(param, threadPool_, localAddress_.ToString(), rateController_, &append);
        const std::string source = "127.0.0.1:18889";
        QueryMetaMap metas;
        std::vector<AppendTarget> targets;
        for (const auto &key : keys) {
            auto object = std::make_unique<ObjCacheShmUnit>();
            object->SetAppend();
            object->SetCreateTime(1);
            object->SetAddress(source);
            object->SetLifeState(ObjectLifeState::OBJECT_INVALID);
            object->stateInfo.SetMigrationUnconfirmed(true);
            auto entry = std::make_shared<SafeObjType>(std::move(object));
            targets.push_back({ key, 1, 0, 8, entry, true });
        }
        receiver.CompleteAppendBatch(targets, { source, metas, failed });
    }

    void Init()
    {
        objectTable_ = std::make_shared<ObjectTable>();
        workerMasterApiManager_ = std::make_shared<MigrateTestWorkerMasterApiManager>(localAddress_, metadataRoute_);
        auto param = MigrationParam();
        threadPool_ = std::make_shared<ThreadPool>(MEMCOPY_THREAD_NUM);
        rateController_ =
            std::make_shared<MigrateDataRateController>(FLAGS_data_migrate_rate_limit_mb * 1024ul * 1024ul);
        impl_ = std::make_shared<TestWorkerOcServiceMigrateImpl>(param, threadPool_, "127.0.0.1:18888",
                                                                 rateController_);
        TimerQueue::GetInstance()->Initialize();
    }

    uint64_t GetMetaSize(uint64_t dataSize)
    {
        constexpr uint64_t defaultMetaSize = 10;
        return WorkerOcServiceCrudCommonApi::CanTransferByShm(dataSize) ? defaultMetaSize : 0;
    }

    Status CreateObject(const std::string &objectKey, uint64_t dataSize,
                        WriteMode writeMode = WriteMode::NONE_L2_CACHE, bool primaryCopy = true)
    {
        CHECK_FAIL_RETURN_STATUS(!objectTable_->Contains(objectKey), StatusCode::K_DUPLICATED, "object exist");
        const uint64_t metaSize = GetMetaSize(dataSize);
        const uint64_t needSize = dataSize + metaSize;

        auto ptr = std::make_unique<object_cache::ObjCacheShmUnit>();
        auto shmUnit = std::make_shared<ShmUnit>();
        RETURN_IF_NOT_OK(shmUnit->AllocateMemory("", needSize, false));
        if (metaSize > 0) {
            auto ret = memset_s(shmUnit->GetPointer(), metaSize, 0, metaSize);
            if (ret != EOK) {
                RETURN_STATUS_LOG_ERROR(K_RUNTIME_ERROR,
                                        FormatString("[ObjectKey %s] Memset failed, errno: %d", objectKey, ret));
            }
        }
        ptr->SetShmUnit(shmUnit);
        ptr->SetDataSize(dataSize);
        ptr->SetMetadataSize(metaSize);
        ptr->SetCreateTime(1);
        ptr->SetLifeState(ObjectLifeState::OBJECT_PUBLISHED);

        ptr->modeInfo.SetWriteMode(writeMode);
        ptr->stateInfo.SetDataFormat(DataFormat::BINARY);
        ptr->stateInfo.SetPrimaryCopy(primaryCopy);
        ptr->stateInfo.SetSpillState(false);

        objectTable_->Insert(objectKey, std::move(ptr));
        return Status::OK();
    }

    MigrateDataReqPb MakeSpillReqWithObjects(const std::string &prefix, uint32_t count, uint64_t version = 1)
    {
        MigrateDataReqPb req;
        req.set_worker_addr("127.0.0.1:18481");
        req.set_type(MigrateType::SPILL);
        for (uint32_t i = 0; i < count; ++i) {
            const std::string objectKey = prefix + std::to_string(i);
            auto ptr = std::make_unique<object_cache::ObjCacheShmUnit>();
            ptr->SetCreateTime(version);
            ptr->SetLifeState(ObjectLifeState::OBJECT_PUBLISHED);
            ptr->modeInfo.SetWriteMode(WriteMode::NONE_L2_CACHE);
            ptr->stateInfo.SetDataFormat(DataFormat::BINARY);
            ptr->stateInfo.SetPrimaryCopy(true);
            ptr->stateInfo.SetSpillState(false);
            auto insertStatus = objectTable_->Insert(objectKey, std::move(ptr));
            EXPECT_EQ(insertStatus.GetCode(), StatusCode::K_OK) << "Insert failed for " << objectKey;
            auto *info = req.add_objects();
            info->set_object_key(objectKey);
            info->set_version(version);
            info->set_data_size(1);
        }
        return req;
    }

    static std::unordered_set<std::string> MakeExpectedKeys(const std::string &prefix, uint32_t count)
    {
        std::unordered_set<std::string> keys;
        for (uint32_t i = 0; i < count; ++i) {
            keys.emplace(prefix + std::to_string(i));
        }
        return keys;
    }

    void SetMemoryAvailable(bool available)
    {
        BINEXPECT_CALL(&WorkerOcServiceMigrateImpl::IsMemoryAvailable, (_, _)).WillRepeatedly(Return(available));
    }

    void SetSpillAvailable(bool available)
    {
        BINEXPECT_CALL(&WorkerOcServiceMigrateImpl::IsSpillAvaialble, (_)).WillRepeatedly(Return(available));
    }

    void MockQueryMasterMetadataHit(const std::string &objectKey)
    {
        BINEXPECT_CALL(&WorkerOcServiceMigrateImpl::QueryMasterMetadata, (_, _, _))
            .Times(1)
            .WillOnce(Invoke([objectKey](const std::unordered_set<std::string> &keys, QueryMetaMap &metas,
                                         std::unordered_set<std::string> &failedIds) {
                EXPECT_THAT(keys, Contains(objectKey));
                master::QueryMetaInfoPb queryMeta;
                queryMeta.mutable_meta()->set_object_key(objectKey);
                queryMeta.mutable_meta()->set_version(1);
                queryMeta.mutable_meta()->set_data_size(1);
                metas.emplace(objectKey, std::move(queryMeta));
                (void)failedIds;
                return Status::OK();
            }));
    }

    void EnableHeatEviction()
    {
        FLAGS_eviction_strategy = "heat";
        FLAGS_eviction_heat_initial_counter = 2.0;
        FLAGS_eviction_heat_max_counter = 32;
        RefreshHeatFactors();
        evictionManager_ = std::make_shared<WorkerOcEvictionManager>(
            objectTable_, HostPort("127.0.0.1:18888"), HostPort("127.0.0.1:18889"), metadataRoute_);
        impl_->SetEvictionManager(evictionManager_);
    }

    void CreateObjects(const std::string &prefix, uint64_t dataSize, uint32_t count, uint64_t version, bool needCreate,
                       bool needLock, MigrateDataReqPb &req)
    {
        for (uint32_t i = 0; i < count; ++i) {
            std::string objectKey = prefix + std::to_string(i);
            if (needCreate) {
                DS_ASSERT_OK(CreateObject(objectKey, dataSize));
                if (needLock) {
                    std::shared_ptr<SafeObjType> entry;
                    DS_ASSERT_OK(objectTable_->Get(objectKey, entry));
                    DS_ASSERT_OK(entry->WLock());
                }
            }

            auto info = req.add_objects();
            info->set_object_key(objectKey);
            info->set_version(version);
            info->set_data_size(dataSize);
        }
    }

    uint64_t GetMetadatSize() const
    {
        constexpr int alignment = 0x8;
        // Worker set lockId_ = 0(shm_guard), so we need client_nums + 1 bits slot.
        uint64_t metadataSize = FLAGS_max_client_num == 0 ? 0 : FLAGS_max_client_num / alignment + 1;
        metadataSize += sizeof(uint32_t) + sizeof(char);
        auto alignCeiling = [](uintptr_t addr, uintptr_t alignment) {
            return (addr + alignment - 1) & ~(alignment - 1);
        };
        metadataSize = alignCeiling(metadataSize, 0x40);
        return metadataSize;
    }

    void RouteObjectKeysByMasterHostPort2(const std::unordered_set<std::string> &objectKeys)
    {
        placement_.Clear();
        size_t size = objectKeys.size();
        size_t count = 0;
        size_t batch = 3;
        for (const auto &id : objectKeys) {
            HostPort masterAddr;
            if (count < size / batch) {
                masterAddr.ParseString("127.0.0.1:18481");
            } else if (count < (size / batch * 2)) {
                masterAddr.ParseString("127.0.0.1:18482");
            } else {
                masterAddr.ParseString("127.0.0.1:18483");
            }
            placement_.SetOwner(id, masterAddr);
            count++;
        }
    }

    void VerifyRequestHoldsMigrationAdmission(const std::string &injectPoint, std::function<Status()> request)
    {
        constexpr std::chrono::seconds schedulingTimeout(1);
        constexpr std::chrono::seconds closeBudget(2);
        constexpr std::chrono::milliseconds observationWindow(50);
        // Block the RPC at the afterAdmission inject point so the test can assert
        // that CloseIncomingMigrationAdmissionAndWait waits while admission is held.
        DS_ASSERT_OK(inject::Set(injectPoint, "pause()"));
        auto requestFuture = std::async(std::launch::async, std::move(request));
        // Wait until the RPC hits the inject point - admission is acquired and held.
        const bool requestAdmitted = WaitForInjectPointExecuteCount(injectPoint, 1, schedulingTimeout);

        auto closeFuture = std::async(std::launch::async, [this, closeBudget] {
            return impl_->CloseIncomingMigrationAdmissionAndWait(std::chrono::steady_clock::now() + closeBudget);
        });
        Status lateAdmission(K_RUNTIME_ERROR, "Migration admission gate did not close");
        const auto gateDeadline = std::chrono::steady_clock::now() + schedulingTimeout;
        do {
            lateAdmission = impl_->AcquireIncomingMigrationAdmission();
            if (lateAdmission.IsOk()) {
                impl_->ReleaseIncomingMigrationAdmission();
                std::this_thread::yield();
            }
        } while (lateAdmission.IsOk() && std::chrono::steady_clock::now() < gateDeadline);
        const auto closeStateWhileRequestPaused = closeFuture.wait_for(observationWindow);

        DS_ASSERT_OK(inject::Clear(injectPoint));
        (void)requestFuture.get();
        const auto closeStatus = closeFuture.get();
        EXPECT_TRUE(requestAdmitted);
        EXPECT_EQ(lateAdmission.GetCode(), StatusCode::K_NOT_READY);
        EXPECT_EQ(closeStateWhileRequestPaused, std::future_status::timeout);
        DS_EXPECT_OK(closeStatus);
    }

    void VerifyRequestReturnsFailureWhenDrainTimesOut(const std::string &injectPoint, std::function<Status()> request)
    {
        constexpr std::chrono::seconds schedulingTimeout(1);
        // Intentionally short: the pause() inject holds admission indefinitely, so drain
        // is guaranteed to time out regardless of the budget. drainTimedOut_ is set inside
        // the same lock as wait_until, so scheduling latency does not affect correctness.
        constexpr std::chrono::milliseconds closeBudget(100);
        // Block the RPC at the afterAdmission inject point so drain will time out.
        DS_ASSERT_OK(inject::Set(injectPoint, "pause()"));
        auto requestFuture = std::async(std::launch::async, std::move(request));
        // Wait until the RPC hits the inject point - admission is acquired and held.
        const bool requestAdmitted = WaitForInjectPointExecuteCount(injectPoint, 1, schedulingTimeout);

        auto closeFuture = std::async(std::launch::async, [this, closeBudget] {
            return impl_->CloseIncomingMigrationAdmissionAndWait(
                std::chrono::steady_clock::now() + closeBudget);
        });
        const auto closeStatus = closeFuture.get();
        EXPECT_EQ(closeStatus.GetCode(), StatusCode::K_RPC_DEADLINE_EXCEEDED);

        DS_ASSERT_OK(inject::Clear(injectPoint));
        const auto requestStatus = requestFuture.get();

        EXPECT_TRUE(requestAdmitted);
        EXPECT_EQ(requestStatus.GetCode(), StatusCode::K_NOT_READY);
    }

    Status PureQueryMeta(const std::shared_ptr<worker::WorkerMasterOCApi> &api, master::PureQueryMetaReqPb &req,
                         master::PureQueryMetaRspPb &rsp);

protected:
    MigrateTestPlacementFacade placement_;
    worker::MetadataRouteResolver metadataRoute_{ &placement_ };
    HostPort localAddress_{ "127.0.0.1", 18482 };
    datasystem::memory::Allocator *allocator_{ nullptr };
    std::shared_ptr<ObjectTable> objectTable_;
    std::shared_ptr<MigrateTestWorkerMasterApiManager> workerMasterApiManager_;
    std::shared_ptr<ThreadPool> threadPool_;
    std::shared_ptr<TestWorkerOcServiceMigrateImpl> impl_;
    std::shared_ptr<WorkerOcEvictionManager> evictionManager_;
    WorkerRequestManager requestManager_;
    std::shared_ptr<MigrateDataRateController> rateController_;
    std::atomic<bool> localExiting_{ false };
};

TEST(MetaOwnerRouteGroupsTest, AppendFailuresToGroupDoesNotCreateEmptyGroupWithoutFailures)
{
    MetaOwnerRouteGroups grouped;
    AppendRouteFailures(grouped);
    EXPECT_TRUE(grouped.groups.empty());

    const std::string failedKey = "failed-key";
    grouped.failures.emplace(failedKey, Status(K_NOT_FOUND, "route failed"));
    AppendRouteFailures(grouped);
    ASSERT_EQ(grouped.groups.size(), size_t(1));
    auto iter = grouped.groups.find(HostPort());
    ASSERT_NE(iter, grouped.groups.end());
    EXPECT_THAT(iter->second, ElementsAre(failedKey));
}

TEST(MetaOwnerRouteGroupsTest, BuildGroupsFromTopologyPlacementAndKeepsPerKeyFailures)
{
    MigrateTestPlacementFacade placement;
    HostPort masterAddr;
    masterAddr.ParseString("127.0.0.1:18481");
    placement.SetOwner("ok-key", masterAddr);

    worker::MetadataRouteResolver metadataRoute(&placement);
    auto grouped = metadataRoute.GroupOwners({ "ok-key", "missing-key" });
    ASSERT_EQ(grouped.groups.size(), size_t(1));
    auto iter = grouped.groups.find(masterAddr);
    ASSERT_NE(iter, grouped.groups.end());
    EXPECT_THAT(iter->second, ElementsAre("ok-key"));
    ASSERT_EQ(grouped.failures.size(), size_t(1));
    EXPECT_EQ(grouped.failures.at("missing-key").GetCode(), StatusCode::K_NOT_FOUND);
}

TEST_F(MigrateDataServiceTest, TestResourcesUnavailable)
{
    SetMemoryAvailable(false);
    SetSpillAvailable(false);

    constexpr int size = 100;
    MigrateDataReqPb req;
    for (int i = 0; i < size; ++i) {
        auto objInfo = req.add_objects();
        objInfo->set_object_key("HelloWorld_" + std::to_string(i));
    }

    MigrateDataRspPb rsp;
    std::vector<RpcMessage> payloads;
    ASSERT_EQ(impl_->MigrateData(req, rsp, std::move(payloads)).GetCode(), StatusCode::K_OUT_OF_MEMORY);
    ASSERT_EQ(rsp.success_ids_size(), 0);
    ASSERT_EQ(rsp.fail_ids_size(), size);
}

TEST_F(MigrateDataServiceTest, RejectsIncomingMigrationAfterLocalScaleInStarts)
{
    localExiting_.store(true);
    constexpr std::chrono::seconds closeBudget(1);
    DS_ASSERT_OK(impl_->CloseIncomingMigrationAdmissionAndWait(std::chrono::steady_clock::now() + closeBudget));
    MigrateDataReqPb req;
    req.set_type(MigrateType::SCALE_DOWN);
    req.add_objects()->set_object_key("late-object");
    MigrateDataRspPb rsp;
    EXPECT_EQ(impl_->MigrateData(req, rsp, {}).GetCode(), StatusCode::K_NOT_READY);
    EXPECT_EQ(rsp.scale_down_state(), MigrateDataRspPb::DATA_MIGRATION_STARTED);
    EXPECT_THAT(rsp.fail_ids(), ElementsAre("late-object"));

    MigrateDataReqPb probe;
    probe.set_type(MigrateType::SCALE_DOWN);
    MigrateDataRspPb probeRsp;
    EXPECT_EQ(impl_->MigrateData(probe, probeRsp, {}).GetCode(), StatusCode::K_NOT_READY);
    EXPECT_EQ(probeRsp.scale_down_state(), MigrateDataRspPb::DATA_MIGRATION_STARTED);

}

TEST_F(MigrateDataServiceTest, RebalanceTargetRejectsStalePolicyFence)
{
    EnableHeatEviction();
    MigrateDataReqPb req;
    req.set_type(MigrateType::REBALANCE_KEEP_LOCAL);
    req.set_has_rebalance_policy_fence(true);
    req.set_target_eviction_policy(master::EVICTION_POLICY_CLOCK);
    req.set_target_eviction_policy_epoch(0);
    req.set_rebalance_task_id("stale-target-task");
    req.add_objects()->set_object_key("fenced-object");
    MigrateDataRspPb rsp;

    EXPECT_EQ(impl_->CheckMigrateDataAdmission(req, rsp).GetCode(), StatusCode::K_NOT_READY);
    EXPECT_THAT(rsp.fail_ids(), ElementsAre("fenced-object"));

    req.set_target_eviction_policy(master::EVICTION_POLICY_HEAT);
    DS_ASSERT_OK(impl_->CheckMigrateDataAdmission(req, rsp));
    impl_->ReleaseIncomingMigrationAdmission();
}

TEST_F(MigrateDataServiceTest, NonBlockingMigrationPauseReturnsTryAgainUntilDrained)
{
    DS_ASSERT_OK(impl_->AcquireIncomingMigrationAdmission());
    Timer timer;
    EXPECT_EQ(impl_->PauseIncomingMigrationAdmissionAndCheckDrained().GetCode(), StatusCode::K_TRY_AGAIN);
    EXPECT_LT(timer.ElapsedMilliSecond(), 100u);
    EXPECT_EQ(impl_->AcquireIncomingMigrationAdmission().GetCode(), StatusCode::K_NOT_READY);

    impl_->ReleaseIncomingMigrationAdmission();
    DS_ASSERT_OK(impl_->PauseIncomingMigrationAdmissionAndCheckDrained());
    impl_->ResumeIncomingMigrationAdmission();
    DS_ASSERT_OK(impl_->AcquireIncomingMigrationAdmission());
    impl_->ReleaseIncomingMigrationAdmission();
}

TEST_F(MigrateDataServiceTest, SocketMigrationHoldsAdmissionUntilRequestReturns)
{
    MigrateDataReqPb req;
    req.set_type(MigrateType::SCALE_DOWN);
    MigrateDataRspPb rsp;
    VerifyRequestHoldsMigrationAdmission("WorkerOcServiceMigrateImpl.MigrateData.afterAdmission", [this, &req, &rsp] {
        return impl_->MigrateData(req, rsp, {});
    });
}

TEST_F(MigrateDataServiceTest, RejoinReopenPreservesEvictionPause)
{
    std::atomic<bool> scaleInStarted{ false };
    std::atomic<bool> shutdownRequested{ false };
    DS_ASSERT_OK(impl_->PauseIncomingMigrationAdmissionAndCheckDrained());
    DS_ASSERT_OK(impl_->CloseIncomingMigrationAdmissionAndWait(std::chrono::steady_clock::now()));

    impl_->ReopenIncomingMigrationAdmissionAfterRejoin(scaleInStarted, shutdownRequested);
    EXPECT_FALSE(impl_->IsIncomingMigrationAdmissionClosed());
    EXPECT_EQ(impl_->AcquireIncomingMigrationAdmission().GetCode(), StatusCode::K_NOT_READY);

    impl_->ResumeIncomingMigrationAdmission();
    DS_ASSERT_OK(impl_->AcquireIncomingMigrationAdmission());
    impl_->ReleaseIncomingMigrationAdmission();
}

TEST_F(MigrateDataServiceTest, RejoinReopenRespectsScaleInShutdownAndExit)
{
    std::atomic<bool> scaleInStarted{ true };
    std::atomic<bool> shutdownRequested{ false };
    DS_ASSERT_OK(impl_->CloseIncomingMigrationAdmissionAndWait(std::chrono::steady_clock::now()));

    impl_->ReopenIncomingMigrationAdmissionAfterRejoin(scaleInStarted, shutdownRequested);
    EXPECT_TRUE(impl_->IsIncomingMigrationAdmissionClosed());

    scaleInStarted.store(false);
    shutdownRequested.store(true);
    impl_->ReopenIncomingMigrationAdmissionAfterRejoin(scaleInStarted, shutdownRequested);
    EXPECT_TRUE(impl_->IsIncomingMigrationAdmissionClosed());

    shutdownRequested.store(false);
    localExiting_.store(true);
    impl_->ReopenIncomingMigrationAdmissionAfterRejoin(scaleInStarted, shutdownRequested);
    EXPECT_TRUE(impl_->IsIncomingMigrationAdmissionClosed());
}

TEST_F(MigrateDataServiceTest, CloseMigrationAdmissionReturnsDeadlineExceeded)
{
    DS_ASSERT_OK(impl_->AcquireIncomingMigrationAdmission());
    const auto rc = impl_->CloseIncomingMigrationAdmissionAndWait(std::chrono::steady_clock::now());
    EXPECT_EQ(rc.GetCode(), StatusCode::K_RPC_DEADLINE_EXCEEDED);
    EXPECT_EQ(impl_->AcquireIncomingMigrationAdmission().GetCode(), StatusCode::K_NOT_READY);

    std::atomic<bool> scaleInStarted{ false };
    std::atomic<bool> shutdownRequested{ false };
    impl_->ReopenIncomingMigrationAdmissionAfterRejoin(scaleInStarted, shutdownRequested);
    EXPECT_TRUE(impl_->IsIncomingMigrationAdmissionClosed());
    EXPECT_TRUE(impl_->IsIncomingMigrationDrainTimedOut());

    impl_->ReleaseIncomingMigrationAdmission();
    DS_ASSERT_OK(impl_->CloseIncomingMigrationAdmissionAndWait(std::chrono::steady_clock::now()));
    impl_->ReopenIncomingMigrationAdmissionAfterRejoin(scaleInStarted, shutdownRequested);
    EXPECT_FALSE(impl_->IsIncomingMigrationDrainTimedOut());
    DS_ASSERT_OK(impl_->AcquireIncomingMigrationAdmission());
    impl_->ReleaseIncomingMigrationAdmission();
}

TEST_F(MigrateDataServiceTest, MigrateDataReturnsFailureWhenDrainTimesOut)
{
    MigrateDataReqPb req;
    req.set_type(MigrateType::SCALE_DOWN);
    req.add_objects()->set_object_key("drain-timeout-socket");
    MigrateDataRspPb rsp;
    VerifyRequestReturnsFailureWhenDrainTimesOut("WorkerOcServiceMigrateImpl.MigrateData.afterAdmission",
                                                   [this, &req, &rsp] {
        return impl_->MigrateData(req, rsp, {});
    });
}

TEST_F(MigrateDataServiceTest, TestLockNeedMigrateObjects)
{
    uint64_t elderVersion = 0;
    uint64_t nowVersion = 1;
    uint64_t newerVersion = 2;
    uint64_t expireCount = 100;
    uint64_t lockFailCount = 10;
    uint64_t newCreateCount = 40;
    uint64_t existCount = 50;

    MigrateDataReqPb req;
    CreateObjects("Expire_", 1, expireCount, elderVersion, true, false, req);
    CreateObjects("Locked_Failed_", 1, lockFailCount, nowVersion, true, true, req);
    CreateObjects("New_Created_", 1, newCreateCount, nowVersion, false, false, req);
    CreateObjects("Exist_", 1, existCount, newerVersion, true, false, req);

    LockedEntryMap lockedEntries;
    LockedEntryMap needModifyPrimary;
    std::unordered_set<std::string> successIds;
    std::unordered_set<std::string> failedIds;
    impl_->BatchLockForMigrateData(req.objects(), lockedEntries, successIds, failedIds, needModifyPrimary);
    ASSERT_EQ(lockedEntries.size(), newCreateCount + existCount);
    ASSERT_TRUE(successIds.empty());
    ASSERT_EQ(failedIds.size(), lockFailCount);
    ASSERT_EQ(needModifyPrimary.size(), expireCount);
}

TEST_F(MigrateDataServiceTest, TestLockNeedMigrateObjectsFailed)
{
    DS_ASSERT_OK(inject::Set("SafeTable.ReserveGetAndLock.return", "1*call()"));
    uint64_t elderVersion = 0;
    uint64_t nowVersion = 1;
    uint64_t newerVersion = 2;
    uint64_t expireCount = 100;
    uint64_t lockFailCount = 10;
    uint64_t newCreateCount = 40;
    uint64_t existCount = 50;

    MigrateDataReqPb req;
    CreateObjects("Expire_", 1, expireCount, elderVersion, true, false, req);
    CreateObjects("Locked_Failed_", 1, lockFailCount, nowVersion, true, true, req);
    CreateObjects("New_Created_", 1, newCreateCount, nowVersion, false, false, req);
    CreateObjects("Exist_", 1, existCount, newerVersion, true, false, req);

    LockedEntryMap lockedEntries;
    LockedEntryMap needModifyPrimary;
    std::unordered_set<std::string> successIds;
    std::unordered_set<std::string> failedIds;
    impl_->BatchLockForMigrateData(req.objects(), lockedEntries, successIds, failedIds, needModifyPrimary);
}

TEST_F(MigrateDataServiceTest, ExistingReplicaBecomesPrimaryOnlyAfterMasterConfirmation)
{
    EnableHeatEviction();
    const std::string objectKey = "tcp-existing-replica-success";
    DS_ASSERT_OK(CreateObject(objectKey, 1, WriteMode::NONE_L2_CACHE, false));
    evictionManager_->Add(objectKey);
    SetMemoryAvailable(true);
    MockQueryMasterMetadataHit(objectKey);
    BINEXPECT_CALL(&WorkerOcServiceMigrateImpl::ReplacePrimaryImpl, (_, _, _, _))
        .Times(1)
        .WillOnce(Invoke([objectKey](const std::string &, const ObjectInfoMap &needSendMasterIds,
                                    const MigrateType &, PrimarySwitchOutcome &outcome) {
            const auto &entry = needSendMasterIds.at(objectKey).first;
            EXPECT_FALSE((*entry)->stateInfo.IsPrimaryCopy());
            EXPECT_TRUE(entry->IsWLockedByCurrentThread());
            Status contenderStatus;
            std::thread contender([&entry, &contenderStatus]() {
                contenderStatus = entry->TryWLock();
                if (contenderStatus.IsOk()) {
                    entry->WUnlock();
                }
            });
            contender.join();
            EXPECT_TRUE(contenderStatus.IsError());
            outcome.confirmedIds.insert(objectKey);
            return Status::OK();
        }));

    MigrateDataReqPb req;
    req.set_type(MigrateType::SPILL);
    req.set_worker_addr("127.0.0.1:18889");
    auto *info = req.add_objects();
    info->set_object_key(objectKey);
    info->set_version(1);
    info->set_data_size(1);
    info->set_heat(9.0);
    info->set_has_heat(true);

    MigrateDataRspPb rsp;
    DS_ASSERT_OK(impl_->MigrateData(req, rsp, {}));
    ASSERT_EQ(rsp.success_ids_size(), 1);
    EXPECT_EQ(rsp.success_ids(0), objectKey);
    EXPECT_TRUE(rsp.fail_ids().empty());

    std::shared_ptr<SafeObjType> entry;
    DS_ASSERT_OK(objectTable_->Get(objectKey, entry));
    EXPECT_TRUE((*entry)->stateInfo.IsPrimaryCopy());
    EvictionList::Node node;
    DS_ASSERT_OK(evictionManager_->GetObjectInfo(objectKey, node));
    EXPECT_DOUBLE_EQ(node.heat, 9.0);
}

TEST_F(MigrateDataServiceTest, QueryMasterMetadataDoesNotHoldTargetObjectWriteLock)
{
    const std::string objectKey = "tcp-query-without-target-lock";
    DS_ASSERT_OK(CreateObject(objectKey, 1, WriteMode::NONE_L2_CACHE, false));
    SetMemoryAvailable(true);
    BINEXPECT_CALL(&WorkerOcServiceMigrateImpl::QueryMasterMetadata, (_, _, _))
        .Times(1)
        .WillOnce(Invoke([this, objectKey](const auto &, auto &, auto &) {
            std::shared_ptr<SafeObjType> entry;
            DS_EXPECT_OK(objectTable_->Get(objectKey, entry));
            auto lockRc = entry->TryWLock();
            EXPECT_TRUE(lockRc.IsOk()) << lockRc.ToString();
            if (lockRc.IsOk()) {
                entry->WUnlock();
            }
            return Status(K_RUNTIME_ERROR, "stop after lock-scope assertion");
        }));

    MigrateDataReqPb req;
    req.set_type(MigrateType::SPILL);
    auto *info = req.add_objects();
    info->set_object_key(objectKey);
    info->set_version(1);
    info->set_data_size(1);

    MigrateDataRspPb rsp;
    EXPECT_TRUE(impl_->MigrateData(req, rsp, {}).IsError());
}

TEST_F(MigrateDataServiceTest, MissingMasterMetadataDoesNotCreateTargetEntry)
{
    const std::string objectKey = "tcp-deleted-before-target-lock";
    SetMemoryAvailable(true);
    BINEXPECT_CALL(&WorkerOcServiceMigrateImpl::QueryMasterMetadata, (_, _, _))
        .Times(1)
        .WillOnce(Return(Status::OK()));

    MigrateDataReqPb req;
    req.set_type(MigrateType::SPILL);
    auto *info = req.add_objects();
    info->set_object_key(objectKey);
    info->set_version(1);
    info->set_data_size(1);

    MigrateDataRspPb rsp;
    DS_ASSERT_OK(impl_->MigrateData(req, rsp, {}));
    EXPECT_TRUE(rsp.success_ids().empty());
    EXPECT_THAT(rsp.skipped_object_keys(), ElementsAre(objectKey));
    std::shared_ptr<SafeObjType> entry;
    EXPECT_EQ(objectTable_->Get(objectKey, entry).GetCode(), K_NOT_FOUND);
}

TEST_F(MigrateDataServiceTest, ExpiredPrimarySwitchIsReportedSeparatelyFromConfirmedSuccess)
{
    const std::string objectKey = "tcp-existing-replica-expired";
    DS_ASSERT_OK(CreateObject(objectKey, 1, WriteMode::NONE_L2_CACHE, false));
    SetMemoryAvailable(true);
    MockQueryMasterMetadataHit(objectKey);
    BINEXPECT_CALL(&WorkerOcServiceMigrateImpl::ReplacePrimaryImpl, (_, _, _, _))
        .Times(1)
        .WillOnce(Invoke([objectKey](const std::string &, const ObjectInfoMap &, const MigrateType &,
                                    PrimarySwitchOutcome &outcome) {
            outcome.expiredIds.insert(objectKey);
            return Status::OK();
        }));

    MigrateDataReqPb req;
    req.set_type(MigrateType::REBALANCE_KEEP_LOCAL);
    req.set_worker_addr("127.0.0.1:18889");
    auto *info = req.add_objects();
    info->set_object_key(objectKey);
    info->set_version(1);
    info->set_data_size(1);

    MigrateDataRspPb rsp;
    DS_ASSERT_OK(impl_->MigrateData(req, rsp, {}));
    EXPECT_TRUE(rsp.success_ids().empty());
    ASSERT_EQ(rsp.expired_ids_size(), 1);
    EXPECT_EQ(rsp.expired_ids(0), objectKey);
    EXPECT_TRUE(rsp.fail_ids().empty());
}

TEST_F(MigrateDataServiceTest, ExistingReplicaStaysNonPrimaryWhenMasterRejectsSwitch)
{
    EnableHeatEviction();
    const std::string objectKey = "tcp-existing-replica-failed";
    DS_ASSERT_OK(CreateObject(objectKey, 1, WriteMode::NONE_L2_CACHE, false));
    evictionManager_->Add(objectKey);
    SetMemoryAvailable(true);
    MockQueryMasterMetadataHit(objectKey);
    BINEXPECT_CALL(&WorkerOcServiceMigrateImpl::ReplacePrimaryImpl, (_, _, _, _))
        .Times(1)
        .WillOnce(Invoke([objectKey](const std::string &, const ObjectInfoMap &needSendMasterIds,
                                    const MigrateType &, PrimarySwitchOutcome &outcome) {
            EXPECT_FALSE((*needSendMasterIds.at(objectKey).first)->stateInfo.IsPrimaryCopy());
            outcome.failedIds.insert(objectKey);
            return Status::OK();
        }));

    MigrateDataReqPb req;
    req.set_type(MigrateType::SPILL);
    req.set_worker_addr("127.0.0.1:18889");
    auto *info = req.add_objects();
    info->set_object_key(objectKey);
    info->set_version(1);
    info->set_data_size(1);
    info->set_heat(9.0);
    info->set_has_heat(true);

    MigrateDataRspPb rsp;
    DS_ASSERT_OK(impl_->MigrateData(req, rsp, {}));
    EXPECT_TRUE(rsp.success_ids().empty());
    ASSERT_EQ(rsp.fail_ids_size(), 1);
    EXPECT_EQ(rsp.fail_ids(0), objectKey);

    std::shared_ptr<SafeObjType> entry;
    DS_ASSERT_OK(objectTable_->Get(objectKey, entry));
    EXPECT_FALSE((*entry)->stateInfo.IsPrimaryCopy());
    EXPECT_NE((*entry)->GetShmUnit(), nullptr);
    EvictionList::Node node;
    DS_ASSERT_OK(evictionManager_->GetObjectInfo(objectKey, node));
    EXPECT_DOUBLE_EQ(node.heat, 2.0);
}

TEST_F(MigrateDataServiceTest, ReplacePrimaryRetryFailed)
{
    Status status(StatusCode::K_RPC_UNAVAILABLE, "");
    const size_t retryTimes = 4;
    BINEXPECT_CALL(&WorkerOcServiceMigrateImpl::ReplacePrimaryOnce, (_, _, _))
        .Times(retryTimes)
        .WillRepeatedly(Return(status));
    std::shared_ptr<WorkerMasterOCApi> remoteApi =
        std::make_shared<MigrateTestWorkerMasterOCApi>(HostPort("127.0.0.1:18481"), HostPort("127.0.0.1:18482"));
    master::ReplacePrimaryReqPb req;
    master::ReplacePrimaryRspPb rsp;
    DS_ASSERT_NOT_OK(impl_->ReplacePrimaryRetry(remoteApi, req, rsp));
}

TEST_F(MigrateDataServiceTest, RedirectedSpillPrimarySwitchStillRemovesSourceLocation)
{
    const HostPort redirectMaster("127.0.0.1", 18481);
    const std::string objectKey = "redirected-spill";
    auto remoteApi = std::make_shared<MigrateTestWorkerMasterOCApi>(redirectMaster, localAddress_);
    remoteApi->replacePrimary_ = [&objectKey](master::ReplacePrimaryReqPb &req,
                                              master::ReplacePrimaryRspPb &rsp) {
        EXPECT_FALSE(req.redirect());
        EXPECT_TRUE(req.remove_location());
        EXPECT_EQ(req.object_infos_size(), 1);
        if (req.object_infos_size() == 1) {
            EXPECT_EQ(req.object_infos(0).object_key(), objectKey);
            EXPECT_EQ(req.object_infos(0).version(), 1u);
        }
        rsp.add_success_ids(objectKey);
        return Status::OK();
    };
    workerMasterApiManager_->SetApi(redirectMaster, remoteApi);

    placement_.SetOwner(objectKey, localAddress_);
    auto first = std::make_shared<MigrateTestWorkerMasterOCApi>(localAddress_, localAddress_);
    first->replacePrimary_ = [&](master::ReplacePrimaryReqPb &req, master::ReplacePrimaryRspPb &rsp) {
        EXPECT_TRUE(req.redirect());
        EXPECT_TRUE(req.remove_location());
        auto *redirect = rsp.add_info();
        redirect->set_redirect_meta_address(redirectMaster.ToString());
        redirect->add_change_meta_ids(objectKey);
        return Status::OK();
    };
    workerMasterApiManager_->SetApi(localAddress_, first);
    DS_ASSERT_OK(CreateObject(objectKey, 1));
    std::shared_ptr<SafeObjType> entry;
    DS_ASSERT_OK(objectTable_->Get(objectKey, entry));
    DS_ASSERT_OK(entry->WLock());
    Raii unlock([&entry] { entry->WUnlock(); });
    ObjectInfoMap objects{ { objectKey, { entry, false } } };
    PrimarySwitchOutcome outcome;
    DS_ASSERT_OK(impl_->ReplacePrimaryImpl("127.0.0.1:18889", objects, MigrateType::SPILL, outcome));
    EXPECT_THAT(outcome.confirmedIds, Contains(objectKey));
}

TEST_F(MigrateDataServiceTest, AppendSwitchBatchesByOwnerAndHandlesPartialReplies)
{
    const HostPort owner("127.0.0.1", 18481);
    const std::vector<std::string> keys{ "accepted", "rejected", "expired", "omitted", "copy-failed" };
    for (const auto &key : keys) {
        placement_.SetOwner(key, owner);
    }
    auto api = std::make_shared<MigrateTestWorkerMasterOCApi>(owner, localAddress_);
    size_t calls = 0;
    api->replacePrimary_ = [&](master::ReplacePrimaryReqPb &req, master::ReplacePrimaryRspPb &rsp) {
        ++calls;
        EXPECT_TRUE(req.remove_location());
        EXPECT_EQ(req.new_primary_addr(), localAddress_.ToString());
        EXPECT_EQ(req.origin_primary_addr(), "127.0.0.1:18889");
        std::vector<std::string> sent;
        for (const auto &info : req.object_infos()) {
            EXPECT_EQ(info.version(), 1u);
            sent.push_back(info.object_key());
        }
        EXPECT_THAT(sent, UnorderedElementsAre("accepted", "rejected", "expired", "omitted"));
        rsp.add_success_ids("accepted");
        rsp.add_failed_ids("rejected");
        rsp.add_expired_ids("expired");
        return Status::OK();
    };
    size_t queries = 0;
    api->pureQueryMeta_ = [&](master::PureQueryMetaReqPb &req, master::PureQueryMetaRspPb &rsp) {
        ++queries;
        EXPECT_THAT(req.object_keys(), ElementsAre("omitted"));
        auto *meta = rsp.add_query_metas()->mutable_meta();
        meta->set_is_append(true);
        meta->set_version(1);
        meta->set_primary_address(localAddress_.ToString());
        return Status::OK();
    };
    workerMasterApiManager_->SetApi(owner, api);
    std::unordered_set<std::string> failed{ "copy-failed" };
    CompleteEmptyAppends(keys, failed);
    EXPECT_EQ(calls, 1u);
    EXPECT_EQ(queries, 1u);
    EXPECT_THAT(failed, UnorderedElementsAre("rejected", "expired", "copy-failed"));
    EXPECT_FALSE(objectTable_->Contains("rejected"));
    EXPECT_FALSE(objectTable_->Contains("expired"));
    EXPECT_FALSE(objectTable_->Contains("copy-failed"));
}

TEST_F(MigrateDataServiceTest, AppendSwitchKeepsUnconfirmedTargetOnOwnerRpcFailure)
{
    const HostPort other("127.0.0.1", 18481);
    placement_.SetOwner("confirmed", localAddress_);
    placement_.SetOwner("unknown", other);
    auto live = std::make_shared<MigrateTestWorkerMasterOCApi>(localAddress_, localAddress_);
    auto unavailable = std::make_shared<MigrateTestWorkerMasterOCApi>(other, localAddress_);
    live->replacePrimary_ = [](master::ReplacePrimaryReqPb &req, master::ReplacePrimaryRspPb &rsp) {
        EXPECT_EQ(req.object_infos_size(), 1);
        rsp.add_success_ids("confirmed");
        return Status::OK();
    };
    unavailable->replacePrimary_ = [](master::ReplacePrimaryReqPb &req, master::ReplacePrimaryRspPb &) {
        EXPECT_EQ(req.object_infos_size(), 1);
        return Status(K_RPC_UNAVAILABLE, "switch reply lost");
    };
    size_t queries = 0;
    unavailable->pureQueryMeta_ = [&](master::PureQueryMetaReqPb &, master::PureQueryMetaRspPb &) {
        ++queries;
        return Status(K_RPC_UNAVAILABLE, "owner unavailable");
    };
    workerMasterApiManager_->SetApi(localAddress_, live);
    workerMasterApiManager_->SetApi(other, unavailable);
    std::unordered_set<std::string> failed;
    CompleteEmptyAppends({ "confirmed", "unknown" }, failed);
    EXPECT_THAT(failed, ElementsAre("unknown"));
    EXPECT_EQ(queries, 1u);
    std::shared_ptr<SafeObjType> entry;
    DS_ASSERT_OK(objectTable_->Get("confirmed", entry));
    EXPECT_TRUE((*entry)->stateInfo.IsPrimaryCopy());
    DS_ASSERT_OK(objectTable_->Get("unknown", entry));
    EXPECT_FALSE((*entry)->stateInfo.IsPrimaryCopy());
    EXPECT_TRUE((*entry)->stateInfo.IsMigrationUnconfirmed());
}

TEST_F(MigrateDataServiceTest, PureQueryMetaMovingWithoutRedirectInfoRetries)
{
    constexpr size_t expectedRpcCalls = 2;
    size_t rpcCalls = 0;
    BINEXPECT_CALL(&WorkerOcServiceMigrateImpl::PureQueryMetaOnce, (_, _, _))
        .Times(expectedRpcCalls)
        .WillRepeatedly(Invoke([&rpcCalls](const std::shared_ptr<worker::WorkerMasterOCApi> &,
                                          master::PureQueryMetaReqPb &, master::PureQueryMetaRspPb &rsp) {
            ++rpcCalls;
            rsp.set_meta_is_moving(rpcCalls == 1);
            return Status::OK();
        }));
    auto remoteApi = std::make_shared<MigrateTestWorkerMasterOCApi>(HostPort("127.0.0.1:18481"),
                                                                    HostPort("127.0.0.1:18482"));
    master::PureQueryMetaReqPb req;
    master::PureQueryMetaRspPb rsp;

    DS_ASSERT_OK(impl_->PureQueryMetaRetry(remoteApi, req, rsp));

    EXPECT_EQ(rpcCalls, expectedRpcCalls);
    EXPECT_FALSE(rsp.meta_is_moving());
}

TEST_F(MigrateDataServiceTest, DISABLED_TestQueryMetaFromMasterMeetsRPCError)
{
    LOG(INFO) << "Test query objects meta meets rpc error";
    Status status(StatusCode::K_RPC_UNAVAILABLE, "");
    BINEXPECT_CALL(&WorkerOcServiceMigrateImpl::PureQueryMetaOnce, (_, _, _)).Times(4).WillRepeatedly(Return(status));

    std::shared_ptr<WorkerMasterOCApi> remoteApi =
        std::make_shared<MigrateTestWorkerMasterOCApi>(HostPort("127.0.0.1:18481"), HostPort("127.0.0.1:18482"));
    workerMasterApiManager_->SetDefaultApi(remoteApi);

    MigrateDataReqPb req;
    uint64_t elderVersion = 0;
    uint64_t newCreateCount = 40;
    uint64_t expireCount = 100;
    uint64_t nowVersion = 1;
    CreateObjects("Expire_", 1, expireCount, elderVersion, true, false, req);
    CreateObjects("New_Created_", 1, newCreateCount, nowVersion, false, false, req);
    std::unordered_set<std::string> routeKeys;
    for (uint64_t i = 0; i < newCreateCount; ++i) {
        routeKeys.emplace("New_Created_" + std::to_string(i));
    }
    RouteObjectKeysByMasterHostPort2(routeKeys);
    MigrateDataRspPb rsp;
    std::vector<RpcMessage> payloads;
    ASSERT_EQ(impl_->MigrateData(req, rsp, std::move(payloads)).GetCode(), StatusCode::K_RPC_UNAVAILABLE);
    ASSERT_EQ(rsp.fail_ids_size(), newCreateCount);
    ASSERT_EQ(rsp.success_ids_size(), expireCount);
    ASSERT_EQ(rsp.expired_ids_size(), 0);
}

size_t gCount = 9000;

Status MigrateDataServiceTest::PureQueryMeta(const std::shared_ptr<worker::WorkerMasterOCApi> &api,
                                             master::PureQueryMetaReqPb &req, master::PureQueryMetaRspPb &rsp)
{
    auto fillMeta = [](const std::string &id, master::PureQueryMetaRspPb &rsp) {
        if (id.find("Equal_Version") != std::string::npos) {
            auto meta = rsp.add_query_metas();
            meta->mutable_meta()->set_version(1);
            meta->mutable_meta()->set_object_key(id);
        } else if (id.find("Larger_Version") != std::string::npos) {
            auto meta = rsp.add_query_metas();
            meta->mutable_meta()->set_version(2);
            meta->mutable_meta()->set_object_key(id);
        } else if (id.find("Smaller_Version") != std::string::npos) {
            auto meta = rsp.add_query_metas();
            meta->mutable_meta()->set_version(0);
            meta->mutable_meta()->set_object_key(id);
        }
    };

    (void)api;
    int size = req.object_keys_size();
    int count = 0;
    RedirectMetaInfo *info = nullptr;
    for (const auto &id : req.object_keys()) {
        if (req.redirect() && count < size / 2) {
            if (info == nullptr) {
                info = rsp.add_info();
                info->set_redirect_meta_address("127.0.0.1:" + std::to_string(gCount++));
            }
            info->add_change_meta_ids(id);
        } else {
            fillMeta(id, rsp);
        }
        ++count;
    }
    return Status::OK();
}

TEST_F(MigrateDataServiceTest, TestQueryMetaFromMasterBasicFunction)
{
    LOG(INFO) << "Test query meta from master basic function";
    BINEXPECT_CALL(&WorkerOcServiceMigrateImpl::PureQueryMetaOnce, (_, _, _))
        .Times(6)
        .WillRepeatedly(Invoke(this, &MigrateDataServiceTest::PureQueryMeta));

    std::shared_ptr<WorkerMasterOCApi> remoteApi =
        std::make_shared<MigrateTestWorkerMasterOCApi>(HostPort("127.0.0.1:18481"), HostPort("127.0.0.1:18482"));
    workerMasterApiManager_->SetDefaultApi(remoteApi);

    std::unordered_set<std::string> objectKeys;
    uint64_t count = 300;
    for (size_t i = 0; i < count; ++i) {
        if (i >= count / 2) {
            objectKeys.emplace("Absent_ID" + std::to_string(i));
        } else {
            objectKeys.emplace("Equal_Version" + std::to_string(i));
        }
    }
    RouteObjectKeysByMasterHostPort2(objectKeys);
    QueryMetaMap queryMetas;
    std::unordered_set<std::string> failedIds;
    DS_ASSERT_OK(impl_->QueryMasterMetadata(objectKeys, queryMetas, failedIds));
    ASSERT_EQ(queryMetas.size(), count / 2);
    ASSERT_TRUE(failedIds.empty());
}

TEST_F(MigrateDataServiceTest, TestQueryMasterMetadataError)
{
    Status status1(StatusCode::K_RUNTIME_ERROR, "");
    BINEXPECT_CALL(&WorkerOcServiceMigrateImpl::QueryMasterMetadata, (_, _, _))
        .Times(1)
        .WillRepeatedly(Return(status1));

    MigrateDataReqPb req;
    uint64_t elderVersion = 0;
    uint64_t newCreateCount = 40;
    uint64_t expireCount = 100;
    uint64_t nowVersion = 1;
    CreateObjects("Expire_", 1, expireCount, elderVersion, true, false, req);
    CreateObjects("New_Created_", 1, newCreateCount, nowVersion, false, false, req);
    MigrateDataRspPb rsp;
    std::vector<RpcMessage> payloads;
    ASSERT_EQ(impl_->MigrateData(req, rsp, std::move(payloads)).GetCode(), StatusCode::K_RUNTIME_ERROR);
}

TEST_F(MigrateDataServiceTest, TestMigrateDataMeetsOOM)
{
    SetMemoryAvailable(false);
    SetSpillAvailable(true);
    auto param = MigrationParam();
    WorkerOcServiceAppendImpl append(param, localAddress_);
    WorkerOcServiceMigrateImpl receiver(param, threadPool_, localAddress_.ToString(), rateController_, &append);
    WorkerOcServiceGetImpl reader(param, nullptr, nullptr, nullptr, localAddress_, rateController_);
    const std::string source = "127.0.0.1:18889";
    constexpr uint32_t count = 3;
    MigrateDataReqPb tcp;
    NotifyRemoteGetReqPb ub;
    QueryMetaMap metas;
    CreateObjects("key", 1, count, 1, false, false, tcp);
    for (auto &info : *tcp.mutable_objects()) {
        auto *meta = metas[info.object_key()].mutable_meta();
        meta->set_is_append(true);
        meta->set_version(info.version());
        meta->set_primary_address(source);
        info.set_max_append_total_bytes(info.data_size());
        ub.add_object_keys(info.object_key());
        ub.add_versions(info.version());
        auto *snapshot = ub.add_append_migration();
        snapshot->set_data_size(info.data_size());
        snapshot->set_max_total_bytes(info.max_append_total_bytes());
    }

    MigrateDataRspPb probe;
    DS_ASSERT_OK(receiver.CheckResource(MigrateDataReqPb(), probe));
    EXPECT_EQ(receiver.CheckResource(tcp, probe).GetCode(), K_OUT_OF_MEMORY);

    for (bool confirmed : { false, true }) {
        if (confirmed) {
            auto object = std::make_unique<ObjCacheShmUnit>();
            object->SetAppend();
            object->SetCreateTime(tcp.objects(0).version());
            object->stateInfo.SetPrimaryCopy(true);
            DS_ASSERT_OK(objectTable_->Insert("key0", std::move(object)));
            metas.at("key0").mutable_meta()->set_primary_address(localAddress_.ToString());
        }
        std::unordered_set<std::string> failed;
        std::vector<RpcMessage> payloads;
        MigrateDataRspPb tcpRsp;
        auto rc = receiver.ReceiveTcpAppend(tcp, tcpRsp, payloads, { source, metas, failed });
        CheckAppendOom(rc, tcpRsp, failed, confirmed);
        EXPECT_EQ(tcpRsp.success_ids_size(), confirmed ? 1 : 0);
        failed.clear();
        NotifyRemoteGetRspPb ubRsp;
        rc = receiver.ReceiveUbAppend(ub, ubRsp, reader, { source, metas, failed });
        CheckAppendOom(rc, ubRsp, failed, confirmed);
    }
}

TEST_F(MigrateDataServiceTest, TestAllocateAndAssignDataBasicFunction)
{
    BINEXPECT_CALL(&WorkerOcEvictionManager::Add, (_)).Times(0);
    BINEXPECT_CALL(&WorkerOcServiceCrudCommonApi::GetMetadataSize, ())
        .Times(1)
        .WillRepeatedly(Return(GetMetadatSize()));
    // Get offset and size, let all memory zone are 1.
    uint64_t size = 1024ul * 1024ul;
    void *pointer;
    int fd;
    ptrdiff_t offset;
    uint64_t mmapSize;
    DS_ASSERT_OK(datasystem::memory::Allocator::Instance()->AllocateMemory(DEFAULT_TENANT_ID, size, false, pointer, fd,
                                                                           offset, mmapSize));
    (void)memset_s((uint8_t *)pointer - offset, mmapSize, 0xff, mmapSize);

    std::string objectKey = "xxx";
    std::shared_ptr<SafeObjType> entry =
        std::make_shared<SafeObjType>(std::make_unique<object_cache::ObjCacheShmUnit>());

    std::vector<uint8_t> data(size, 0);
    std::vector<std::pair<const uint8_t *, uint64_t>> payloads = { { data.data(), data.size() } };
    DS_ASSERT_OK(impl_->AllocateAndAssignData(objectKey, entry, payloads, size, nullptr));
    auto shmUnit = (*entry)->GetShmUnit();
    ShmGuard guard(shmUnit, GetMetadatSize(), shmUnit->GetSize() - GetMetadatSize());
    DS_ASSERT_OK(guard.TryRLatch(true));
}

TEST_F(MigrateDataServiceTest, TestMemoryAvailableForSpill)
{
    LOG(INFO) << "Test CheckResource for SPILL type when memory is available";
    SetMemoryAvailable(true);

    MigrateDataReqPb req;
    req.set_type(MigrateType::SPILL);
    MigrateDataRspPb rsp;
    DS_ASSERT_OK(impl_->CheckResource(req, rsp));
    EXPECT_EQ(rsp.fail_ids_size(), 0);
}

TEST_F(MigrateDataServiceTest, SpillAdmissionDefersHighWaterDecisionToEvictionAwareAllocation)
{
    LOG(INFO) << "Test CheckResource for SPILL type above high water";
    SetMemoryAvailable(false);

    constexpr uint32_t objectCount = 10;
    constexpr uint64_t dataSize = 1024;
    MigrateDataReqPb req;
    req.set_type(MigrateType::SPILL);
    for (uint32_t i = 0; i < objectCount; ++i) {
        auto objInfo = req.add_objects();
        objInfo->set_object_key("spill_fail_obj_" + std::to_string(i));
        objInfo->set_data_size(dataSize);
    }

    MigrateDataRspPb rsp;
    Status status = impl_->CheckResource(req, rsp);
    EXPECT_TRUE(status.IsOk());
    EXPECT_EQ(rsp.success_ids_size(), 0);
    EXPECT_EQ(rsp.fail_ids_size(), 0);
}

TEST_F(MigrateDataServiceTest, TestInvalidMigrateType)
{
    LOG(INFO) << "Test CheckResource with invalid migrate type";

    constexpr int invalidTypeValue = 999;
    MigrateDataReqPb req;
    req.set_type(static_cast<MigrateType>(invalidTypeValue));
    MigrateDataRspPb rsp;
    ASSERT_EQ(impl_->CheckResource(req, rsp).GetCode(), StatusCode::K_INVALID);
}

TEST_F(MigrateDataServiceTest, TestSaveDataWithSpillType)
{
    EnableHeatEviction();
    SetMemoryAvailable(false);
    std::shared_ptr<SafeObjType> entry =
        std::make_shared<SafeObjType>(std::make_unique<object_cache::ObjCacheShmUnit>());
    MigrateDataReqPb::ObjectInfoPb info;
    info.set_object_key("object1");
    constexpr uint64_t dataSize = 1024;
    info.set_data_size(dataSize);
    info.add_part_index(0);
    std::vector<RpcMessage> payloads(1);
    std::string data(dataSize, '1');
    payloads[0].CopyString(data);
    // The admission probe reports high water, but the eviction-aware allocator still has room and must be attempted.
    BINEXPECT_CALL(&WorkerOcEvictionManager::Add, (_)).Times(1).WillRepeatedly(Return());
    DS_ASSERT_OK(impl_->SaveDataWithObjectLocked(entry, info, payloads, MigrateType::SPILL, nullptr));
}

class MigrateL2DataServiceTest : public MigrateDataServiceTest {};

TEST_F(MigrateL2DataServiceTest, TestMigrateL2Data)
{

}

TEST_F(MigrateDataServiceTest, UsesInjectedRateController)
{
    ASSERT_EQ(impl_->rateController_, rateController_);
}

class NotifyRemoteGetMigrationTest : public CommonTest {
public:
    void SetUp() override
    {
        CommonTest::SetUp();
        cluster::TopologyState topology;
        topology.version = 1;
        topology.members = {
            cluster::Member{ { std::string(16, 'l'), localAddress_.ToString() }, cluster::MemberState::ACTIVE, { 1 } },
            cluster::Member{ { std::string(16, 'p'), leavingWorkerAddress_.ToString() },
                             cluster::MemberState::ACTIVE,
                             { 2 } }
        };
        std::shared_ptr<const cluster::TopologySnapshot> snapshot;
        DS_ASSERT_OK(cluster::TopologySnapshot::Create(std::move(topology), 1, std::string(64, 'a'), snapshot));
        cluster::SnapshotUpdateOutcome outcome;
        DS_ASSERT_OK(snapshots_.Publish(std::move(snapshot), outcome));
        endpointPolicy_ = std::make_unique<ObjectEndpointPolicy>(metadataRoute_, membership_);

        objectTable_ = std::make_shared<ObjectTable>();
        workerMasterApiManager_ = std::make_shared<MigrateTestWorkerMasterApiManager>(localAddress_, metadataRoute_);
        WorkerOcServiceCrudParam param{
            .workerMasterApiManager = workerMasterApiManager_,
            .workerRequestManager = requestManager_,
            .memoryRefTable = nullptr,
            .objectTable = objectTable_,
            .evictionManager = nullptr,
            .workerDevOcManager = nullptr,
            .asyncPersistenceDelManager = nullptr,
            .asyncSendManager = nullptr,
            .kvEventPublisher = {},
            .metadataSize = 0,
            .persistenceApi = nullptr,
            .metadataRouteResolver = &metadataRoute_,
            .endpointPolicy = endpointPolicy_.get(),
            .exitRequested = nullptr,
            .metadataRpcObserver = {},
            .allowDirectoryLag = false,
            .metadataRpcFailureReported = {} };
        rateController_ =
            std::make_shared<MigrateDataRateController>(FLAGS_data_migrate_rate_limit_mb * 1024ul * 1024ul);
        impl_ = std::make_shared<WorkerOcServiceGetImpl>(param, nullptr, nullptr, nullptr, localAddress_,
                                                         rateController_);
        TimerQueue::GetInstance()->Initialize();
    }

    void TearDown() override
    {
        RELEASE_STUBS;
        CommonTest::TearDown();
    }

protected:
    void RouteObjectToMaster(const std::string &objectKey, const HostPort &masterAddress)
    {
        placement_.SetOwner(objectKey, masterAddress);
    }

    void PublishTopologyMember(const HostPort &address)
    {
        cluster::TopologyState topology;
        topology.version = 2;
        topology.members = {
            cluster::Member{ { std::string(16, 'l'), localAddress_.ToString() }, cluster::MemberState::ACTIVE, { 1 } },
            cluster::Member{
                { std::string(16, 'p'), leavingWorkerAddress_.ToString() }, cluster::MemberState::ACTIVE, { 2 } },
            cluster::Member{ { std::string(16, 'r'), address.ToString() }, cluster::MemberState::ACTIVE, { 3 } }
        };
        std::shared_ptr<const cluster::TopologySnapshot> snapshot;
        DS_ASSERT_OK(cluster::TopologySnapshot::Create(std::move(topology), 2, std::string(64, 'b'), snapshot));
        cluster::SnapshotUpdateOutcome outcome;
        DS_ASSERT_OK(snapshots_.Publish(std::move(snapshot), outcome));
    }

    master::QueryMetaInfoPb MakeQueryMeta(uint64_t dataSize = 1)
    {
        master::QueryMetaInfoPb queryMeta;
        queryMeta.mutable_meta()->set_version(1);
        queryMeta.mutable_meta()->set_data_size(dataSize);
        queryMeta.mutable_meta()->mutable_config()->set_data_format(static_cast<uint32_t>(DataFormat::BINARY));
        return queryMeta;
    }

    static std::shared_ptr<SafeObjType> MakeSpilledEntry()
    {
        auto object = std::make_unique<ObjCacheShmUnit>();
        object->SetLifeState(ObjectLifeState::OBJECT_PUBLISHED);
        object->stateInfo.SetDataFormat(DataFormat::BINARY);
        object->stateInfo.SetSpillState(true);
        object->stateInfo.SetPrimaryCopy(true);
        object->SetCreateTime(1);
        object->SetDataSize(1);
        return std::make_shared<SafeObjType>(std::move(object));
    }

    static void ExpectSpillPreserved(SafeObjType &entry, const ObjectInterface *original)
    {
        ASSERT_EQ(entry.Get(), original);
        EXPECT_TRUE(entry->IsPublished());
        EXPECT_TRUE(entry->IsSpilled());
        EXPECT_TRUE(entry->stateInfo.IsPrimaryCopy());
        EXPECT_FALSE(entry->stateInfo.IsCacheInvalid());
        EXPECT_EQ(entry->GetCreateTime(), 1u);
        EXPECT_EQ(entry->GetShmUnit(), nullptr);
    }

    std::shared_ptr<SafeObjType> AddCompleteMigrationObject(const std::string &objectKey, uint64_t version = 1)
    {
        auto object = std::make_unique<ObjCacheShmUnit>();
        object->SetShmUnit(std::make_shared<ShmUnit>());
        object->SetDataSize(1);
        object->SetCreateTime(version);
        object->SetLifeState(ObjectLifeState::OBJECT_PUBLISHED);
        object->stateInfo.SetDataFormat(DataFormat::BINARY);
        object->stateInfo.SetNeedToDelete(true);
        DS_EXPECT_OK(objectTable_->Insert(objectKey, std::move(object)));
        std::shared_ptr<SafeObjType> entry;
        DS_EXPECT_OK(objectTable_->Get(objectKey, entry));
        return entry;
    }

    static Status ReplaceCompleteMigrationObject(const std::shared_ptr<SafeObjType> &entry, uint64_t version)
    {
        auto replacement = std::make_unique<ObjCacheShmUnit>();
        replacement->SetShmUnit(std::make_shared<ShmUnit>());
        replacement->SetDataSize(1);
        replacement->SetCreateTime(version);
        replacement->SetLifeState(ObjectLifeState::OBJECT_PUBLISHED);
        replacement->stateInfo.SetDataFormat(DataFormat::BINARY);
        replacement->stateInfo.SetNeedToDelete(true);
        RETURN_IF_NOT_OK(entry->WLock());
        entry->SetRealObject(std::move(replacement));
        entry->WUnlock();
        return Status::OK();
    }

    struct RemoteGetCleanupState {
        size_t queryMetaCalls = 0;
        size_t removeMetaCalls = 0;
        uint64_t removedVersion = 0;
        master::RemoveMetaReqPb::Cause removeCause = master::RemoveMetaReqPb::NORMAL;
    };

    void InstallRemoteGetFailureApi(const std::string &objectKey, uint64_t firstVersion, uint64_t latestVersion,
                                    RemoteGetCleanupState &state)
    {
        RouteObjectToMaster(objectKey, leavingWorkerAddress_);
        auto api = std::make_shared<MigrateTestWorkerMasterOCApi>(leavingWorkerAddress_, localAddress_);
        api->queryMeta_ = [this, &objectKey, firstVersion, latestVersion,
                           &state](master::QueryMetaReqPb &, uint64_t, master::QueryMetaRspPb &rsp,
                                   std::vector<RpcMessage> &) {
            auto queryMeta = MakeQueryMeta();
            queryMeta.mutable_meta()->set_object_key(objectKey);
            queryMeta.mutable_meta()->set_version(state.queryMetaCalls++ == 0 ? firstVersion : latestVersion);
            queryMeta.set_address(leavingWorkerAddress_.ToString());
            *rsp.add_query_metas() = std::move(queryMeta);
            return Status::OK();
        };
        api->removeMeta_ = [&state](master::RemoveMetaReqPb &req, master::RemoveMetaRspPb &rsp) {
            ++state.removeMetaCalls;
            state.removedVersion = req.version();
            state.removeCause = req.cause();
            *rsp.mutable_success_ids() = { req.ids().begin(), req.ids().end() };
            return Status::OK();
        };
        workerMasterApiManager_->SetDefaultApi(api);
    }

    Status RunRemoteGetFailure(const std::string &objectKey, std::unordered_set<std::string> &failedIds,
                               std::set<ReadKey> &needRetryIds,
                               std::unordered_map<std::string, uint64_t> &failedKeyVersions)
    {
        failedIds.clear();
        needRetryIds.clear();
        return impl_->ProcessObjectsNotExistInLocal({ ReadKey(objectKey) }, 0, failedIds, needRetryIds,
                                                    failedKeyVersions);
    }

    MigrateTestPlacementFacade placement_;
    worker::MetadataRouteResolver metadataRoute_{ &placement_ };
    HostPort localAddress_{ "127.0.0.1", 18888 };
    HostPort leavingWorkerAddress_{ "127.0.0.1", 18889 };
    cluster::TopologySnapshotState snapshots_;
    cluster::MembershipEndpointView membership_{ snapshots_ };
    std::unique_ptr<ObjectEndpointPolicy> endpointPolicy_;
    std::shared_ptr<ObjectTable> objectTable_;
    std::shared_ptr<MigrateTestWorkerMasterApiManager> workerMasterApiManager_;
    WorkerRequestManager requestManager_;
    std::shared_ptr<WorkerOcServiceGetImpl> impl_;
    std::shared_ptr<MigrateDataRateController> rateController_;
};

TEST_F(NotifyRemoteGetMigrationTest, AppendPullPreservesStagedEntriesAndSkipsOnlyFailedKeys)
{
    const std::string source = leavingWorkerAddress_.ToString();
    const std::shared_ptr<object_cache::GetRequest> request;
    const std::vector<std::string> keys{ "first", "invalid", "last" };
    constexpr uint64_t size = 8;
    constexpr uint64_t version = 42;
    WorkerOcServiceGetImpl::StagedReads staged;
    for (const auto &key : keys) {
        auto object = std::make_unique<ObjCacheShmUnit>();
        object->SetAppend();
        object->SetDataSize(size);
        object->SetCreateTime(version);
        object->stateInfo.SetMigrationUnconfirmed(true);
        auto entry = std::make_shared<SafeObjType>(std::move(object));
        const auto offset = key == "invalid" ? size : 0;
        staged.emplace_back(ReadKey(key, offset, size), WorkerOcServiceGetImpl::LockedEntity{ entry, true });
    }
    std::list<WorkerOcServiceGetImpl::GetObjectInfo> infos;
    for (auto &[readKey, entry] : staged) {
        infos.push_back({ &readKey, &entry });
    }
    PerfPoint point(PerfKey::WORKER_BATCH_GET_CONSTRUCT_AND_SEND_PRE);
    HostPort hostAddr;
    Status checkConnectStatus;
    BatchGetObjectRemoteReqPb reqPb;
    bool useFastTransport = false;
    WorkerOcServiceGetImpl::BatchGetRemoteRequestContext batch{
        source, infos, request, point, hostAddr, checkConnectStatus, reqPb, useFastTransport
    };
    std::unordered_set<std::string> failed;
    bool oom = false;
    DS_ASSERT_OK(impl_->ConstructAppendPullRequest(batch, failed, oom));
    EXPECT_FALSE(oom);
    EXPECT_THAT(failed, ElementsAre("invalid"));
    ASSERT_EQ(reqPb.requests_size(), 2);
    EXPECT_FALSE(reqPb.allow_aggregate_gather());
    EXPECT_EQ(reqPb.requests(0).object_key(), keys.front());
    EXPECT_EQ(reqPb.requests(1).object_key(), keys.back());
    ASSERT_EQ(infos.size(), 2u);
    for (const auto &info : infos) {
        const auto &obj = **info.entry->safeObj;
        EXPECT_TRUE(obj.IsAppend());
        EXPECT_TRUE(obj.stateInfo.IsMigrationUnconfirmed());
        EXPECT_EQ(obj.GetCreateTime(), version);
        EXPECT_EQ(obj.GetDataSize(), size);
    }
}

TEST_F(NotifyRemoteGetMigrationTest, OrdinaryBatchRebuildsEntryOnSizeRetry)
{
    const std::string source = leavingWorkerAddress_.ToString();
    const std::shared_ptr<object_cache::GetRequest> request;
    const std::string key = "size-retry";
    constexpr uint64_t firstSize = 8;
    constexpr uint64_t nextSize = 16;
    constexpr uint64_t offset = 1;
    constexpr uint64_t length = 3;
    const ReadKey readKey(key, offset, length);
    auto meta = MakeQueryMeta(firstSize);
    meta.mutable_meta()->set_object_key(key);
    WorkerOcServiceGetImpl::LockedEntity entry{ std::make_shared<SafeObjType>(), true };
    std::list<WorkerOcServiceGetImpl::GetObjectInfo> infos{ { &readKey, &entry, &meta } };
    std::vector<std::string> success;
    std::vector<ReadKey> retry;
    std::unordered_set<std::string> failed;
    std::list<WorkerOcServiceGetImpl::GetObjectInfo> errors;
    WorkerOcServiceGetImpl::BatchGetObjectOutput output{ success, retry, failed, errors };
    for (const auto size : { firstSize, nextSize }) {
        meta.mutable_meta()->set_data_size(size);
        PerfPoint point(PerfKey::WORKER_BATCH_GET_CONSTRUCT_AND_SEND_PRE);
        HostPort hostAddr;
        Status checkConnectStatus;
        BatchGetObjectRemoteReqPb reqPb;
        bool useFastTransport = false;
        WorkerOcServiceGetImpl::BatchGetRemoteRequestContext batch{
            source, infos, request, point, hostAddr, checkConnectStatus, reqPb, useFastTransport
        };
        DS_ASSERT_OK(impl_->ConstructBatchGetRequest(batch, output));
        ASSERT_EQ(reqPb.requests_size(), 1);
        const auto &item = reqPb.requests(0);
        EXPECT_EQ(item.data_size(), size);
        EXPECT_EQ(item.read_offset(), offset);
        EXPECT_EQ(item.read_size(), length);
    }
    EXPECT_TRUE(failed.empty());
}

TEST_F(NotifyRemoteGetMigrationTest, ProcessObjectsNotExistInLocalFailsClosedWhenMetadataOwnerIsDead)
{
    const std::string objectKey = "peer-dead-without-get-request";
    BINEXPECT_CALL(&WorkerOcServiceGetImpl::GetObjectFromPersistenceAndDumpWithoutCopyMeta, (_, _, _, _)).Times(0);
    RouteObjectToMaster(objectKey, leavingWorkerAddress_);
    auto api = std::make_shared<MigrateTestWorkerMasterOCApi>(leavingWorkerAddress_, localAddress_);
    api->queryMeta_ = [](master::QueryMetaReqPb &, uint64_t, master::QueryMetaRspPb &,
                         std::vector<RpcMessage> &) { return Status(K_RPC_PEER_DEAD, "metadata owner is dead"); };
    workerMasterApiManager_->SetDefaultApi(api);

    ScopedRequestContext requestContext;
    GetRequestContext()->reqTimeoutDuration.Init(1'000);
    std::unordered_set<std::string> failedIds;
    std::set<ReadKey> needRetryIds;
    std::unordered_map<std::string, uint64_t> failedKeyVersions;
    auto rc = impl_->ProcessObjectsNotExistInLocal({ ReadKey(objectKey) }, 0, failedIds, needRetryIds,
                                                   failedKeyVersions);

    EXPECT_EQ(rc.GetCode(), K_RPC_PEER_DEAD);
    EXPECT_THAT(failedIds, Contains(objectKey));
    EXPECT_TRUE(needRetryIds.empty());
    EXPECT_EQ(objectTable_->Contains(objectKey).GetCode(), K_NOT_FOUND);
}

TEST_F(NotifyRemoteGetMigrationTest, MetadataAbsentDoesNotReadRawL2Payload)
{
    const std::string objectKey = "metadata-absent";
    RouteObjectToMaster(objectKey, localAddress_);
    auto api = std::make_shared<MigrateTestWorkerMasterOCApi>(localAddress_, localAddress_);
    api->queryMeta_ = [&objectKey](master::QueryMetaReqPb &, uint64_t, master::QueryMetaRspPb &rsp,
                                  std::vector<RpcMessage> &) {
        rsp.add_not_exist_ids(objectKey);
        rsp.add_deleting_versions(0);
        return Status::OK();
    };
    workerMasterApiManager_->SetDefaultApi(api);
    BINEXPECT_CALL(&WorkerOcServiceGetImpl::GetObjectFromPersistenceAndDumpWithoutCopyMeta, (_, _, _, _)).Times(0);

    ScopedRequestContext requestContext;
    GetRequestContext()->reqTimeoutDuration.Init(1'000);
    std::unordered_set<std::string> failedIds;
    std::set<ReadKey> needRetryIds;
    std::unordered_map<std::string, uint64_t> failedKeyVersions;
    auto rc = impl_->ProcessObjectsNotExistInLocal({ ReadKey(objectKey) }, 0, failedIds, needRetryIds,
                                                   failedKeyVersions);

    EXPECT_TRUE(rc.IsOk()) << rc.ToString();
    EXPECT_THAT(failedIds, Contains(objectKey));
    EXPECT_TRUE(needRetryIds.empty());
}

TEST_F(NotifyRemoteGetMigrationTest, OrdinaryRemoteGetDefersMetadataCleanupAndPreservesQueryVersion)
{
    constexpr uint64_t queryMetaVersion = 41;
    constexpr uint64_t latestQueryMetaVersion = 42;
    const std::string objectKey = "ordinary-remote-get-failure";
    RemoteGetCleanupState state;
    InstallRemoteGetFailureApi(objectKey, queryMetaVersion, latestQueryMetaVersion, state);

    ScopedRequestContext requestContext;
    GetRequestContext()->reqTimeoutDuration.Init(REMOTE_GET_CLEANUP_TIMEOUT_MS);
    DS_ASSERT_OK(inject::Set("worker.remote_get_failed", "return(K_RUNTIME_ERROR)"));
    Raii clearInject([]() { (void)inject::Clear("worker.remote_get_failed"); });
    std::unordered_set<std::string> failedIds;
    std::set<ReadKey> needRetryIds;
    std::unordered_map<std::string, uint64_t> failedKeyVersions;

    auto rc = RunRemoteGetFailure(objectKey, failedIds, needRetryIds, failedKeyVersions);

    EXPECT_EQ(rc.GetCode(), K_RUNTIME_ERROR);
    EXPECT_THAT(failedIds, Contains(objectKey));
    EXPECT_TRUE(needRetryIds.empty());
    EXPECT_EQ(state.removeMetaCalls, 0U);
    EXPECT_EQ(failedKeyVersions,
              (std::unordered_map<std::string, uint64_t>{ { objectKey, queryMetaVersion } }));

    EXPECT_EQ(RunRemoteGetFailure(objectKey, failedIds, needRetryIds, failedKeyVersions).GetCode(), K_RUNTIME_ERROR);
    EXPECT_EQ(state.removeMetaCalls, 0U);
    EXPECT_EQ(failedKeyVersions,
              (std::unordered_map<std::string, uint64_t>{ { objectKey, latestQueryMetaVersion } }));

    impl_->DeleteFailedRemoteGetMetas(failedIds, failedKeyVersions);

    EXPECT_EQ(state.removeMetaCalls, 1U);
    EXPECT_EQ(state.removedVersion, latestQueryMetaVersion);
    EXPECT_EQ(state.removeCause, master::RemoveMetaReqPb::ROLLBACK_UNACK);
}

TEST_F(NotifyRemoteGetMigrationTest, OrdinaryRemoteGetCleansRegisteredVersionAfterRetryQueryMetaFailure)
{
    constexpr uint64_t queryMetaVersion = 43;
    static constexpr char beforeBackoff[] = "TryGetObjectFromRemote.BeforeBackoff";
    constexpr size_t pullMisses = 6;
    const std::string objectKey = "ordinary-remote-get-query-meta-retry-failure";
    RouteObjectToMaster(objectKey, leavingWorkerAddress_);
    RemoteGetCleanupState state;
    auto api = std::make_shared<MigrateTestWorkerMasterOCApi>(leavingWorkerAddress_, localAddress_);
    api->queryMeta_ = [this, &objectKey, queryMetaVersion, &state](master::QueryMetaReqPb &req, uint64_t,
                                                                   master::QueryMetaRspPb &rsp,
                                                                   std::vector<RpcMessage> &) {
        EXPECT_FALSE(req.skip_add_location());
        const size_t misses = state.queryMetaCalls++;
        EXPECT_EQ(inject::GetExecuteCount(beforeBackoff), misses > 0 ? misses - 1 : 0);
        if (misses >= pullMisses) {
            return Status(K_RPC_PEER_DEAD, "query meta retry failed");
        }
        auto queryMeta = MakeQueryMeta();
        queryMeta.mutable_meta()->set_object_key(objectKey);
        queryMeta.mutable_meta()->set_version(queryMetaVersion);
        queryMeta.set_address(leavingWorkerAddress_.ToString());
        *rsp.add_query_metas() = std::move(queryMeta);
        return Status::OK();
    };
    api->removeMeta_ = [&state](master::RemoveMetaReqPb &req, master::RemoveMetaRspPb &rsp) {
        ++state.removeMetaCalls;
        state.removedVersion = req.version();
        state.removeCause = req.cause();
        *rsp.mutable_success_ids() = { req.ids().begin(), req.ids().end() };
        return Status::OK();
    };
    workerMasterApiManager_->SetDefaultApi(api);
    auto request = std::make_shared<GetRequest>(AccessRecorderKey::DS_POSIX_GET);
    GetReqPb getReq;
    getReq.add_object_keys(objectKey);
    DS_ASSERT_OK(request->Init("", getReq, nullptr, nullptr, nullptr, ClientKey::Intern("retry-client")));
    ScopedRequestContext requestContext;
    GetRequestContext()->reqTimeoutDuration.Init(REMOTE_GET_CLEANUP_TIMEOUT_MS);
    DS_ASSERT_OK(inject::Set("worker.remote_get_failed", "return(K_WORKER_PULL_OBJECT_NOT_FOUND)"));
    Raii clearInject([]() { (void)inject::Clear("worker.remote_get_failed"); });
    DS_ASSERT_OK(inject::Set(beforeBackoff, "call()"));
    Raii clearBackoff([]() { (void)inject::Clear(beforeBackoff); });

    DS_ASSERT_OK(impl_->TryGetObjectFromRemote(0, request, { ReadKey(objectKey) }));

    EXPECT_EQ(state.queryMetaCalls, pullMisses + 1);
    EXPECT_EQ(state.removeMetaCalls, 1U);
    EXPECT_EQ(state.removedVersion, queryMetaVersion);
    EXPECT_EQ(state.removeCause, master::RemoveMetaReqPb::ROLLBACK_UNACK);
    EXPECT_EQ(request->GetReadyCount(), 1U);
    EXPECT_EQ(request->GetObjects().at(objectKey).rc.GetCode(), K_RPC_PEER_DEAD);
}

TEST_F(NotifyRemoteGetMigrationTest, QueryMetaFailureRollsBackOnlyRegisteredKeys)
{
    ScopedRequestContext context;
    constexpr uint64_t version = 43;
    const std::string registered = "registered";
    const std::string failed = "failed";
    RouteObjectToMaster(registered, localAddress_);
    RouteObjectToMaster(failed, leavingWorkerAddress_);
    auto live = std::make_shared<MigrateTestWorkerMasterOCApi>(localAddress_, localAddress_);
    auto dead = std::make_shared<MigrateTestWorkerMasterOCApi>(leavingWorkerAddress_, localAddress_);
    live->queryMeta_ = [&](master::QueryMetaReqPb &, uint64_t, master::QueryMetaRspPb &rsp,
                           std::vector<RpcMessage> &) {
        auto meta = MakeQueryMeta();
        meta.mutable_meta()->set_object_key(registered);
        meta.mutable_meta()->set_version(version);
        *rsp.add_query_metas() = std::move(meta);
        return Status::OK();
    };
    dead->queryMeta_ = [](master::QueryMetaReqPb &, uint64_t, master::QueryMetaRspPb &, std::vector<RpcMessage> &) {
        return Status(K_RPC_PEER_DEAD, "metadata owner unavailable");
    };
    size_t rollbacks = 0;
    live->removeMeta_ = dead->removeMeta_ = [&](master::RemoveMetaReqPb &req, master::RemoveMetaRspPb &rsp) {
        ++rollbacks;
        EXPECT_THAT(req.ids(), ElementsAre(registered));
        EXPECT_EQ(req.version(), version);
        EXPECT_EQ(req.cause(), master::RemoveMetaReqPb::ROLLBACK_UNACK);
        rsp.add_success_ids(registered);
        return Status::OK();
    };
    workerMasterApiManager_->SetApi(localAddress_, live);
    workerMasterApiManager_->SetApi(leavingWorkerAddress_, dead);
    for (bool partial : { false, true }) {
        GetRequestContext()->reqTimeoutDuration.Init(REMOTE_GET_CLEANUP_TIMEOUT_MS);
        auto request = std::make_shared<GetRequest>(AccessRecorderKey::DS_POSIX_GET);
        std::set<ReadKey> keys{ ReadKey(failed) };
        if (partial) {
            keys.emplace(registered);
        }
        for (const auto &key : keys) {
            request->GetObjects().try_emplace(key.objectKey);
        }
        DS_ASSERT_OK(impl_->TryGetObjectFromRemote(0, request, keys));
        EXPECT_EQ(rollbacks, partial ? 1u : 0u);
        EXPECT_EQ(request->GetReadyCount(), keys.size());
        for (const auto &key : keys) {
            EXPECT_EQ(request->GetObjects().at(key.objectKey).rc.GetCode(), K_RPC_PEER_DEAD);
            EXPECT_EQ(objectTable_->Contains(key.objectKey).GetCode(), K_NOT_FOUND);
        }
    }
}

TEST_F(NotifyRemoteGetMigrationTest, SpillIoFailureCompletesOnceAcrossRemoteRetries)
{
    ScopedRequestContext context;
    constexpr char pull[] = "worker.remote_get_failed";
    constexpr char noRetry[] = "TryGetObjectFromRemote.NoRetry";
    BINEXPECT_CALL(&WorkerOcServiceGetImpl::GetObjectFromQueryMetaResultOnLock, (_, _, _, _, _))
        .WillOnce(Invoke([](const std::shared_ptr<GetRequest> &request, const master::QueryMetaInfoPb &meta,
                            std::vector<RpcMessage> &, ReadObjectKV &, bool) {
            return request->MarkSuccess(meta.meta().object_key(), std::make_unique<GetObjEntryParams>());
        }));

    for (const auto expected : { K_OK, K_NOT_FOUND, K_RPC_PEER_DEAD }) {
        SCOPED_TRACE(expected);
        GetRequestContext()->reqTimeoutDuration.Init(REMOTE_GET_CLEANUP_TIMEOUT_MS);
        const auto damaged = "damaged-" + std::to_string(expected);
        const auto other = "other-" + std::to_string(expected);
        DS_ASSERT_OK(objectTable_->Insert(damaged, MakeSpilledEntry()));
        RouteObjectToMaster(damaged, leavingWorkerAddress_);
        RouteObjectToMaster(other, leavingWorkerAddress_);
        auto request = std::make_shared<GetRequest>(AccessRecorderKey::DS_POSIX_GET);
        request->GetObjects().try_emplace(damaged);
        request->GetObjects().try_emplace(other);
        size_t queries = 0;
        std::set<std::string> removed;
        auto api = std::make_shared<MigrateTestWorkerMasterOCApi>(leavingWorkerAddress_, localAddress_);
        api->queryMeta_ = [&](master::QueryMetaReqPb &req, uint64_t, master::QueryMetaRspPb &rsp,
                              std::vector<RpcMessage> &payloads) {
            if (++queries == 1) {
                auto damagedMeta = MakeQueryMeta();
                damagedMeta.mutable_meta()->set_object_key(damaged);
                *rsp.add_query_metas() = std::move(damagedMeta);
            } else {
                EXPECT_THAT(req.ids(), ElementsAre(other));
                EXPECT_EQ(request->GetObjects().at(damaged).rc.GetCode(), K_IO_ERROR);
            }
            auto meta = MakeQueryMeta();
            meta.mutable_meta()->set_object_key(other);
            meta.set_address(leavingWorkerAddress_.ToString());
            if (queries > 1) {
                meta.add_payload_indexs(0);
                RETURN_IF_NOT_OK(payloads.emplace_back().CopyString("x"));
            }
            *rsp.add_query_metas() = std::move(meta);
            return Status::OK();
        };
        api->removeMeta_ = [&](master::RemoveMetaReqPb &req, master::RemoveMetaRspPb &rsp) {
            EXPECT_EQ(req.cause(), master::RemoveMetaReqPb::ROLLBACK_UNACK);
            removed.insert(req.ids().begin(), req.ids().end());
            *rsp.mutable_success_ids() = { req.ids().begin(), req.ids().end() };
            return Status::OK();
        };
        workerMasterApiManager_->SetDefaultApi(api);
        Raii clear([&] {
            (void)inject::Clear(pull);
            (void)inject::Clear(noRetry);
        });
        DS_ASSERT_OK(inject::Set(pull, expected == K_RPC_PEER_DEAD ? "return(K_RPC_PEER_DEAD)"
                                                                   : "return(K_WORKER_PULL_OBJECT_NOT_FOUND)"));
        if (expected == K_NOT_FOUND) {
            DS_ASSERT_OK(inject::Set(noRetry, "call()"));
        }
        ReadKey key(damaged);
        key.spillFailure = { 1, K_IO_ERROR };
        DS_ASSERT_OK(impl_->TryGetObjectFromRemote(100, request, { key, ReadKey(other) }));
        EXPECT_EQ(queries, expected == K_OK ? 2u : 1u);
        EXPECT_EQ(request->GetReadyCount(), 2u);
        EXPECT_EQ(request->GetNotReadyCount(), 0u);
        EXPECT_EQ(request->GetObjects().at(damaged).rc.GetCode(), K_IO_ERROR);
        EXPECT_EQ(request->GetObjects().at(other).rc.GetCode(), expected);
        EXPECT_EQ(request->GetObjects().at(other).params != nullptr, expected == K_OK);
        EXPECT_EQ(removed.count(damaged), 1u);
        EXPECT_EQ(removed.count(other), expected == K_OK ? 0u : 1u);
    }
}

TEST_F(NotifyRemoteGetMigrationTest, RemoteGetAcceptsOnlyFirstCompletionPerKey)
{
    auto request = std::make_shared<GetRequest>(AccessRecorderKey::DS_POSIX_GET);
    request->GetObjects().try_emplace("failed");
    request->GetObjects().try_emplace("ready");
    DS_ASSERT_OK(request->MarkFailed("failed", Status(K_IO_ERROR, "read failed")));
    DS_ASSERT_OK(request->MarkSuccess("ready", std::make_unique<GetObjEntryParams>()));
    DS_ASSERT_OK(request->MarkFailed("failed", Status(K_NOT_FOUND, "late timeout")));
    DS_ASSERT_OK(request->MarkSuccess("failed", std::make_unique<GetObjEntryParams>()));
    DS_ASSERT_OK(request->MarkFailed("ready", Status(K_NOT_FOUND, "late timeout")));
    EXPECT_EQ(request->GetReadyCount(), 2u);
    EXPECT_EQ(request->GetNotReadyCount(), 0u);
    EXPECT_EQ(request->GetObjects().at("failed").rc.GetCode(), K_IO_ERROR);
    EXPECT_EQ(request->GetObjects().at("failed").params, nullptr);
    DS_EXPECT_OK(request->GetObjects().at("ready").rc);
    EXPECT_NE(request->GetObjects().at("ready").params, nullptr);
}

TEST_F(NotifyRemoteGetMigrationTest, FinalRemoteGetCleanupFiltersRecoveredAttemptVersions)
{
    constexpr uint64_t failedVersion = 51;
    constexpr uint64_t recoveredVersion = 52;
    const std::string failedKey = "final-remote-get-failure";
    const std::string recoveredKey = "recovered-remote-get";
    RouteObjectToMaster(failedKey, leavingWorkerAddress_);
    size_t removeMetaCalls = 0;
    auto api = std::make_shared<MigrateTestWorkerMasterOCApi>(leavingWorkerAddress_, localAddress_);
    api->removeMeta_ = [&](master::RemoveMetaReqPb &req, master::RemoveMetaRspPb &rsp) {
        ++removeMetaCalls;
        EXPECT_THAT(req.ids(), ElementsAre(failedKey));
        EXPECT_EQ(req.version(), failedVersion);
        EXPECT_EQ(req.cause(), master::RemoveMetaReqPb::ROLLBACK_UNACK);
        *rsp.mutable_success_ids() = { req.ids().begin(), req.ids().end() };
        return Status::OK();
    };
    workerMasterApiManager_->SetDefaultApi(api);
    std::unordered_set<std::string> failedIds{ failedKey };
    std::unordered_map<std::string, uint64_t> failedKeyVersions{
        { failedKey, failedVersion }, { recoveredKey, recoveredVersion }
    };
    ScopedRequestContext requestContext;
    GetRequestContext()->reqTimeoutDuration.Init(REMOTE_GET_CLEANUP_TIMEOUT_MS);

    impl_->DeleteFailedRemoteGetMetas(failedIds, failedKeyVersions);

    EXPECT_EQ(removeMetaCalls, 1U);
}

TEST_F(NotifyRemoteGetMigrationTest, LocalPayloadMissReachesResolvedRemoteAndPreservesFailure)
{
    constexpr char hook[] = "worker.before_GetObjectFromRemoteWorkerAndDump";
    Raii clearInject([&] { (void)inject::Clear(hook); });
    ScopedRequestContext requestContext;
    for (const auto &testCase : { std::make_pair(K_RPC_PEER_DEAD, "return(K_RPC_PEER_DEAD)"),
                                 std::make_pair(K_URMA_WAIT_TIMEOUT, "return(K_URMA_WAIT_TIMEOUT)") }) {
        const std::string objectKey = "metadata-only-local-copy";
        auto object = std::make_unique<object_cache::ObjCacheShmUnit>();
        object->SetLifeState(ObjectLifeState::OBJECT_PUBLISHED);
        object->stateInfo.SetDataFormat(DataFormat::BINARY);
        object->stateInfo.SetIncompleted(false);
        auto entry = std::make_shared<SafeObjType>(std::move(object));
        DS_ASSERT_OK(entry->WLock());
        Raii unlock([&] { entry->WUnlock(); });
        const ReadKey readKey(objectKey);
        ReadObjectKV objectKV(readKey, *entry);
        ASSERT_TRUE(entry->Get()->IsGetDataEnablelFromLocal());
        ASSERT_FALSE(entry->Get()->IsShmUnitExistsAndComplete());
        EXPECT_EQ(impl_->KeepObjectDataInMemory(objectKV).GetCode(), K_NOT_FOUND);
        auto queryMeta = MakeQueryMeta();
        queryMeta.mutable_meta()->set_object_key(objectKey);
        queryMeta.mutable_meta()->set_primary_address(leavingWorkerAddress_.ToString());
        queryMeta.set_address(leavingWorkerAddress_.ToString());
        std::vector<RpcMessage> payloads;
        GetRequestContext()->reqTimeoutDuration.Init(1'000);
        DS_ASSERT_OK(inject::Clear(hook));
        DS_ASSERT_OK(inject::Set(hook, testCase.second));

        auto rc = impl_->GetObjectFromAnywhereWithLock(readKey, nullptr, entry, queryMeta, payloads);

        EXPECT_EQ(rc.GetCode(), testCase.first);
        EXPECT_EQ(inject::GetExecuteCount(hook), 1U);
        EXPECT_TRUE(entry->IsWLockedByCurrentThread());
    }
}

TEST_F(NotifyRemoteGetMigrationTest, PrepareFailureRollsBackOnlyNewMigrationEntries)
{
    const std::string first = "a";
    const std::string middle = "b";
    const std::string last = "c";
    auto existing = MakeSpilledEntry();
    const auto *original = existing->Get();
    DS_ASSERT_OK(objectTable_->Insert(middle, existing));
    const std::set<ReadKey> keys{ ReadKey(first), ReadKey(middle), ReadKey(last) };
    NotifyRemoteGetReqPb req;
    req.set_addr(leavingWorkerAddress_.ToString());
    req.set_is_spill(true);
    QueryMetaMap metas;
    for (const auto &key : keys) {
        auto &info = metas[key.objectKey];
        info = MakeQueryMeta();
        info.mutable_meta()->set_object_key(key.objectKey);
        req.add_object_keys(key.objectKey);
        req.add_versions(info.meta().version());
    }
    auto *config = metas.at(middle).mutable_meta()->mutable_config();
    config->set_data_format(static_cast<uint32_t>(DataFormat::LIST));
    NotifyRemoteGetRspPb rsp;
    uint64_t bytes = 0;
    EXPECT_EQ(impl_->ProcessRemoteGetInNotification(req, keys, metas, rsp, bytes).GetCode(), K_INVALID);
    EXPECT_EQ(bytes, 0u);
    EXPECT_THAT(rsp.failed_object_keys(), UnorderedElementsAre(first, middle, last));
    rsp.Clear();
    EXPECT_EQ(objectTable_->Contains(first).GetCode(), K_NOT_FOUND);
    EXPECT_EQ(objectTable_->Contains(last).GetCode(), K_NOT_FOUND);
    std::shared_ptr<SafeObjType> current;
    DS_ASSERT_OK(objectTable_->Get(middle, current));
    ASSERT_EQ(current, existing);
    ExpectSpillPreserved(*current, original);
    config->set_data_format(static_cast<uint32_t>(DataFormat::BINARY));
    using Context = WorkerOcServiceGetImpl::NotifyRemoteGetProcessContext;
    BINEXPECT_CALL(&WorkerOcServiceGetImpl::ProcessRemoteGetInNotificationImpl, (_))
        .WillOnce(Invoke([&](Context &ctx) {
            EXPECT_EQ(ctx.lockedEntries.size(), 3u);
            EXPECT_TRUE(ctx.lockedEntries.at(ReadKey(first)).insert);
            EXPECT_FALSE(ctx.lockedEntries.at(ReadKey(middle)).insert);
            EXPECT_TRUE(ctx.lockedEntries.at(ReadKey(last)).insert);
            ctx.pendingObjects.clear();
            return Status::OK();
        }));
    DS_ASSERT_OK(impl_->ProcessRemoteGetInNotification(req, keys, metas, rsp, bytes));
}

TEST_F(NotifyRemoteGetMigrationTest, BufferedReplacementRetiresSynchronousRecord)
{
    auto *spill = WorkerOcSpill::Instance();
    const auto oldDir = FLAGS_spill_directory;
    const auto oldMode = FLAGS_spill_io_mode;
    spill->ResetForTest();
    Raii restore([&] {
        spill->ResetForTest();
        FLAGS_spill_directory = oldDir;
        FLAGS_spill_io_mode = oldMode;
    });
    FLAGS_spill_directory = "./spill-" + GetStringUuid();
    FLAGS_spill_io_mode = "buffered";
    DS_ASSERT_OK(spill->Init());
    for (const size_t size : { 4096u, 128u * 1024 }) {
        SCOPED_TRACE(size);
        const auto key = "replace-" + std::to_string(size);
        const std::string v1(size, 'a');
        const std::string v2(size, 'b');
        DS_ASSERT_OK(spill->Spill(key, v1.data(), size));
        ASSERT_FALSE(spill->GetObjectLocation(key).empty());
        EXPECT_EQ(spill->GetObjectLocation(key) == SPILL_BUFFER, size == 4096);
        auto entry = MakeSpilledEntry();
        DS_ASSERT_OK(objectTable_->Insert(key, entry));
        DS_ASSERT_OK(entry->WLock());
        Raii unlock([&] { entry->WUnlock(); });
        (*entry)->SetDataSize(size);
        auto meta = MakeQueryMeta(size);
        meta.mutable_meta()->set_object_key(key);
        std::shared_ptr<SafeObjType> staged;
        if (size == 4096) {
            DS_ASSERT_OK(impl_->PrepareRemoteGetEntry(ReadKey(key), meta, *entry, staged));
        }
        meta.mutable_meta()->set_version(2);
        DS_ASSERT_OK(impl_->PrepareRemoteGetEntry(ReadKey(key), meta, *entry, staged));
        ASSERT_EQ(spill->GetSpilledSize(), 0u);
        ASSERT_EQ((*entry)->GetCreateTime(), 2u);
        DS_ASSERT_OK(spill->Spill(key, v2.data(), size));
        auto stale = MakeSpilledEntry();
        const auto *original = stale->Get();
        EXPECT_EQ(impl_->PrepareRemoteGetEntry(ReadKey(key), meta, *stale, staged).GetCode(), K_TRY_AGAIN);
        ExpectSpillPreserved(*stale, original);
        ASSERT_EQ(spill->GetSpilledSize(), size);
        std::string out(size, ' ');
        DS_ASSERT_OK(spill->Get(key, out.data(), out.size()));
        EXPECT_EQ(out, v2);
        DS_ASSERT_OK(spill->Delete(key));
        EXPECT_EQ(spill->GetSpilledSize(), 0u);
    }
}

TEST_F(NotifyRemoteGetMigrationTest, SpillIoErrorOnlyFailsSameVersionWithoutAlternateSource)
{
    const std::string key = "spill-io";
    ReadKey readKey(key);
    readKey.spillFailure = { 1, K_IO_ERROR };
    auto meta = MakeQueryMeta();
    meta.mutable_meta()->set_object_key(key);
    auto check = [&](StatusCode expected) {
        auto entry = MakeSpilledEntry();
        DS_ASSERT_OK(entry->WLock());
        Raii unlock([&] { entry->WUnlock(); });
        const auto *original = entry->Get();
        std::shared_ptr<SafeObjType> staged;
        ASSERT_EQ(impl_->PrepareRemoteGetEntry(readKey, meta, *entry, staged).GetCode(), expected);
        if (meta.meta().version() == readKey.spillFailure.version) {
            ExpectSpillPreserved(*entry, original);
            EXPECT_EQ(staged != nullptr, expected == K_OK);
        } else {
            EXPECT_EQ(staged, nullptr);
            EXPECT_EQ(entry->Get()->GetCreateTime(), meta.meta().version());
            EXPECT_FALSE(entry->Get()->IsSpilled());
        }
    };
    check(K_IO_ERROR);
    meta.set_address(localAddress_.ToString());
    check(K_IO_ERROR);
    meta.set_address(leavingWorkerAddress_.ToString());
    check(K_OK);
    meta.clear_address();
    meta.add_payload_indexs(0);
    check(K_OK);
    meta.clear_payload_indexs();
    meta.mutable_meta()->set_version(2);
    check(K_OK);
}

TEST_F(NotifyRemoteGetMigrationTest, SpillFailureStopsOnMissingReplica)
{
    ScopedRequestContext context;
    constexpr uint64_t version = 1;
    constexpr char pull[] = "worker.remote_get_failed";
    constexpr char noRetry[] = "TryGetObjectFromRemote.NoRetry";
    DS_ASSERT_OK(inject::Set(pull, "return(K_WORKER_PULL_OBJECT_NOT_FOUND)"));
    Raii clear([&] {
        (void)inject::Clear(pull);
        (void)inject::Clear(noRetry);
    });
    auto check = [&](const std::string &key, uint64_t metaVersion, size_t queries, StatusCode expected) {
        RemoteGetCleanupState state;
        InstallRemoteGetFailureApi(key, metaVersion, metaVersion, state);
        auto entry = MakeSpilledEntry();
        const auto *original = entry->Get();
        DS_ASSERT_OK(objectTable_->Insert(key, entry));
        auto request = std::make_shared<GetRequest>(AccessRecorderKey::DS_POSIX_GET);
        request->GetObjects().try_emplace(key);
        GetRequestContext()->reqTimeoutDuration.Init(REMOTE_GET_CLEANUP_TIMEOUT_MS);
        ReadKey readKey(key);
        readKey.spillFailure = { version, K_IO_ERROR };
        DS_ASSERT_OK(impl_->TryGetObjectFromRemote(0, request, { readKey }));
        if (metaVersion == version) {
            ExpectSpillPreserved(*entry, original);
        }
        EXPECT_EQ(state.queryMetaCalls, queries);
        EXPECT_EQ(state.removeMetaCalls, 1u);
        EXPECT_EQ(state.removedVersion, metaVersion);
        EXPECT_EQ(state.removeCause, master::RemoveMetaReqPb::ROLLBACK_UNACK);
        EXPECT_EQ(request->GetObjects().at(key).rc.GetCode(), expected);
        EXPECT_EQ(request->GetReadyCount(), 1u);
    };
    check("spill-missing-replica", version, 2, K_IO_ERROR);
    DS_ASSERT_OK(inject::Set(noRetry, "call()"));
    check("spill-no-retry-budget", version, 1, K_IO_ERROR);
    check("spill-new-version", version + 1, 1, K_NOT_FOUND);
}

TEST_F(NotifyRemoteGetMigrationTest, SpillOomSkipsSameVersionBeforeResolvedRemotePull)
{
    ScopedRequestContext context;
    GetRequestContext()->reqTimeoutDuration.Init(1000);
    const std::string key = "spill-oom";
    auto entry = MakeSpilledEntry();
    const auto *original = entry->Get();
    DS_ASSERT_OK(entry->WLock());
    Raii unlock([&] { entry->WUnlock(); });
    auto queryMeta = MakeQueryMeta();
    queryMeta.mutable_meta()->set_object_key(key);
    queryMeta.set_address(leavingWorkerAddress_.ToString());
    ReadKey readKey(key);
    readKey.spillFailure = { 1, K_OUT_OF_MEMORY };
    constexpr char pull[] = "worker.before_GetObjectFromRemoteWorkerAndDump";
    DS_ASSERT_OK(inject::Set(pull, "return(K_RPC_PEER_DEAD)"));
    Raii clear([&] { (void)inject::Clear(pull); });
    std::vector<RpcMessage> payloads;
    EXPECT_EQ(impl_->GetObjectFromAnywhereWithLock(readKey, nullptr, entry, queryMeta, payloads).GetCode(),
              K_RPC_PEER_DEAD);
    EXPECT_EQ(inject::GetExecuteCount(pull), 1u);
    ExpectSpillPreserved(*entry, original);

    queryMeta.clear_address();
    queryMeta.add_payload_indexs(0);
    EXPECT_EQ(impl_->GetObjectFromAnywhereWithLock(readKey, nullptr, entry, queryMeta, payloads).GetCode(),
              K_RUNTIME_ERROR);
    ExpectSpillPreserved(*entry, original);
}

TEST_F(NotifyRemoteGetMigrationTest, SpillOomBatchPullFailurePreservesOriginal)
{
    ScopedRequestContext context;
    GetRequestContext()->reqTimeoutDuration.Init(REMOTE_GET_CLEANUP_TIMEOUT_MS);
    const std::string key = "spill-batch-oom";
    auto entry = MakeSpilledEntry();
    DS_ASSERT_OK(entry->WLock());
    Raii unlock([&] { entry->WUnlock(); });
    const auto *original = entry->Get();
    ReadKey readKey(key);
    readKey.spillFailure = { 1, K_OUT_OF_MEMORY };
    std::map<ReadKey, WorkerOcServiceGetImpl::LockedEntity> locked;
    locked.emplace(readKey, WorkerOcServiceGetImpl::LockedEntity{ entry, false });
    std::vector<master::QueryMetaInfoPb> metas{ MakeQueryMeta() };
    metas.front().mutable_meta()->set_object_key(key);
    metas.front().set_address(leavingWorkerAddress_.ToString());
    std::vector<RpcMessage> payloads;
    std::unordered_set<std::string> failed;
    std::set<ReadKey> retries;
    constexpr char pull[] = "worker.before_GetObjectFromRemoteWorkerAndDump";
    DS_ASSERT_OK(inject::Set(pull, "return(K_RPC_PEER_DEAD)"));
    Raii clear([&] { (void)inject::Clear(pull); });
    const auto rc = impl_->GetObjectsFromAnywhereBatched(metas, nullptr, payloads, locked, failed, retries);
    EXPECT_EQ(rc.GetCode(), K_RPC_PEER_DEAD);
    EXPECT_EQ(inject::GetExecuteCount(pull), 1u);
    EXPECT_EQ(failed.count(key), 1u);
    EXPECT_TRUE(retries.empty());
    ExpectSpillPreserved(*entry, original);
}

TEST_F(NotifyRemoteGetMigrationTest, SpillOomCommitsOnlyCompleteMatchingRefill)
{
    auto entry = MakeSpilledEntry();
    DS_ASSERT_OK(entry->WLock());
    Raii unlock([&] { entry->WUnlock(); });
    const auto *original = entry->Get();
    const std::string key = "spill-refill";
    ReadKey readKey(key);
    readKey.spillFailure = { 1, K_OUT_OF_MEMORY };
    auto meta = MakeQueryMeta();
    meta.mutable_meta()->set_object_key(key);
    meta.set_address(leavingWorkerAddress_.ToString());
    std::shared_ptr<SafeObjType> staged;
    DS_ASSERT_OK(impl_->PrepareRemoteGetEntry(readKey, meta, *entry, staged));
    ASSERT_NE(staged, nullptr);
    meta.set_requester_location_acked(true);
    auto unit = std::make_shared<ShmUnit>();
    (*staged)->SetShmUnit(unit);
    (*staged)->stateInfo.SetIncompleted(true);
    DS_ASSERT_OK(impl_->CommitSpillRefill(meta, *entry, *staged));
    ExpectSpillPreserved(*entry, original);
    (*staged)->stateInfo.SetIncompleted(false);
    (*staged)->SetCreateTime(2);
    DS_ASSERT_OK(impl_->CommitSpillRefill(meta, *entry, *staged));
    ExpectSpillPreserved(*entry, original);
    (*staged)->SetCreateTime(1);
    DS_ASSERT_OK(impl_->CommitSpillRefill(meta, *entry, *staged));
    EXPECT_EQ(entry->Get(), original);
    EXPECT_EQ((*entry)->GetShmUnit(), unit);
    EXPECT_TRUE((*entry)->IsShmUnitExistsAndComplete());
    EXPECT_TRUE((*entry)->IsSpilled());
    EXPECT_TRUE((*entry)->stateInfo.IsPrimaryCopy());
}

TEST_F(NotifyRemoteGetMigrationTest, SpillOomRollbackOwnsOnlyRegisteredShm)
{
    ScopedRequestContext context;
    GetRequestContext()->reqTimeoutDuration.Init(0);
    const std::string key = "spill-registration";
    auto entry = AddCompleteMigrationObject(key);
    auto *original = entry->Get();
    original->stateInfo.SetPrimaryCopy(true);
    original->stateInfo.SetNeedToDelete(false);
    original->stateInfo.SetSpillState(true);
    DS_ASSERT_OK(original->FreeResources());
    auto meta = MakeQueryMeta();
    meta.mutable_meta()->set_object_key(key);
    auto staged = MakeSpilledEntry();
    auto unit = std::make_shared<ShmUnit>();
    (*staged)->SetShmUnit(unit);

    std::vector<UpdateLocationParam> failed;
    impl_->asyncUpdateLocationManager_ = std::make_unique<AsyncUpdateLocationManager>();
    {
        DS_ASSERT_OK(entry->WLock());
        Raii unlock([&] { entry->WUnlock(); });
        EXPECT_TRUE(impl_->CommitSpillRefill(meta, *entry, *staged).IsError());
        ExpectSpillPreserved(*entry, original);
        DS_ASSERT_OK(impl_->asyncUpdateLocationManager_->Init(
            [&](UpdateLocationTask &&task) { failed = task.ExtractParams(); }));
        auto rc = impl_->CommitSpillRefill(meta, *entry, *staged);
        impl_->asyncUpdateLocationManager_->Stop();
        DS_ASSERT_OK(rc);
        ASSERT_EQ(failed.size(), 1u);
        ASSERT_TRUE(failed.front().refillShm.has_value());
        EXPECT_EQ(failed.front().refillShm->lock(), unit);
        EXPECT_EQ(original->GetShmUnit(), unit);
    }
    impl_->RollbackLocationUpdates(failed);
    ExpectSpillPreserved(*entry, original);

    auto replacement = std::make_shared<ShmUnit>();
    original->SetShmUnit(replacement);
    impl_->RollbackLocationUpdates(failed);
    EXPECT_EQ(original->GetShmUnit(), replacement);
    original->SetShmUnit(unit);
    original->SetCreateTime(2);
    impl_->RollbackLocationUpdates(failed);
    EXPECT_EQ(original->GetShmUnit(), unit);
    original->SetCreateTime(1);
    original->SetShmUnit(replacement);
    staged.reset();
    unit.reset();
    ASSERT_TRUE(failed.front().refillShm->expired());
    impl_->RollbackLocationUpdates(failed);
    EXPECT_EQ(original->GetShmUnit(), replacement);
    EXPECT_TRUE(original->IsSpilled());
}

TEST_F(NotifyRemoteGetMigrationTest, SpillOomAbortedInlineBatchTracksUnprocessedLocations)
{
    const std::string key = "oom-first";
    auto entry = MakeSpilledEntry();
    DS_ASSERT_OK(entry->WLock());
    Raii unlock([&] { entry->WUnlock(); });
    ReadKey readKey(key);
    readKey.spillFailure = { 1, K_OUT_OF_MEMORY };
    std::map<ReadKey, WorkerOcServiceGetImpl::LockedEntity> locked;
    locked.emplace(readKey, WorkerOcServiceGetImpl::LockedEntity{ entry, false });
    std::vector<master::QueryMetaInfoPb> metas{ MakeQueryMeta(), MakeQueryMeta() };
    metas.front().mutable_meta()->set_object_key(key);
    metas.front().add_payload_indexs(0);
    metas.back().mutable_meta()->set_object_key("unprocessed");
    metas.back().add_payload_indexs(1);
    std::vector<RpcMessage> payloads(2);
    DS_ASSERT_OK(payloads.front().CopyString("x"));
    DS_ASSERT_OK(payloads.back().CopyString("y"));
    constexpr char save[] = "SaveBinaryObjectToMemory.error";
    DS_ASSERT_OK(inject::Set(save, "return(K_OUT_OF_MEMORY)"));
    Raii clear([&] { (void)inject::Clear(save); });
    const auto *original = entry->Get();
    std::unordered_set<std::string> failed;
    std::set<ReadKey> retries;
    auto rc = impl_->GetObjectsFromAnywhereSerially(metas, nullptr, payloads, locked, failed, retries);
    EXPECT_EQ(rc.GetCode(), K_OUT_OF_MEMORY);
    EXPECT_EQ(failed.count(key), 1u);
    EXPECT_EQ(failed.count("unprocessed"), 1u);
    EXPECT_EQ(inject::GetExecuteCount(save), 1u);
    ExpectSpillPreserved(*entry, original);
    impl_->UpdateLastBatchError(Status(K_RPC_PEER_DEAD, "late failure"), rc);
    EXPECT_EQ(rc.GetCode(), K_OUT_OF_MEMORY);
}

TEST_F(NotifyRemoteGetMigrationTest, LocalL2ReadErrorDoesNotMasqueradeAsPayloadMiss)
{
    constexpr char hook[] = "worker.before_GetObjectFromRemoteWorkerAndDump";
    std::string oldFallback;
    ASSERT_TRUE(GetCommandLineOption("enable_l2_cache_fallback", oldFallback));
    Raii restore([&] {
        std::string error;
        (void)SetCommandLineOption("enable_l2_cache_fallback", oldFallback, error);
        (void)inject::Clear(hook);
    });
    std::string error;
    ASSERT_TRUE(SetCommandLineOption("enable_l2_cache_fallback", "true", error)) << error;
    const std::string objectKey = "local-l2-read-error";
    auto object = std::make_unique<object_cache::ObjCacheShmUnit>();
    object->stateInfo.SetDataFormat(DataFormat::BINARY);
    object->modeInfo.SetWriteMode(WriteMode::WRITE_THROUGH_L2_CACHE);
    auto entry = std::make_shared<SafeObjType>(std::move(object));
    DS_ASSERT_OK(entry->WLock());
    Raii unlock([&] { entry->WUnlock(); });
    auto queryMeta = MakeQueryMeta();
    queryMeta.mutable_meta()->set_object_key(objectKey);
    queryMeta.set_address(leavingWorkerAddress_.ToString());
    std::vector<RpcMessage> payloads;
    ScopedRequestContext requestContext;
    GetRequestContext()->reqTimeoutDuration.Init(1'000);
    DS_ASSERT_OK(inject::Set(hook, "return(K_RPC_PEER_DEAD)"));

    auto rc = impl_->GetObjectFromAnywhereWithLock(ReadKey(objectKey), nullptr, entry, queryMeta, payloads);

    EXPECT_EQ(rc.GetCode(), K_RUNTIME_ERROR);
    EXPECT_NE(rc.GetMsg().find("persistenceApi is nullptr"), std::string::npos);
    EXPECT_EQ(inject::GetExecuteCount(hook), 0U);
}

#ifdef USE_NPU
TEST_F(NotifyRemoteGetMigrationTest, GetObjectFromAnywhereAllowsNullRequestWithRemoteH2D)
{
    const auto oldAscendDeviceIds = FLAGS_ascend_device_ids;
    std::string oldL2CacheFallback;
    ASSERT_TRUE(GetCommandLineOption("enable_l2_cache_fallback", oldL2CacheFallback));
    Raii restoreFlags([oldAscendDeviceIds, oldL2CacheFallback]() {
        FLAGS_ascend_device_ids = oldAscendDeviceIds;
        std::string errMsg;
        (void)SetCommandLineOption("enable_l2_cache_fallback", oldL2CacheFallback, errMsg);
    });
    FLAGS_ascend_device_ids = "0";
    std::string errMsg;
    ASSERT_TRUE(SetCommandLineOption("enable_l2_cache_fallback", "false", errMsg)) << errMsg;

    const std::string objectKey = "null-request-remote-h2d";
    auto entry = std::make_shared<SafeObjType>();
    ASSERT_TRUE(entry->WLock(true).IsOk());
    Raii unlock([&entry]() { entry->WUnlock(); });
    auto queryMeta = MakeQueryMeta();
    queryMeta.mutable_meta()->set_object_key(objectKey);
    queryMeta.mutable_meta()->mutable_config()->set_data_format(static_cast<uint32_t>(DataFormat::HETERO));
    queryMeta.set_address("");
    std::vector<RpcMessage> payloads;

    ScopedRequestContext requestContext;
    GetRequestContext()->reqTimeoutDuration.Init(1'000);
    auto rc = impl_->GetObjectFromAnywhereWithLock(ReadKey(objectKey), nullptr, entry, queryMeta, payloads);

    EXPECT_TRUE(rc.IsError());
    EXPECT_EQ(objectTable_->Contains(objectKey).GetCode(), K_NOT_FOUND);
}

TEST_F(NotifyRemoteGetMigrationTest, ProcessObjectsNotExistInLocalFailsClosedWhenMetadataRouteIsUnavailable)
{
    const std::string objectKey = "route-failed-without-get-request";
    BINEXPECT_CALL(&WorkerOcServiceGetImpl::GetObjectFromPersistenceAndDumpWithoutCopyMeta, (_, _, _, _)).Times(0);

    ScopedRequestContext requestContext;
    GetRequestContext()->reqTimeoutDuration.Init(1'000);
    std::unordered_set<std::string> failedIds;
    std::set<ReadKey> needRetryIds;
    std::unordered_map<std::string, uint64_t> failedKeyVersions;
    auto rc = impl_->ProcessObjectsNotExistInLocal({ ReadKey(objectKey) }, 0, failedIds, needRetryIds,
                                                   failedKeyVersions);

    EXPECT_EQ(rc.GetCode(), K_NOT_FOUND);
    EXPECT_THAT(failedIds, Contains(objectKey));
    EXPECT_TRUE(needRetryIds.empty());
    EXPECT_EQ(objectTable_->Contains(objectKey).GetCode(), K_NOT_FOUND);
}
#endif

TEST_F(NotifyRemoteGetMigrationTest, DispatchQueryMetadataGroupsKeepsPeerDeadOverOtherErrors)
{
    ScopedRequestContext requestContext;
    GetRequestContext()->reqTimeoutDuration.Init(1'000);

    auto run = [this] {
        std::unordered_map<HostPort, std::vector<std::string>> groups;
        groups.emplace(localAddress_, std::vector<std::string>{ "local-owner-key" });
        groups.emplace(leavingWorkerAddress_, std::vector<std::string>{ "dead-owner-key" });
        EXPECT_EQ(groups.size(), 2U);

        const auto firstAddress = groups.begin()->first;
        const auto secondAddress = std::next(groups.begin())->first;
        const bool firstIsDead = true;
        auto makeApi = [this](const HostPort &masterAddress, Status status) {
            auto api = std::make_shared<MigrateTestWorkerMasterOCApi>(masterAddress, localAddress_);
            api->queryMeta_ = [status](master::QueryMetaReqPb &, uint64_t, master::QueryMetaRspPb &,
                                       std::vector<RpcMessage> &) { return status; };
            return api;
        };
        workerMasterApiManager_->SetApi(
            firstAddress, makeApi(firstAddress, firstIsDead ? Status(K_RPC_PEER_DEAD, "metadata owner is dead")
                                                            : Status(K_RUNTIME_ERROR, "metadata query failed")));
        workerMasterApiManager_->SetApi(
            secondAddress, makeApi(secondAddress, firstIsDead ? Status(K_RUNTIME_ERROR, "metadata query failed")
                                                              : Status(K_RPC_PEER_DEAD, "metadata owner is dead")));

        std::vector<WorkerOcServiceGetImpl::BatchQueryMetaResult> results(groups.size());
        return impl_->DispatchQueryMetadataGroups(groups, 0, results, false);
    };

    EXPECT_EQ(run().GetCode(), K_RPC_PEER_DEAD);
}

TEST_F(NotifyRemoteGetMigrationTest, QueryMetadataKeepsPeerDeadWhenAnotherOwnerResponseIsInvalid)
{
    auto run = [this] {
        const std::string deadKey = "merge-peer-dead";
        const std::string malformedKey = "merge-malformed";
        RouteObjectToMaster(deadKey, leavingWorkerAddress_);
        RouteObjectToMaster(malformedKey, localAddress_);

        auto deadApi = std::make_shared<MigrateTestWorkerMasterOCApi>(leavingWorkerAddress_, localAddress_);
        deadApi->queryMeta_ = [](master::QueryMetaReqPb &, uint64_t, master::QueryMetaRspPb &,
                                 std::vector<RpcMessage> &) {
            return Status(K_RPC_PEER_DEAD, "metadata owner is dead");
        };
        auto malformedApi = std::make_shared<MigrateTestWorkerMasterOCApi>(localAddress_, localAddress_);
        malformedApi->queryMeta_ = [](master::QueryMetaReqPb &, uint64_t, master::QueryMetaRspPb &rsp,
                                      std::vector<RpcMessage> &) {
            rsp.add_not_exist_ids("malformed-response-key");
            return Status::OK();
        };
        workerMasterApiManager_->SetApi(leavingWorkerAddress_, deadApi);
        workerMasterApiManager_->SetApi(localAddress_, malformedApi);

        ScopedRequestContext requestContext;
        GetRequestContext()->reqTimeoutDuration.Init(1'000);
        WorkerOcServiceGetImpl::QueryMetadataFromMasterResult result;
        return impl_->QueryMetadataFromMaster({ deadKey, malformedKey }, 0, result);
    };

    EXPECT_EQ(run().GetCode(), K_RPC_PEER_DEAD);
}

TEST_F(NotifyRemoteGetMigrationTest, QueryMetadataDoesNotMakePeerDeadOwnerAnAbsentCandidate)
{
    const std::string objectKey = "peer-dead-with-metadata";
    RouteObjectToMaster(objectKey, leavingWorkerAddress_);
    auto api = std::make_shared<MigrateTestWorkerMasterOCApi>(leavingWorkerAddress_, localAddress_);
    api->queryMeta_ = [](master::QueryMetaReqPb &, uint64_t, master::QueryMetaRspPb &,
                         std::vector<RpcMessage> &) { return Status(K_RPC_PEER_DEAD, "metadata owner is dead"); };
    workerMasterApiManager_->SetDefaultApi(api);

    ScopedRequestContext requestContext;
    GetRequestContext()->reqTimeoutDuration.Init(1'000);
    WorkerOcServiceGetImpl::QueryMetadataFromMasterResult result;
    auto rc = impl_->QueryMetadataFromMaster({ objectKey }, 0, result);

    EXPECT_EQ(rc.GetCode(), K_RPC_PEER_DEAD);
    EXPECT_TRUE(result.queryMetas.empty());
    EXPECT_TRUE(result.absentObjectKeysWithVersion.empty());
}

TEST_F(NotifyRemoteGetMigrationTest, QueryMetadataPreservesPeerDeadRegardlessOfL2Fallback)
{
    const bool oldEnableL2CacheFallback = FLAGS_enable_l2_cache_fallback;
    Raii restoreFlags([oldEnableL2CacheFallback]() {
        FLAGS_enable_l2_cache_fallback = oldEnableL2CacheFallback;
    });
    FLAGS_enable_l2_cache_fallback = false;

    const std::string objectKey = "peer-dead-with-l2-fallback-disabled";
    RouteObjectToMaster(objectKey, leavingWorkerAddress_);
    auto api = std::make_shared<MigrateTestWorkerMasterOCApi>(leavingWorkerAddress_, localAddress_);
    api->queryMeta_ = [](master::QueryMetaReqPb &, uint64_t, master::QueryMetaRspPb &,
                         std::vector<RpcMessage> &) { return Status(K_RPC_PEER_DEAD, "metadata owner is dead"); };
    workerMasterApiManager_->SetDefaultApi(api);

    ScopedRequestContext requestContext;
    GetRequestContext()->reqTimeoutDuration.Init(1'000);
    WorkerOcServiceGetImpl::QueryMetadataFromMasterResult result;
    auto rc = impl_->QueryMetadataFromMaster({ objectKey }, 0, result);

    EXPECT_EQ(rc.GetCode(), K_RPC_PEER_DEAD);
    EXPECT_TRUE(result.queryMetas.empty());
}

TEST_F(NotifyRemoteGetMigrationTest, QueryMetadataReportsRouteFailureWithoutAbsentCandidate)
{
    WorkerOcServiceGetImpl::QueryMetadataFromMasterResult result;

    auto rc = impl_->QueryMetadataFromMaster({ "route-failed-key" }, 0, result);

    ASSERT_TRUE(rc.IsOk()) << rc.ToString();
    EXPECT_TRUE(result.queryMetas.empty());
    EXPECT_TRUE(result.absentObjectKeysWithVersion.empty());
    ASSERT_EQ(result.routeFailures.size(), 1U);
    EXPECT_EQ(result.routeFailures.at("route-failed-key").GetCode(), K_NOT_FOUND);
}

TEST_F(NotifyRemoteGetMigrationTest, MixedQueryMetadataSeparatesRouteFailureFromMasterHit)
{
    const std::string hitKey = "master-hit-key";
    const std::string routeFailedKey = "route-failed-key";
    const HostPort masterAddress("127.0.0.1", 18890);
    RouteObjectToMaster(hitKey, masterAddress);
    auto api = std::make_shared<MigrateTestWorkerMasterOCApi>(masterAddress, localAddress_);
    api->queryMeta_ = [&hitKey](master::QueryMetaReqPb &req, uint64_t, master::QueryMetaRspPb &rsp,
                               std::vector<RpcMessage> &) {
        EXPECT_THAT(req.ids(), ElementsAre(hitKey));
        auto *queryMeta = rsp.add_query_metas();
        queryMeta->mutable_meta()->set_object_key(hitKey);
        return Status::OK();
    };
    workerMasterApiManager_->SetDefaultApi(api);
    ScopedRequestContext requestContext;
    WorkerOcServiceGetImpl::QueryMetadataFromMasterResult result;

    auto rc = impl_->QueryMetadataFromMaster({ hitKey, routeFailedKey }, 0, result);

    ASSERT_TRUE(rc.IsOk()) << rc.ToString();
    ASSERT_EQ(result.queryMetas.size(), 1);
    EXPECT_EQ(result.queryMetas.front().meta().object_key(), hitKey);
    EXPECT_TRUE(result.absentObjectKeysWithVersion.empty());
    ASSERT_EQ(result.routeFailures.size(), 1U);
    EXPECT_EQ(result.routeFailures.at(routeFailedKey).GetCode(), K_NOT_FOUND);
}

TEST_F(NotifyRemoteGetMigrationTest, SpillPostProcessClearsDeleteFlagAfterPrimaryTransfer)
{
    const std::string objectKey = "obj1";
    const HostPort masterAddress("127.0.0.1", 18890);
    RouteObjectToMaster(objectKey, masterAddress);
    auto api = std::make_shared<MigrateTestWorkerMasterOCApi>(masterAddress, localAddress_);
    workerMasterApiManager_->SetDefaultApi(api);
    size_t replacePrimaryCalls = 0;
    std::shared_ptr<SafeObjType> entry;
    api->replacePrimary_ = [&objectKey, &replacePrimaryCalls, &entry](master::ReplacePrimaryReqPb &req,
                                                                      master::ReplacePrimaryRspPb &rsp) {
        ++replacePrimaryCalls;
        EXPECT_FALSE(entry->IsWLockedByCurrentThread());
        EXPECT_EQ(req.origin_primary_addr(), "127.0.0.1:18889");
        EXPECT_EQ(req.object_infos_size(), 1);
        EXPECT_EQ(req.object_infos(0).object_key(), objectKey);
        rsp.add_success_ids(objectKey);
        return Status::OK();
    };

    auto obj = std::make_unique<ObjCacheShmUnit>();
    obj->SetDataSize(1);
    obj->SetCreateTime(1);
    obj->SetLifeState(ObjectLifeState::OBJECT_PUBLISHED);
    obj->stateInfo.SetDataFormat(DataFormat::BINARY);
    obj->stateInfo.SetNeedToDelete(true);
    DS_ASSERT_OK(objectTable_->Insert(objectKey, std::move(obj)));
    DS_ASSERT_OK(objectTable_->Get(objectKey, entry));

    auto untouchedEntry = std::make_shared<SafeObjType>();
    auto untouchedObj = std::make_unique<ObjCacheShmUnit>();
    untouchedObj->stateInfo.SetDataFormat(DataFormat::BINARY);
    untouchedObj->stateInfo.SetNeedToDelete(true);
    untouchedEntry->SetRealObject(std::move(untouchedObj));

    ASSERT_TRUE(entry->WLock().IsOk());
    ASSERT_TRUE(untouchedEntry->WLock().IsOk());
    ASSERT_TRUE(entry->IsWLockedByCurrentThread());
    ASSERT_TRUE(untouchedEntry->IsWLockedByCurrentThread());

    std::map<ReadKey, WorkerOcServiceGetImpl::LockedEntity> lockedEntries;
    lockedEntries.emplace(ReadKey(objectKey, 0, 1), WorkerOcServiceGetImpl::LockedEntity{ entry, false });
    lockedEntries.emplace(ReadKey("obj2", 0, 1), WorkerOcServiceGetImpl::LockedEntity{ untouchedEntry, false });

    using NotifyRemoteGetGroup =
        std::unordered_map<std::string,
                           std::list<std::pair<std::list<WorkerOcServiceGetImpl::GetObjectInfo>, uint64_t>>>;
    NotifyRemoteGetGroup groupedQueryMetas;
    groupedQueryMetas.emplace("127.0.0.1:18889",
                              std::list<std::pair<std::list<WorkerOcServiceGetImpl::GetObjectInfo>, uint64_t>>{});
    std::vector<std::vector<std::string>> tempSuccessIds{ { objectKey } };
    std::vector<std::vector<ReadKey>> tempNeedRetryIds(1);
    std::vector<std::unordered_set<std::string>> tempFailedIds(1);
    std::set<ReadKey> objectsNeedGetRemote;
    Status lastRc = Status::OK();
    NotifyRemoteGetRspPb rsp;
    auto queryMeta = MakeQueryMeta();
    queryMeta.set_address(leavingWorkerAddress_.ToString());
    QueryMetaMap queryMetas{ { objectKey, std::move(queryMeta) } };
    uint64_t migratedBytes = 0;
    std::map<std::string, uint64_t> unconfirmedObjectVersions;
    std::unordered_set<std::string> failedConfirmationOwners;

    ScopedRequestContext requestContext;
    GetRequestContext()->reqTimeoutDuration.Init(10'000);
    impl_->PostProcessRemoteGetInNotificationImpl(lockedEntries, groupedQueryMetas, tempSuccessIds, tempNeedRetryIds,
                                                  tempFailedIds, objectsNeedGetRemote, lastRc, rsp, queryMetas,
                                                  migratedBytes, unconfirmedObjectVersions, failedConfirmationOwners,
                                                  true);

    EXPECT_EQ(replacePrimaryCalls, 1u);
    EXPECT_FALSE(entry->Get()->stateInfo.IsNeedToDelete());
    EXPECT_TRUE(entry->Get()->stateInfo.IsPrimaryCopy());
    EXPECT_FALSE(entry->Get()->stateInfo.IsMigrationUnconfirmed());
    EXPECT_TRUE(untouchedEntry->Get()->stateInfo.IsNeedToDelete());

    EXPECT_FALSE(entry->IsWLockedByCurrentThread());
    EXPECT_TRUE(untouchedEntry->IsWLockedByCurrentThread());
    untouchedEntry->WUnlock();
}

TEST_F(NotifyRemoteGetMigrationTest, SpillPrimaryFailureMarksPayloadAndSuccessfulRetryConverges)
{
    constexpr uint64_t version = 1;
    constexpr uint64_t dataSize = 1;
    const std::string objectKey = "replace-primary-unconfirmed-payload";
    const HostPort masterAddress("127.0.0.1", 18890);
    RouteObjectToMaster(objectKey, masterAddress);
    auto api = std::make_shared<MigrateTestWorkerMasterOCApi>(masterAddress, localAddress_);
    size_t replacePrimaryCalls = 0;
    workerMasterApiManager_->SetDefaultApi(api);

    auto object = std::make_unique<ObjCacheShmUnit>();
    auto shmUnit = std::make_shared<ShmUnit>();
    object->SetShmUnit(shmUnit);
    object->SetDataSize(dataSize);
    object->SetCreateTime(version);
    object->SetLifeState(ObjectLifeState::OBJECT_PUBLISHED);
    object->stateInfo.SetDataFormat(DataFormat::BINARY);
    object->stateInfo.SetNeedToDelete(true);
    DS_ASSERT_OK(objectTable_->Insert(objectKey, std::move(object)));
    std::shared_ptr<SafeObjType> entry;
    DS_ASSERT_OK(objectTable_->Get(objectKey, entry));
    api->replacePrimary_ = [&replacePrimaryCalls, &entry, &objectKey](master::ReplacePrimaryReqPb &,
                                                                      master::ReplacePrimaryRspPb &rsp) {
        ++replacePrimaryCalls;
        EXPECT_FALSE(entry->IsWLockedByCurrentThread());
        if (replacePrimaryCalls == 1) {
            return Status(K_RPC_UNAVAILABLE, "metadata owner unavailable");
        }
        rsp.add_success_ids(objectKey);
        return Status::OK();
    };
    DS_ASSERT_OK(entry->WLock());
    std::map<ReadKey, WorkerOcServiceGetImpl::LockedEntity> lockedEntries;
    lockedEntries.emplace(ReadKey(objectKey, 0, dataSize), WorkerOcServiceGetImpl::LockedEntity{ entry, false });
    std::vector<std::string> successIds{ objectKey };
    auto queryMeta = MakeQueryMeta(dataSize);
    queryMeta.mutable_meta()->set_object_key(objectKey);
    queryMeta.mutable_meta()->set_version(version);
    queryMeta.set_address(leavingWorkerAddress_.ToString());
    QueryMetaMap queryMetas{ { objectKey, std::move(queryMeta) } };
    NotifyRemoteGetRspPb rsp;
    ScopedRequestContext requestContext;
    GetRequestContext()->reqTimeoutDuration.Init(10'000);
    WorkerOcServiceGetImpl::MigratedObjectIdentities objectIdentities{ { objectKey, entry->Get() } };
    entry->WUnlock();

    impl_->ReplacePrimaryAndPruneFailed(successIds, queryMetas, rsp, lockedEntries, objectIdentities, true);

    EXPECT_TRUE(successIds.empty());
    EXPECT_THAT(rsp.failed_object_keys(), Contains(objectKey));
    EXPECT_TRUE(entry->Get()->stateInfo.IsNeedToDelete());
    EXPECT_TRUE(entry->Get()->stateInfo.IsMigrationUnconfirmed());
    EXPECT_EQ(replacePrimaryCalls, 1U);
    auto newerMeta = queryMetas.at(objectKey).meta();
    newerMeta.set_version(version + 1);
    EXPECT_FALSE(impl_->CanReuseUnconfirmedMigrationPayload(newerMeta, lockedEntries.begin()->second, true));
    newerMeta.set_version(version);
    newerMeta.set_data_size(dataSize + 1);
    EXPECT_FALSE(impl_->CanReuseUnconfirmedMigrationPayload(newerMeta, lockedEntries.begin()->second, true));
    EXPECT_FALSE(impl_->CanReuseUnconfirmedMigrationPayload(queryMetas.at(objectKey).meta(),
                                                            lockedEntries.begin()->second, false));
    EXPECT_TRUE(impl_->CanReuseUnconfirmedMigrationPayload(queryMetas.at(objectKey).meta(),
                                                           lockedEntries.begin()->second, true));
    auto *payloadBeforeRetry = entry->Get();

    NotifyRemoteGetReqPb retryReq;
    retryReq.set_addr(leavingWorkerAddress_.ToString());
    retryReq.set_is_spill(true);
    retryReq.add_object_keys(objectKey);
    retryReq.add_versions(version);
    NotifyRemoteGetRspPb retryRsp;
    uint64_t migratedBytes = 0;
    DS_ASSERT_OK(impl_->ProcessRemoteGetInNotification(retryReq, { ReadKey(objectKey, 0, dataSize) }, queryMetas,
                                                       retryRsp, migratedBytes));
    EXPECT_EQ(replacePrimaryCalls, 2U);
    EXPECT_TRUE(retryRsp.failed_object_keys().empty());
    EXPECT_EQ(entry->Get(), payloadBeforeRetry);
    EXPECT_EQ(entry->Get()->GetShmUnit(), shmUnit);
    EXPECT_FALSE(entry->Get()->stateInfo.IsMigrationUnconfirmed());
    EXPECT_FALSE(entry->Get()->stateInfo.IsNeedToDelete());
    EXPECT_TRUE(entry->Get()->stateInfo.IsPrimaryCopy());
    EXPECT_EQ(migratedBytes, 0U);
}

TEST_F(NotifyRemoteGetMigrationTest, FailedSpillPrimaryConfirmationProtectsSameGenerationReplacement)
{
    const HostPort masterAddress("127.0.0.1", 18890);
    const std::string sameGeneration = "same-generation-replacement";
    const std::string newerGeneration = "newer-generation-replacement";
    const std::vector<std::string> objectKeys{ sameGeneration, newerGeneration };
    std::map<ReadKey, WorkerOcServiceGetImpl::LockedEntity> lockedEntries;
    WorkerOcServiceGetImpl::MigratedObjectIdentities identities;
    QueryMetaMap queryMetas;
    std::unordered_map<std::string, std::shared_ptr<SafeObjType>> entries;
    for (const auto &objectKey : objectKeys) {
        RouteObjectToMaster(objectKey, masterAddress);
        entries[objectKey] = AddCompleteMigrationObject(objectKey);
        lockedEntries.emplace(ReadKey(objectKey, 0, 1),
                              WorkerOcServiceGetImpl::LockedEntity{ entries[objectKey], false });
        identities.emplace(objectKey, entries[objectKey]->Get());
        auto meta = MakeQueryMeta();
        meta.mutable_meta()->set_object_key(objectKey);
        meta.set_address(leavingWorkerAddress_.ToString());
        queryMetas.emplace(objectKey, std::move(meta));
    }
    auto api = std::make_shared<MigrateTestWorkerMasterOCApi>(masterAddress, localAddress_);
    api->replacePrimary_ = [&](master::ReplacePrimaryReqPb &, master::ReplacePrimaryRspPb &) {
        for (const auto &[objectKey, entry] : entries) {
            RETURN_IF_NOT_OK(ReplaceCompleteMigrationObject(entry, objectKey == sameGeneration ? 1 : 2));
        }
        return Status(K_RPC_UNAVAILABLE, "metadata owner unavailable");
    };
    workerMasterApiManager_->SetDefaultApi(api);
    std::vector<std::string> successIds = objectKeys;
    NotifyRemoteGetRspPb rsp;
    ScopedRequestContext requestContext;
    GetRequestContext()->reqTimeoutDuration.Init(10'000);

    impl_->ReplacePrimaryAndPruneFailed(successIds, queryMetas, rsp, lockedEntries, identities, true);

    EXPECT_TRUE(successIds.empty());
    EXPECT_THAT(rsp.failed_object_keys(), UnorderedElementsAre(sameGeneration, newerGeneration));
    EXPECT_NE(entries[sameGeneration]->Get(), identities[sameGeneration]);
    EXPECT_EQ(entries[sameGeneration]->Get()->GetCreateTime(), 1U);
    EXPECT_EQ(entries[sameGeneration]->Get()->GetDataSize(), 1U);
    EXPECT_TRUE(entries[sameGeneration]->Get()->HasCompleteMigrationPayload());
    EXPECT_TRUE(entries[sameGeneration]->Get()->stateInfo.IsMigrationUnconfirmed());
    EXPECT_FALSE(entries[newerGeneration]->Get()->stateInfo.IsMigrationUnconfirmed());
}

TEST_F(NotifyRemoteGetMigrationTest, UnconfirmedNotifyRemoteGetObjectIsFreedAndErasedBeforeUnlock)
{
    const std::string objectKey = "unconfirmed_notify_remote_get";
    auto object = std::make_unique<ObjCacheShmUnit>();
    object->SetCreateTime(42);
    object->stateInfo.SetDataFormat(DataFormat::BINARY);
    objectTable_->Insert(objectKey, std::move(object));

    std::shared_ptr<SafeObjType> entry;
    DS_ASSERT_OK(objectTable_->Get(objectKey, entry));
    DS_ASSERT_OK(entry->WLock());
    std::map<ReadKey, WorkerOcServiceGetImpl::LockedEntity> lockedEntries;
    lockedEntries.emplace(ReadKey(objectKey), WorkerOcServiceGetImpl::LockedEntity{ entry, true });

    impl_->FreeAndUnlockUnconfirmedNotifyRemoteGetObjects({ { objectKey, 42 } }, lockedEntries);

    EXPECT_FALSE(objectTable_->Contains(objectKey));
    EXPECT_FALSE(entry->IsWLockedByCurrentThread());
}

TEST_F(NotifyRemoteGetMigrationTest, TransferFailureReleasesShmBeforeUnlock)
{
    const std::string objectKey = "notify_remote_get_transfer_failure";
    auto object = std::make_unique<ObjCacheShmUnit>();
    object->SetShmUnit(std::make_shared<ShmUnit>());
    auto entry = std::make_shared<SafeObjType>(std::move(object));
    DS_ASSERT_OK(entry->WLock());
    WorkerOcServiceGetImpl::LockedEntity lockedEntity{ entry, false };
    ReadKey readKey(objectKey);
    auto queryMeta = MakeQueryMeta();
    queryMeta.mutable_meta()->set_object_key(objectKey);
    WorkerOcServiceGetImpl::GetObjectInfo failedInfo{
        .readKey = &readKey,
        .entry = &lockedEntity,
        .queryMeta = &queryMeta,
    };
    std::vector<std::list<WorkerOcServiceGetImpl::GetObjectInfo>> failedMetas(1);
    failedMetas.front().emplace_back(failedInfo);

    std::unordered_map<std::string, uint64_t> failedKeyVersions;
    impl_->CleanupFailedRemoteGetMetas(failedMetas, failedKeyVersions);

    EXPECT_EQ(entry->Get()->GetShmUnit(), nullptr);
    EXPECT_EQ(entry->Get()->GetLifeState(), ObjectLifeState::OBJECT_INVALID);
    EXPECT_TRUE(entry->Get()->stateInfo.IsCacheInvalid());
    EXPECT_TRUE(entry->IsWLockedByCurrentThread());
    EXPECT_EQ(failedKeyVersions, (std::unordered_map<std::string, uint64_t>{ { objectKey, 1 } }));
    entry->WUnlock();
}

TEST_F(NotifyRemoteGetMigrationTest, TransferFailureCleansInsertedEntriesAndBatchesMetadataRemoval)
{
    constexpr size_t objectCount = 32;
    const uint64_t objectDataSize = FLAGS_batch_get_threshold_mb * 1024ul * 1024ul;
    ASSERT_GT(objectDataSize, 0U);
    const HostPort masterAddress("127.0.0.1", 18890);
    NotifyRemoteGetReqPb req;
    req.set_addr(leavingWorkerAddress_.ToString());
    QueryMetaMap queryMetas;
    for (size_t i = 0; i < objectCount; ++i) {
        const auto objectKey = "notify_remote_get_transfer_failure_" + std::to_string(i);
        req.add_object_keys(objectKey);
        req.add_versions(1);
        auto queryMeta = MakeQueryMeta(objectDataSize);
        queryMeta.mutable_meta()->set_object_key(objectKey);
        queryMetas.emplace(objectKey, std::move(queryMeta));
        RouteObjectToMaster(objectKey, masterAddress);
    }

    size_t removeMetaCalls = 0;
    std::vector<std::string> removedKeys;
    auto api = std::make_shared<MigrateTestWorkerMasterOCApi>(masterAddress, localAddress_);
    api->removeMeta_ = [&](master::RemoveMetaReqPb &removeReq, master::RemoveMetaRspPb &removeRsp) {
        ++removeMetaCalls;
        removedKeys.assign(removeReq.ids().begin(), removeReq.ids().end());
        for (const auto &objectKey : removeReq.ids()) {
            EXPECT_FALSE(objectTable_->Contains(objectKey).IsOk());
            removeRsp.add_success_ids(objectKey);
        }
        return Status::OK();
    };
    workerMasterApiManager_->SetDefaultApi(api);

    ScopedRequestContext requestContext;
    GetRequestContext()->reqTimeoutDuration.Init(10'000);
    DS_ASSERT_OK(inject::Set("worker.remote_get_failed", "return(K_RUNTIME_ERROR)"));
    Raii clearInject([]() { (void)inject::Clear("worker.remote_get_failed"); });
    NotifyRemoteGetRspPb rsp;

    auto rc = impl_->NotifyRemoteGet(req, queryMetas, rsp);

    EXPECT_EQ(rc.GetCode(), K_RUNTIME_ERROR);
    EXPECT_EQ(rsp.failed_object_keys_size(), objectCount);
    EXPECT_EQ(removeMetaCalls, 1U);
    EXPECT_EQ(removedKeys.size(), objectCount);
    for (const auto &objectKey : req.object_keys()) {
        EXPECT_FALSE(objectTable_->Contains(objectKey).IsOk());
        std::shared_ptr<SafeObjType> replacement;
        bool inserted = false;
        DS_ASSERT_OK(objectTable_->ReserveGetAndLock(objectKey, replacement, inserted));
        EXPECT_TRUE(inserted);
        DS_ASSERT_OK(objectTable_->Erase(objectKey, *replacement));
        replacement->WUnlock();
    }
}

TEST_F(NotifyRemoteGetMigrationTest, NotifyRemoteGetReturnsFailedKeyWhenMasterDoesNotConfirmCopyMeta)
{
    const std::string objectKey = "notify_remote_get_unconfirmed";
    const HostPort masterAddress("127.0.0.1:18889");
    RouteObjectToMaster(objectKey, masterAddress);
    auto api = std::make_shared<MigrateTestWorkerMasterOCApi>(masterAddress, localAddress_);
    api->createMultiCopyMeta_ = [](master::CreateMultiCopyMetaReqPb &, master::CreateMultiCopyMetaRspPb &) {
        return Status::OK();  // Version-expired copy-meta requests are OK but deliberately unconfirmed.
    };
    workerMasterApiManager_->SetDefaultApi(api);

    auto entry = std::make_shared<SafeObjType>(std::make_unique<ObjCacheShmUnit>());
    entry->Get()->SetCreateTime(42);
    ASSERT_TRUE(entry->WLock().IsOk());
    std::map<ReadKey, WorkerOcServiceGetImpl::LockedEntity> lockedEntries;
    lockedEntries.emplace(ReadKey(objectKey, 0, 1), WorkerOcServiceGetImpl::LockedEntity{ entry, true });
    using NotifyRemoteGetGroup =
        std::unordered_map<std::string,
                           std::list<std::pair<std::list<WorkerOcServiceGetImpl::GetObjectInfo>, uint64_t>>>;
    NotifyRemoteGetGroup groupedQueryMetas;
    groupedQueryMetas.emplace("leaving-worker", NotifyRemoteGetGroup::mapped_type{});
    std::vector<std::vector<std::string>> tempSuccessIds{ { objectKey } };
    std::vector<std::vector<ReadKey>> tempNeedRetryIds(1);
    std::vector<std::unordered_set<std::string>> tempFailedIds(1);
    std::set<ReadKey> objectsNeedGetRemote;
    QueryMetaMap queryMetas{ { objectKey, MakeQueryMeta() } };
    Status lastRc = Status::OK();
    NotifyRemoteGetRspPb rsp;
    uint64_t migratedBytes = 0;
    std::map<std::string, uint64_t> unconfirmedObjectVersions;
    std::unordered_set<std::string> failedConfirmationOwners;
    ScopedRequestContext requestContext;

    impl_->PostProcessRemoteGetInNotificationImpl(lockedEntries, groupedQueryMetas, tempSuccessIds, tempNeedRetryIds,
                                                  tempFailedIds, objectsNeedGetRemote, lastRc, rsp, queryMetas,
                                                  migratedBytes, unconfirmedObjectVersions, failedConfirmationOwners,
                                                  false);

    EXPECT_THAT(rsp.failed_object_keys(), Contains(objectKey));
    EXPECT_EQ(unconfirmedObjectVersions.at(objectKey), 42);
    EXPECT_EQ(migratedBytes, 1);
    entry->WUnlock();
}

TEST_F(NotifyRemoteGetMigrationTest, NotifyRemoteGetAcceptsOnlyExplicitlyConfirmedCopyMeta)
{
    const std::string objectKey = "notify_remote_get_confirmed";
    const HostPort masterAddress("127.0.0.1:18889");
    RouteObjectToMaster(objectKey, masterAddress);
    auto api = std::make_shared<MigrateTestWorkerMasterOCApi>(masterAddress, localAddress_);
    api->createMultiCopyMeta_ = [objectKey](master::CreateMultiCopyMetaReqPb &, master::CreateMultiCopyMetaRspPb &rsp) {
        rsp.add_confirmed_object_keys(objectKey);
        return Status::OK();
    };
    workerMasterApiManager_->SetDefaultApi(api);
    QueryMetaMap queryMetas{ { objectKey, MakeQueryMeta() } };
    std::vector<std::string> confirmedIds;
    std::unordered_set<std::string> failedIds;
    std::unordered_set<std::string> failedConfirmationOwners;
    ScopedRequestContext requestContext;

    impl_->ConfirmCopyMetaForNotifyRemoteGet({ objectKey }, queryMetas, confirmedIds, failedIds,
                                              failedConfirmationOwners, false);

    EXPECT_THAT(confirmedIds, ElementsAre(objectKey));
    EXPECT_TRUE(failedIds.empty());
}

TEST_F(NotifyRemoteGetMigrationTest, NotifyRemoteGetFollowsCopyMetaRedirectAfterMetadataMigration)
{
    const std::string objectKey = "notify_remote_get_redirected";
    auto &portAllocator = st::TestPortAllocator::Instance();
    portAllocator.SetOwnerInfo("ds_ut_object", "copy-meta-redirect", GetTestCaseDataDir());
    std::vector<st::TestPortLease> masterPortLeases;
    DS_ASSERT_OK(portAllocator.ReserveBatch({ "old-master", "new-master" }, masterPortLeases));
    Raii releaseMasterPorts([&portAllocator, &masterPortLeases]() {
        for (const auto &lease : masterPortLeases) {
            portAllocator.Release(lease.Port());
        }
    });
    ASSERT_EQ(masterPortLeases.size(), 2);
    const HostPort oldMasterAddress("127.0.0.1", masterPortLeases[0].Port());
    const HostPort newMasterAddress("127.0.0.1", masterPortLeases[1].Port());
    RouteObjectToMaster(objectKey, oldMasterAddress);

    auto oldMasterApi = std::make_shared<MigrateTestWorkerMasterOCApi>(oldMasterAddress, localAddress_);
    auto newMasterApi = std::make_shared<MigrateTestWorkerMasterOCApi>(newMasterAddress, localAddress_);
    size_t oldMasterCalls = 0;
    size_t newMasterCalls = 0;
    oldMasterApi->createMultiCopyMeta_ = [&](master::CreateMultiCopyMetaReqPb &req,
                                               master::CreateMultiCopyMetaRspPb &rsp) {
        ++oldMasterCalls;
        EXPECT_TRUE(req.redirect());
        EXPECT_EQ(req.multi_copy_meta_req_elems_size(), 1);
        if (req.multi_copy_meta_req_elems_size() == 1) {
            EXPECT_EQ(req.multi_copy_meta_req_elems(0).object_key(), objectKey);
        }
        auto *redirect = rsp.add_info();
        redirect->set_redirect_meta_address(newMasterAddress.ToString());
        redirect->add_change_meta_ids(objectKey);
        return Status::OK();
    };
    newMasterApi->createMultiCopyMeta_ = [&](master::CreateMultiCopyMetaReqPb &req,
                                               master::CreateMultiCopyMetaRspPb &rsp) {
        ++newMasterCalls;
        EXPECT_FALSE(req.redirect());
        EXPECT_EQ(req.multi_copy_meta_req_elems_size(), 1);
        if (req.multi_copy_meta_req_elems_size() == 1) {
            EXPECT_EQ(req.multi_copy_meta_req_elems(0).object_key(), objectKey);
        }
        rsp.add_confirmed_object_keys(objectKey);
        return Status::OK();
    };
    workerMasterApiManager_->SetApi(oldMasterAddress, oldMasterApi);
    workerMasterApiManager_->SetApi(newMasterAddress, newMasterApi);

    QueryMetaMap queryMetas{ { objectKey, MakeQueryMeta() } };
    std::vector<std::string> confirmedIds;
    std::unordered_set<std::string> failedIds;
    std::unordered_set<std::string> failedConfirmationOwners;
    ScopedRequestContext requestContext;

    impl_->ConfirmCopyMetaForNotifyRemoteGet({ objectKey }, queryMetas, confirmedIds, failedIds,
                                              failedConfirmationOwners, false);

    EXPECT_EQ(oldMasterCalls, 1);
    EXPECT_EQ(newMasterCalls, 1);
    EXPECT_THAT(confirmedIds, ElementsAre(objectKey));
    EXPECT_TRUE(failedIds.empty());
    EXPECT_TRUE(failedConfirmationOwners.empty());
}

TEST_F(NotifyRemoteGetMigrationTest, NotifyRemoteGetFollowsReplacePrimaryRedirectAfterMetadataMigration)
{
    const std::string objectKey = "notify_remote_get_replace_primary_redirected";
    const HostPort oldMasterAddress("127.0.0.1", 18891);
    const HostPort newMasterAddress("127.0.0.1", 18892);
    RouteObjectToMaster(objectKey, oldMasterAddress);
    PublishTopologyMember(newMasterAddress);

    auto oldMasterApi = std::make_shared<MigrateTestWorkerMasterOCApi>(oldMasterAddress, localAddress_);
    auto newMasterApi = std::make_shared<MigrateTestWorkerMasterOCApi>(newMasterAddress, localAddress_);
    size_t oldMasterCalls = 0;
    size_t newMasterCalls = 0;
    oldMasterApi->replacePrimary_ = [&](master::ReplacePrimaryReqPb &req, master::ReplacePrimaryRspPb &rsp) {
        ++oldMasterCalls;
        EXPECT_TRUE(req.redirect());
        EXPECT_EQ(req.object_infos_size(), 1);
        if (req.object_infos_size() == 1) {
            EXPECT_EQ(req.object_infos(0).object_key(), objectKey);
        }
        auto *redirect = rsp.add_info();
        redirect->set_redirect_meta_address(newMasterAddress.ToString());
        redirect->add_change_meta_ids(objectKey);
        return Status::OK();
    };
    newMasterApi->replacePrimary_ = [&](master::ReplacePrimaryReqPb &req, master::ReplacePrimaryRspPb &rsp) {
        ++newMasterCalls;
        EXPECT_FALSE(req.redirect());
        EXPECT_EQ(req.object_infos_size(), 1);
        if (req.object_infos_size() == 1) {
            EXPECT_EQ(req.object_infos(0).object_key(), objectKey);
        }
        rsp.add_success_ids(objectKey);
        return Status::OK();
    };
    workerMasterApiManager_->SetApi(oldMasterAddress, oldMasterApi);
    workerMasterApiManager_->SetApi(newMasterAddress, newMasterApi);

    auto queryMeta = MakeQueryMeta();
    queryMeta.set_address(leavingWorkerAddress_.ToString());
    QueryMetaMap queryMetas{ { objectKey, std::move(queryMeta) } };
    NotifyRemoteGetRspPb rsp;
    ScopedRequestContext requestContext;
    GetRequestContext()->reqTimeoutDuration.Init(10'000);

    auto outcome = impl_->ReplacePrimaryForNotifyRemoteGet({ objectKey }, queryMetas, rsp);

    EXPECT_EQ(oldMasterCalls, 1u);
    EXPECT_EQ(newMasterCalls, 1u);
    EXPECT_EQ(rsp.failed_object_keys_size(), 0);
    EXPECT_THAT(outcome.confirmedIds, Contains(objectKey));
    EXPECT_TRUE(outcome.expiredIds.empty());
}

TEST_F(NotifyRemoteGetMigrationTest, NotifyRemoteGetRejectsReplacePrimaryRedirectOutsideTopology)
{
    const std::string objectKey = "notify_remote_get_rejected_replace_primary_redirect";
    const HostPort oldMasterAddress("127.0.0.1", 18891);
    const HostPort rejectedMasterAddress("127.0.0.1", 18893);
    RouteObjectToMaster(objectKey, oldMasterAddress);
    auto oldMasterApi = std::make_shared<MigrateTestWorkerMasterOCApi>(oldMasterAddress, localAddress_);
    auto rejectedMasterApi = std::make_shared<MigrateTestWorkerMasterOCApi>(rejectedMasterAddress, localAddress_);
    size_t rejectedMasterCalls = 0;
    oldMasterApi->replacePrimary_ = [&](master::ReplacePrimaryReqPb &, master::ReplacePrimaryRspPb &rsp) {
        auto *redirect = rsp.add_info();
        redirect->set_redirect_meta_address(rejectedMasterAddress.ToString());
        redirect->add_change_meta_ids(objectKey);
        return Status::OK();
    };
    rejectedMasterApi->replacePrimary_ = [&](master::ReplacePrimaryReqPb &, master::ReplacePrimaryRspPb &) {
        ++rejectedMasterCalls;
        return Status::OK();
    };
    workerMasterApiManager_->SetApi(oldMasterAddress, oldMasterApi);
    workerMasterApiManager_->SetApi(rejectedMasterAddress, rejectedMasterApi);
    auto queryMeta = MakeQueryMeta();
    queryMeta.set_address(leavingWorkerAddress_.ToString());
    QueryMetaMap queryMetas{ { objectKey, std::move(queryMeta) } };
    NotifyRemoteGetRspPb rsp;
    ScopedRequestContext requestContext;
    GetRequestContext()->reqTimeoutDuration.Init(10'000);

    auto outcome = impl_->ReplacePrimaryForNotifyRemoteGet({ objectKey }, queryMetas, rsp);

    EXPECT_EQ(rejectedMasterCalls, 0U);
    EXPECT_TRUE(outcome.confirmedIds.empty());
    EXPECT_THAT(outcome.failedIds, Contains(objectKey));
    EXPECT_THAT(rsp.failed_object_keys(), Contains(objectKey));
}

TEST_F(NotifyRemoteGetMigrationTest, ExpiredSpillPrimarySwitchRemainsDeletableAndCannotRecoverMetadata)
{
    constexpr uint64_t version = 1;
    constexpr uint64_t dataSize = 1;
    const std::string objectKey = "expired-primary-switch";
    const HostPort masterAddress("127.0.0.1", 18893);
    RouteObjectToMaster(objectKey, masterAddress);
    auto api = std::make_shared<MigrateTestWorkerMasterOCApi>(masterAddress, localAddress_);
    api->replacePrimary_ = [&objectKey](master::ReplacePrimaryReqPb &, master::ReplacePrimaryRspPb &rsp) {
        rsp.add_expired_ids(objectKey);
        return Status::OK();
    };
    workerMasterApiManager_->SetDefaultApi(api);

    auto object = std::make_unique<ObjCacheShmUnit>();
    object->SetShmUnit(std::make_shared<ShmUnit>());
    object->SetDataSize(dataSize);
    object->SetCreateTime(version);
    object->SetLifeState(ObjectLifeState::OBJECT_PUBLISHED);
    object->stateInfo.SetDataFormat(DataFormat::BINARY);
    object->stateInfo.SetNeedToDelete(true);
    DS_ASSERT_OK(objectTable_->Insert(objectKey, std::move(object)));
    std::shared_ptr<SafeObjType> entry;
    DS_ASSERT_OK(objectTable_->Get(objectKey, entry));
    std::map<ReadKey, WorkerOcServiceGetImpl::LockedEntity> lockedEntries;
    lockedEntries.emplace(ReadKey(objectKey, 0, dataSize), WorkerOcServiceGetImpl::LockedEntity{ entry, false });
    WorkerOcServiceGetImpl::MigratedObjectIdentities objectIdentities{ { objectKey, entry->Get() } };
    auto queryMeta = MakeQueryMeta(dataSize);
    queryMeta.mutable_meta()->set_object_key(objectKey);
    queryMeta.mutable_meta()->set_version(version);
    queryMeta.set_address(leavingWorkerAddress_.ToString());
    QueryMetaMap queryMetas{ { objectKey, std::move(queryMeta) } };
    std::vector<std::string> successIds{ objectKey };
    NotifyRemoteGetRspPb rsp;
    ScopedRequestContext requestContext;
    GetRequestContext()->reqTimeoutDuration.Init(10'000);

    impl_->ReplacePrimaryAndPruneFailed(successIds, queryMetas, rsp, lockedEntries, objectIdentities, true);

    EXPECT_TRUE(successIds.empty());
    EXPECT_THAT(rsp.failed_object_keys(), Contains(objectKey));
    EXPECT_TRUE(entry->Get()->stateInfo.IsNeedToDelete());
    EXPECT_FALSE(entry->Get()->stateInfo.IsPrimaryCopy());
    EXPECT_FALSE(entry->Get()->stateInfo.IsMigrationUnconfirmed());
    EXPECT_TRUE(entry->Get()->stateInfo.IsMigrationExpired());
}

TEST_F(NotifyRemoteGetMigrationTest, NotifyRemoteGetRejectsCopyMetaPersistenceFailure)
{
    const std::string objectKey = "notify_remote_get_persistence_failure";
    const HostPort masterAddress("127.0.0.1:18889");
    RouteObjectToMaster(objectKey, masterAddress);
    auto api = std::make_shared<MigrateTestWorkerMasterOCApi>(masterAddress, localAddress_);
    api->createMultiCopyMeta_ = [objectKey](master::CreateMultiCopyMetaReqPb &, master::CreateMultiCopyMetaRspPb &rsp) {
        rsp.add_failed_object_keys(objectKey);  // Master could not persist the newly added location.
        return Status::OK();
    };
    workerMasterApiManager_->SetDefaultApi(api);
    QueryMetaMap queryMetas{ { objectKey, MakeQueryMeta() } };
    std::vector<std::string> confirmedIds;
    std::unordered_set<std::string> failedIds;
    std::unordered_set<std::string> failedConfirmationOwners;
    ScopedRequestContext requestContext;

    impl_->ConfirmCopyMetaForNotifyRemoteGet({ objectKey }, queryMetas, confirmedIds, failedIds,
                                              failedConfirmationOwners, false);

    EXPECT_TRUE(confirmedIds.empty());
    EXPECT_THAT(failedIds, Contains(objectKey));
}

TEST_F(NotifyRemoteGetMigrationTest, NotifyRemoteGetShortCircuitsFailedConfirmationOwner)
{
    const std::string objectKey = "notify_remote_get_confirmation_owner_failure";
    const HostPort masterAddress("127.0.0.1:18889");
    RouteObjectToMaster(objectKey, masterAddress);
    auto api = std::make_shared<MigrateTestWorkerMasterOCApi>(masterAddress, localAddress_);
    int requestCount = 0;
    api->createMultiCopyMeta_ = [&requestCount](master::CreateMultiCopyMetaReqPb &,
                                                master::CreateMultiCopyMetaRspPb &) {
        ++requestCount;
        return Status(K_RPC_UNAVAILABLE, "master unavailable");
    };
    workerMasterApiManager_->SetDefaultApi(api);
    QueryMetaMap queryMetas{ { objectKey, MakeQueryMeta() } };
    std::unordered_set<std::string> failedConfirmationOwners;
    ScopedRequestContext requestContext;
    std::vector<std::string> confirmedIds;
    std::unordered_set<std::string> failedIds;

    impl_->ConfirmCopyMetaForNotifyRemoteGet({ objectKey }, queryMetas, confirmedIds, failedIds,
                                              failedConfirmationOwners, false);
    confirmedIds.clear();
    failedIds.clear();
    impl_->ConfirmCopyMetaForNotifyRemoteGet({ objectKey }, queryMetas, confirmedIds, failedIds,
                                              failedConfirmationOwners, false);

    EXPECT_EQ(requestCount, 1);
    EXPECT_TRUE(confirmedIds.empty());
    EXPECT_THAT(failedIds, Contains(objectKey));
}

TEST_F(NotifyRemoteGetMigrationTest, UsesInjectedRateController)
{
    ASSERT_EQ(impl_->rateController_, rateController_);
}

TEST_F(NotifyRemoteGetMigrationTest, NotifyRemoteGetRateLimitUsesMigratedBytes)
{
    const uint64_t maxBandwidth = FLAGS_data_migrate_rate_limit_mb * 1024ul * 1024ul;
    const uint64_t migratedBytes = maxBandwidth / 4;
    uint64_t firstAvailableBandwidth = maxBandwidth - migratedBytes;
    uint64_t firstRate = MigrateDataRateController::CalculateSmoothedRate(maxBandwidth / 2, firstAvailableBandwidth);
    ASSERT_EQ(firstRate, (maxBandwidth / 2 + firstAvailableBandwidth) / 2);

    ASSERT_EQ(MigrateDataRateController::CalculateSmoothedRate(firstRate, 0), 0);
}

TEST_F(MigrateDataServiceTest, MetadataNotFoundSkipsObjectAndDoesNotCallReplacePrimary)
{
    RELEASE_STUBS;
    constexpr uint32_t count = 2;
    auto req = MakeSpillReqWithObjects("SkipTest_", count);
    auto expectedKeys = MakeExpectedKeys("SkipTest_", count);
    RouteObjectKeysByMasterHostPort2(expectedKeys);

    int replacePrimaryCalls = 0;
    auto remoteApi = std::make_shared<MigrateTestWorkerMasterOCApi>(HostPort("127.0.0.1:18481"),
                                                                     HostPort("127.0.0.1:18482"));
    remoteApi->replacePrimary_ = [&replacePrimaryCalls](master::ReplacePrimaryReqPb &req,
                                                         master::ReplacePrimaryRspPb &rsp) {
        ++replacePrimaryCalls;
        for (const auto &info : req.object_infos()) {
            rsp.add_success_ids(info.object_key());
        }
        return Status::OK();
    };
    remoteApi->pureQueryMeta_ = [](master::PureQueryMetaReqPb &, master::PureQueryMetaRspPb &rsp) {
        (void)rsp;
        return Status::OK();
    };
    workerMasterApiManager_->SetDefaultApi(remoteApi);

    std::unordered_set<std::string> capturedQueryIds;
    BINEXPECT_CALL(&WorkerOcServiceMigrateImpl::QueryMasterMetadata, (_, _, _))
        .WillRepeatedly(Invoke([&capturedQueryIds](const std::unordered_set<std::string> &keys, QueryMetaMap &metas,
                                                   std::unordered_set<std::string> &failedIds) {
            capturedQueryIds = keys;
            (void)metas;
            (void)failedIds;
            return Status::OK();
        }));

    MigrateDataRspPb rsp;
    std::vector<RpcMessage> payloads;
    DS_ASSERT_OK(impl_->MigrateData(req, rsp, std::move(payloads)));

    for (const auto &key : expectedKeys) {
        EXPECT_TRUE(capturedQueryIds.count(key) > 0)
            << "needModifyPrimary key " << key << " was not included in metadata query";
    }
    EXPECT_EQ(replacePrimaryCalls, 0);
    EXPECT_EQ(rsp.skipped_object_keys_size(), static_cast<int>(count));
    for (int i = 0; i < rsp.skipped_object_keys_size(); ++i) {
        EXPECT_TRUE(expectedKeys.count(rsp.skipped_object_keys(i)) > 0)
            << "unexpected skipped key: " << rsp.skipped_object_keys(i);
    }
    EXPECT_EQ(rsp.success_ids_size(), 0);
    EXPECT_EQ(rsp.fail_ids_size(), 0);
}

TEST_F(MigrateDataServiceTest, NeedModifyPrimaryWithMetadataCallsReplacePrimary)
{
    RELEASE_STUBS;
    constexpr uint64_t version = 1;
    constexpr uint32_t count = 2;
    auto req = MakeSpillReqWithObjects("NeedModifyTest_", count, version);
    auto expectedKeys = MakeExpectedKeys("NeedModifyTest_", count);
    RouteObjectKeysByMasterHostPort2(expectedKeys);

    int replacePrimaryCalls = 0;
    std::unordered_set<std::string> replacePrimaryKeys;
    auto remoteApi = std::make_shared<MigrateTestWorkerMasterOCApi>(HostPort("127.0.0.1:18481"),
                                                                     HostPort("127.0.0.1:18482"));
    remoteApi->replacePrimary_ = [&replacePrimaryCalls, &replacePrimaryKeys](master::ReplacePrimaryReqPb &req,
                                                                              master::ReplacePrimaryRspPb &rsp) {
        ++replacePrimaryCalls;
        for (const auto &info : req.object_infos()) {
            replacePrimaryKeys.emplace(info.object_key());
            rsp.add_success_ids(info.object_key());
        }
        return Status::OK();
    };
    workerMasterApiManager_->SetDefaultApi(remoteApi);

    BINEXPECT_CALL(&WorkerOcServiceMigrateImpl::QueryMasterMetadata, (_, _, _))
        .WillRepeatedly(Invoke([](const std::unordered_set<std::string> &keys, QueryMetaMap &metas,
                                 std::unordered_set<std::string> &failedIds) {
            for (const auto &key : keys) {
                master::QueryMetaInfoPb metaInfo;
                metaInfo.mutable_meta()->set_object_key(key);
                metaInfo.mutable_meta()->set_version(version);
                metaInfo.mutable_meta()->set_data_size(1);
                metas.emplace(key, std::move(metaInfo));
            }
            (void)failedIds;
            return Status::OK();
        }));

    MigrateDataRspPb rsp;
    std::vector<RpcMessage> payloads;
    DS_ASSERT_OK(impl_->MigrateData(req, rsp, std::move(payloads)));

    EXPECT_EQ(replacePrimaryCalls, 1);
    for (const auto &key : expectedKeys) {
        EXPECT_TRUE(replacePrimaryKeys.count(key) > 0)
            << "ReplacePrimary was not called for " << key;
    }
    EXPECT_EQ(rsp.skipped_object_keys_size(), 0)
        << "objects with valid metadata should not be skipped";
    EXPECT_EQ(rsp.fail_ids_size(), 0);
}

TEST_F(NotifyRemoteGetMigrationTest, SpillCallsReplacePrimaryAndSkipsCreateMultiCopyMeta)
{
    const std::string objectKey = "spill_obj";
    const HostPort masterAddress("127.0.0.1", 18890);
    RouteObjectToMaster(objectKey, masterAddress);
    auto api = std::make_shared<MigrateTestWorkerMasterOCApi>(masterAddress, localAddress_);
    workerMasterApiManager_->SetDefaultApi(api);

    int createMultiCopyMetaCalls = 0;
    int replacePrimaryCalls = 0;
    api->createMultiCopyMeta_ = [&createMultiCopyMetaCalls](master::CreateMultiCopyMetaReqPb &,
                                                              master::CreateMultiCopyMetaRspPb &) {
        ++createMultiCopyMetaCalls;
        return Status::OK();
    };
    api->replacePrimary_ = [&replacePrimaryCalls, &objectKey](master::ReplacePrimaryReqPb &req,
                                                              master::ReplacePrimaryRspPb &rsp) {
        ++replacePrimaryCalls;
        EXPECT_EQ(req.origin_primary_addr(), "127.0.0.1:18889");
        EXPECT_EQ(req.object_infos_size(), 1);
        EXPECT_EQ(req.object_infos(0).object_key(), objectKey);
        rsp.add_success_ids(objectKey);
        return Status::OK();
    };

    auto obj = std::make_unique<ObjCacheShmUnit>();
    obj->SetDataSize(1);
    obj->SetCreateTime(1);
    obj->SetLifeState(ObjectLifeState::OBJECT_PUBLISHED);
    obj->stateInfo.SetDataFormat(DataFormat::BINARY);
    obj->stateInfo.SetNeedToDelete(true);
    DS_ASSERT_OK(objectTable_->Insert(objectKey, std::move(obj)));
    std::shared_ptr<SafeObjType> entry;
    DS_ASSERT_OK(objectTable_->Get(objectKey, entry));
    ASSERT_TRUE(entry->WLock().IsOk());

    std::map<ReadKey, WorkerOcServiceGetImpl::LockedEntity> lockedEntries;
    lockedEntries.emplace(ReadKey(objectKey, 0, 1), WorkerOcServiceGetImpl::LockedEntity{ entry, false });

    using NotifyRemoteGetGroup =
        std::unordered_map<std::string,
                           std::list<std::pair<std::list<WorkerOcServiceGetImpl::GetObjectInfo>, uint64_t>>>;
    NotifyRemoteGetGroup groupedQueryMetas;
    groupedQueryMetas.emplace("127.0.0.1:18889",
                              std::list<std::pair<std::list<WorkerOcServiceGetImpl::GetObjectInfo>, uint64_t>>{});
    std::vector<std::vector<std::string>> tempSuccessIds{ { objectKey } };
    std::vector<std::vector<ReadKey>> tempNeedRetryIds(1);
    std::vector<std::unordered_set<std::string>> tempFailedIds(1);
    std::set<ReadKey> objectsNeedGetRemote;
    Status lastRc = Status::OK();
    NotifyRemoteGetRspPb rsp;
    auto queryMeta = MakeQueryMeta();
    queryMeta.set_address(leavingWorkerAddress_.ToString());
    QueryMetaMap queryMetas{ { objectKey, std::move(queryMeta) } };
    uint64_t migratedBytes = 0;
    std::map<std::string, uint64_t> unconfirmedObjectVersions;
    std::unordered_set<std::string> failedConfirmationOwners;

    ScopedRequestContext requestContext;
    GetRequestContext()->reqTimeoutDuration.Init(10'000);
    impl_->PostProcessRemoteGetInNotificationImpl(lockedEntries, groupedQueryMetas, tempSuccessIds, tempNeedRetryIds,
                                                  tempFailedIds, objectsNeedGetRemote, lastRc, rsp, queryMetas,
                                                  migratedBytes, unconfirmedObjectVersions, failedConfirmationOwners,
                                                  true);

    EXPECT_EQ(createMultiCopyMetaCalls, 0) << "isSpill=true must skip CreateMultiCopyMeta";
    EXPECT_EQ(replacePrimaryCalls, 1) << "isSpill=true must always call ReplacePrimary";
    EXPECT_FALSE(entry->Get()->stateInfo.IsNeedToDelete())
        << "isSpill=true must clear needDelete after ReplacePrimary succeeds";
    EXPECT_TRUE(entry->Get()->stateInfo.IsPrimaryCopy());

    EXPECT_FALSE(entry->IsWLockedByCurrentThread());
}

TEST_F(NotifyRemoteGetMigrationTest, ConfirmCopyMetaForNotifyRemoteGetSpillSkipsCreateMultiCopyMeta)
{
    const std::string objectKey = "spill_copymeta_obj";
    const HostPort masterAddress("127.0.0.1", 18890);
    RouteObjectToMaster(objectKey, masterAddress);
    auto api = std::make_shared<MigrateTestWorkerMasterOCApi>(masterAddress, localAddress_);
    workerMasterApiManager_->SetDefaultApi(api);

    int createMultiCopyMetaCalls = 0;
    api->createMultiCopyMeta_ = [&createMultiCopyMetaCalls](master::CreateMultiCopyMetaReqPb &,
                                                              master::CreateMultiCopyMetaRspPb &) {
        ++createMultiCopyMetaCalls;
        return Status::OK();
    };

    ScopedRequestContext requestContext;
    GetRequestContext()->reqTimeoutDuration.Init(10'000);
    auto queryMeta = MakeQueryMeta();
    QueryMetaMap queryMetas{ { objectKey, std::move(queryMeta) } };
    std::vector<std::string> confirmedIds;
    std::unordered_set<std::string> failedIds;
    std::unordered_set<std::string> failedConfirmationOwners;

    impl_->ConfirmCopyMetaForNotifyRemoteGet({ objectKey }, queryMetas, confirmedIds, failedIds,
                                              failedConfirmationOwners, true);

    EXPECT_EQ(createMultiCopyMetaCalls, 0) << "isSpill=true must skip CreateMultiCopyMeta RPC";
    EXPECT_THAT(confirmedIds, ::testing::ElementsAre(objectKey))
        << "isSpill=true must confirm all dataSuccessIds without RPC";
    EXPECT_TRUE(failedIds.empty()) << "isSpill=true must not produce failures";
}

TEST_F(NotifyRemoteGetMigrationTest, ReportUnattemptedObjectsSpillRoutesToSkippedKeys)
{
    NotifyRemoteGetReqPb req;
    req.set_is_spill(true);
    req.add_object_keys("attempted");
    req.add_object_keys("not_attempted");
    req.add_object_keys("already_failed");
    req.add_object_keys("already_skipped");

    NotifyRemoteGetRspPb rsp;
    rsp.add_failed_object_keys("already_failed");
    rsp.add_skipped_object_keys("already_skipped");

    std::unordered_set<std::string> attemptedObjectKeys{ "attempted" };

    impl_->ReportUnattemptedObjects(req, attemptedObjectKeys, rsp);

    std::unordered_set<std::string> skippedSet(rsp.skipped_object_keys().begin(),
                                                rsp.skipped_object_keys().end());
    EXPECT_TRUE(skippedSet.count("not_attempted") > 0)
        << "unattempted key must be routed to skipped_object_keys when is_spill=true";
    EXPECT_TRUE(skippedSet.count("already_skipped") > 0)
        << "pre-existing skipped key must still be present";
    EXPECT_EQ(skippedSet.count("attempted"), 0u)
        << "attempted key must NOT appear in skipped_object_keys";
    EXPECT_EQ(skippedSet.count("already_failed"), 0u)
        << "failed key must NOT appear in skipped_object_keys";

    std::unordered_set<std::string> failedSet(rsp.failed_object_keys().begin(),
                                                rsp.failed_object_keys().end());
    EXPECT_TRUE(failedSet.count("already_failed") > 0)
        << "pre-existing failed key must still be present";
    EXPECT_EQ(failedSet.count("not_attempted"), 0u)
        << "unattempted key must NOT be routed to failed_object_keys when is_spill=true";
}

namespace {
void MockQueryMasterMetadataVersion(const std::string &objectKey, uint64_t version, uint64_t dataSize,
                                    WriteMode writeMode = WriteMode::NONE_L2_CACHE)
{
    BINEXPECT_CALL(&WorkerOcServiceMigrateImpl::QueryMasterMetadata, (_, _, _))
        .Times(1)
        .WillOnce(Invoke([objectKey, version, dataSize,
                          writeMode](const std::unordered_set<std::string> &keys, QueryMetaMap &metas,
                                     std::unordered_set<std::string> &) {
            EXPECT_THAT(keys, Contains(objectKey));
            master::QueryMetaInfoPb queryMeta;
            queryMeta.mutable_meta()->set_object_key(objectKey);
            queryMeta.mutable_meta()->set_version(version);
            queryMeta.mutable_meta()->set_data_size(dataSize);
            queryMeta.mutable_meta()->mutable_config()->set_write_mode(static_cast<uint32_t>(writeMode));
            metas.emplace(objectKey, std::move(queryMeta));
            return Status::OK();
        }));
}

MigrateDataReqPb MakeSingleObjectMigrateReq(const std::string &objectKey, uint64_t version, uint64_t dataSize,
                                            MigrateType type)
{
    MigrateDataReqPb req;
    req.set_type(type);
    req.set_worker_addr("127.0.0.1:18889");
    auto *info = req.add_objects();
    info->set_object_key(objectKey);
    info->set_version(version);
    info->set_data_size(dataSize);
    info->add_part_index(0);
    return req;
}

std::vector<RpcMessage> MakeSinglePayload(uint64_t dataSize)
{
    std::vector<RpcMessage> payloads(1);
    payloads[0].CopyString(std::string(dataSize, 'x'));
    return payloads;
}
}  // namespace

TEST_F(MigrateDataServiceTest, RollbackExpiredExistingReplicaMustNotLeaveStaleEntry)
{
    EnableHeatEviction();
    const std::string objectKey = "tcp-rollback-stale-existing-replica";
    const uint64_t dataSize = 1;
    DS_ASSERT_OK(CreateObject(objectKey, dataSize, WriteMode::NONE_L2_CACHE, false));
    evictionManager_->Add(objectKey);
    SetMemoryAvailable(true);
    const uint64_t version = 2;
    MockQueryMasterMetadataVersion(objectKey, version, dataSize);
    BINEXPECT_CALL(&WorkerOcServiceMigrateImpl::ReplacePrimaryImpl, (_, _, _, _))
        .Times(1)
        .WillOnce(Invoke([objectKey](const std::string &, const ObjectInfoMap &needSendMasterIds,
                                     const MigrateType &, PrimarySwitchOutcome &outcome) {
            EXPECT_FALSE(needSendMasterIds.at(objectKey).second)
                << "a pre-existing replica entry must be classified as needDel=false";
            outcome.expiredIds.insert(objectKey);
            return Status::OK();
        }));

    MigrateDataReqPb req = MakeSingleObjectMigrateReq(objectKey, version, dataSize, MigrateType::SPILL);
    MigrateDataRspPb rsp;
    DS_ASSERT_OK(impl_->MigrateData(req, rsp, MakeSinglePayload(dataSize)));
    // Legacy wire contract: expired ids are reported as success_ids unless the request type is
    // REBALANCE_KEEP_LOCAL; the expired classification is only observable via the rollback behavior.
    ASSERT_EQ(rsp.success_ids_size(), 1);
    EXPECT_EQ(rsp.success_ids(0), objectKey);

    std::shared_ptr<SafeObjType> entry;
    EXPECT_EQ(objectTable_->Get(objectKey, entry).GetCode(), K_NOT_FOUND)
        << "a rolled back existing replica entry must be removed from the object table";
}

TEST_F(MigrateDataServiceTest, RollbackExpiredAndFailedOutcomeIsIdempotent)
{
    EnableHeatEviction();
    const std::string objectKey = "tcp-rollback-expired-and-failed";
    const uint64_t dataSize = 1;
    DS_ASSERT_OK(CreateObject(objectKey, dataSize, WriteMode::NONE_L2_CACHE, false));
    evictionManager_->Add(objectKey);
    SetMemoryAvailable(true);
    const uint64_t version = 2;
    MockQueryMasterMetadataVersion(objectKey, version, dataSize);
    BINEXPECT_CALL(&WorkerOcServiceMigrateImpl::ReplacePrimaryImpl, (_, _, _, _))
        .Times(1)
        .WillOnce(Invoke([objectKey](const std::string &, const ObjectInfoMap &, const MigrateType &,
                                     PrimarySwitchOutcome &outcome) {
            outcome.expiredIds.insert(objectKey);
            outcome.failedIds.insert(objectKey);
            return Status::OK();
        }));

    MigrateDataReqPb req = MakeSingleObjectMigrateReq(objectKey, version, dataSize, MigrateType::SPILL);
    MigrateDataRspPb rsp;
    DS_ASSERT_OK(impl_->MigrateData(req, rsp, MakeSinglePayload(dataSize)));
    std::shared_ptr<SafeObjType> entry;
    EXPECT_EQ(objectTable_->Get(objectKey, entry).GetCode(), K_NOT_FOUND)
        << "a key reported as both expired and failed must be rolled back twice without crashing";
}

TEST_F(MigrateDataServiceTest, RollbackWriteBackEntryRemovesAsyncSendTask)
{
    EnableHeatEviction();
    const std::string objectKey = "tcp-rollback-write-back";
    const uint64_t dataSize = 1;
    DS_ASSERT_OK(CreateObject(objectKey, dataSize, WriteMode::WRITE_BACK_L2_CACHE, false));
    evictionManager_->Add(objectKey);
    auto asyncSendManager = std::make_shared<AsyncSendManager>(nullptr, evictionManager_);
    impl_->SetAsyncSendManager(asyncSendManager);
    SetMemoryAvailable(true);
    const uint64_t version = 2;
    MockQueryMasterMetadataVersion(objectKey, version, dataSize, WriteMode::WRITE_BACK_L2_CACHE);
    BINEXPECT_CALL(&AsyncSendManager::Add, (_, _, _))
        .Times(1)
        .WillOnce(Return(Status::OK()));
    BINEXPECT_CALL(&AsyncSendManager::Remove, (_))
        .Times(1)
        .WillOnce(Invoke([objectKey](const std::string &removedKey) {
            EXPECT_EQ(removedKey, objectKey);
        }));
    BINEXPECT_CALL(&WorkerOcServiceMigrateImpl::ReplacePrimaryImpl, (_, _, _, _))
        .Times(1)
        .WillOnce(Invoke([objectKey](const std::string &, const ObjectInfoMap &needSendMasterIds,
                                     const MigrateType &, PrimarySwitchOutcome &outcome) {
            EXPECT_FALSE(needSendMasterIds.at(objectKey).second)
                << "a pre-existing write-back replica entry must be classified as needDel=false";
            outcome.expiredIds.insert(objectKey);
            return Status::OK();
        }));

    MigrateDataReqPb req = MakeSingleObjectMigrateReq(objectKey, version, dataSize, MigrateType::SPILL);
    MigrateDataRspPb rsp;
    DS_ASSERT_OK(impl_->MigrateData(req, rsp, MakeSinglePayload(dataSize)));
    std::shared_ptr<SafeObjType> entry;
    EXPECT_EQ(objectTable_->Get(objectKey, entry).GetCode(), K_NOT_FOUND)
        << "a rolled back write-back entry must be erased and dequeued from the async send manager";
}

TEST_F(MigrateDataServiceTest, RollbackExpiredSpilledReplicaEntryIsErasedWithStaleData)
{
    const std::string objectKey = "tcp-rollback-spilled-replica";
    const uint64_t dataSize = 1;
    DS_ASSERT_OK(CreateObject(objectKey, dataSize, WriteMode::NONE_L2_CACHE, false));
    std::shared_ptr<SafeObjType> entry;
    DS_ASSERT_OK(objectTable_->Get(objectKey, entry));
    (*entry)->SetShmUnit(nullptr);
    (*entry)->stateInfo.SetSpillState(true);
    SetMemoryAvailable(false);
    SetSpillAvailable(true);
    const uint64_t version = 2;
    MockQueryMasterMetadataVersion(objectKey, version, dataSize);
    BINEXPECT_CALL(&WorkerOcServiceMigrateImpl::ReplacePrimaryImpl, (_, _, _, _))
        .Times(1)
        .WillOnce(Invoke([objectKey](const std::string &, const ObjectInfoMap &needSendMasterIds,
                                     const MigrateType &, PrimarySwitchOutcome &outcome) {
            EXPECT_FALSE(needSendMasterIds.at(objectKey).second)
                << "a pre-existing spilled replica entry must be classified as needDel=false";
            outcome.expiredIds.insert(objectKey);
            return Status::OK();
        }));

    MigrateDataReqPb req = MakeSingleObjectMigrateReq(objectKey, version, dataSize, MigrateType::SCALE_DOWN);
    MigrateDataRspPb rsp;
    DS_ASSERT_OK(impl_->MigrateData(req, rsp, MakeSinglePayload(dataSize)));
    // Legacy wire contract: expired ids are reported as success_ids unless the request type is
    // REBALANCE_KEEP_LOCAL; the expired classification is only observable via the rollback behavior.
    ASSERT_EQ(rsp.success_ids_size(), 1);
    EXPECT_EQ(rsp.success_ids(0), objectKey);

    EXPECT_EQ(objectTable_->Get(objectKey, entry).GetCode(), K_NOT_FOUND)
        << "a rolled back spilled replica entry whose disk data was deleted must be removed from the object table";
}

TEST_F(MigrateDataServiceTest, RollbackExpiredNewCreatedEntryIsErased)
{
    EnableHeatEviction();
    const std::string objectKey = "tcp-rollback-new-created";
    const uint64_t dataSize = 1;
    SetMemoryAvailable(true);
    MockQueryMasterMetadataHit(objectKey);
    BINEXPECT_CALL(&WorkerOcServiceMigrateImpl::ReplacePrimaryImpl, (_, _, _, _))
        .Times(1)
        .WillOnce(Invoke([objectKey](const std::string &, const ObjectInfoMap &needSendMasterIds,
                                     const MigrateType &, PrimarySwitchOutcome &outcome) {
            EXPECT_TRUE(needSendMasterIds.at(objectKey).second)
                << "a freshly created target entry must be classified as needDel=true";
            outcome.expiredIds.insert(objectKey);
            return Status::OK();
        }));

    MigrateDataReqPb req = MakeSingleObjectMigrateReq(objectKey, 1, dataSize, MigrateType::SPILL);
    MigrateDataRspPb rsp;
    DS_ASSERT_OK(impl_->MigrateData(req, rsp, MakeSinglePayload(dataSize)));
    // Legacy wire contract: expired ids are reported as success_ids unless the request type is
    // REBALANCE_KEEP_LOCAL; the expired classification is only observable via the rollback behavior.
    ASSERT_EQ(rsp.success_ids_size(), 1);
    EXPECT_EQ(rsp.success_ids(0), objectKey);

    std::shared_ptr<SafeObjType> entry;
    EXPECT_EQ(objectTable_->Get(objectKey, entry).GetCode(), K_NOT_FOUND)
        << "a rolled back newly created entry must be erased from the object table";
}

}  // namespace ut
}  // namespace datasystem
