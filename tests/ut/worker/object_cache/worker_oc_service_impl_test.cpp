/**
 * Copyright (c) Huawei Technologies Co., Ltd. 2025. All rights reserved.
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
 * Description: Test WorkerOcServiceImpl.
 */

#include <algorithm>
#include <array>
#include <arpa/inet.h>
#include <netinet/in.h>
#include <sys/socket.h>
#include "datasystem/common/ak_sk/ak_sk_manager.h"
#include <atomic>
#include <chrono>
#include <condition_variable>
#include <cstdint>
#include <fcntl.h>
#include <future>
#include <memory>
#include <mutex>
#include <stdexcept>
#include <string>
#include <string_view>
#include <sys/stat.h>
#include <thread>
#include <unordered_map>
#include <unordered_set>
#include <utility>
#include <vector>

#include <gmock/gmock.h>

#include "../../../common/binmock/binmock.h"
#define private public
#include "datasystem/cluster/executor/topology_phase_callbacks.h"
#undef private
#include "datasystem/cluster/algorithm/hash_algorithm.h"
#include "datasystem/cluster/membership/membership_endpoint_view.h"
#include "datasystem/cluster/routing/placement_facade.h"
#include "datasystem/cluster/runtime/topology_snapshot_state.h"
#include "datasystem/common/eventloop/timer_queue.h"
#include "datasystem/common/flags/common_flags.h"
#include "datasystem/common/inject/inject_point.h"
#include "datasystem/common/log/latency_phase.h"
#include "datasystem/common/log/access_recorder.h"
#include "datasystem/common/log/log_sampler.h"
#include "datasystem/common/kvstore/coordination_keys.h"
#include "datasystem/common/object_cache/object_append_state.h"
#include "datasystem/common/object_cache/safe_table.h"
#include "datasystem/common/object_cache/hixl_source_table.h"
#include "datasystem/common/object_cache/hixl_object_info.h"
#include "datasystem/common/object_cache/urma_fallback_tcp_limiter.h"
#ifdef BUILD_PIPLN_H2D
#include "datasystem/common/os_transport_pipeline/os_transport_pipeline_worker_api.h"
#include "datasystem/common/util/queue/queue.h"
#endif
#include "datasystem/common/parallel/parallel_for.h"
#include "datasystem/common/rdma/fast_transport_manager_wrapper.h"
#include "datasystem/common/rpc/api_deadline.h"
#include "datasystem/common/rpc/rpc_message.h"
#include "datasystem/common/rpc/bthread_utils.h"
#include "datasystem/common/rpc/rpc_server.h"
#include "datasystem/common/rpc/rpc_server_stream_base.h"
#include "datasystem/common/rpc/rpc_stub_cache_mgr.h"
#ifdef USE_URMA
#include "datasystem/common/rdma/urma_wr_token.h"
#endif
#include "datasystem/common/shared_memory/allocator.h"
#include "datasystem/common/shared_memory/delayed_release_shm_manager.h"
#include "datasystem/common/transfer/hixl/hixl_runtime.h"
#include "datasystem/common/util/file_util.h"
#include "datasystem/common/util/raii.h"
#include "datasystem/common/util/request_context.h"
#include "datasystem/common/util/status_helper.h"
#include "datasystem/common/util/timer.h"
#include "datasystem/common/util/uuid_generator.h"
#include "datasystem/client/object_cache/transport/object_read/object_read_types.h"
#include "datasystem/master/object_cache/oc_notify_worker_manager.h"
#include "datasystem/protos/master_object.pb.h"
#include "datasystem/protos/master_object.brpc.pb.h"
#include "datasystem/protos/master_object.irpc.pb.h"
#include "datasystem/protos/worker_object.pb.h"
#include "datasystem/worker/authenticate.h"
#include "datasystem/worker/client_manager/client_manager.h"
#include "datasystem/worker/cluster_event_type.h"
#include "datasystem/worker/object_cache/cache_hit_info.h"
#include "datasystem/worker/object_cache/device/worker_device_oc_manager.h"
#include "datasystem/worker/object_cache/obj_cache_shm_unit.h"
#include "datasystem/worker/object_cache/worker_master_oc_api.h"
#include "datasystem/worker/worker_health_check.h"
#include "datasystem/worker/worker_liveness_check.h"
#include "tests/ut/worker/object_cache/test_metadata_route.h"
#include "tests/ut/worker/object_cache/test_placement_facade.h"
#include "ut/common.h"
#define private public
#include "datasystem/worker/object_cache/data_migrator/data_migrator.h"
#include "datasystem/worker/object_cache/service/worker_oc_service_append_impl.h"
#include "datasystem/worker/object_cache/service/worker_oc_service_delete_impl.h"
#include "datasystem/worker/object_cache/service/worker_oc_service_multi_publish_impl.h"
#include "datasystem/worker/object_cache/service/worker_query_and_get_impl.h"
#include "datasystem/worker/object_cache/worker_oc_constants.h"
#include "datasystem/worker/object_cache/worker_oc_service_impl.h"
#include "datasystem/worker/object_cache/worker_worker_oc_service_impl.h"
#undef private
#include "datasystem/worker/object_cache/master_worker_oc_service_impl.h"
#include "datasystem/worker/object_cache/spill/worker_oc_spill.h"

using namespace ::testing;

using namespace datasystem::object_cache;

DS_DECLARE_string(health_check_path);
DS_DECLARE_bool(enable_reconciliation);
DS_DECLARE_bool(enable_transport_fallback);
DS_DECLARE_uint32(arena_per_tenant);

#ifdef BUILD_PIPLN_H2D
DS_DECLARE_string(spill_directory);
DS_DECLARE_string(spill_io_mode);
#endif

namespace datasystem {
namespace ut {
namespace {
using WorkerTestPlacementFacade = TestPlacementFacade;
using ClearDataRetryIds = WorkerOcServiceClearDataFlow::ClearDataRetryIds;
constexpr int64_t K_META_MOVING_RETRY_TIMEOUT_MS = 1'000;
constexpr size_t K_EXPECTED_META_MOVING_RPC_CALLS = 2;
constexpr uint64_t K_META_MOVING_SUCCESS_VERSION = 7;
using WorkerMasterOCApiManager = worker::WorkerMasterApiManagerBase<worker::WorkerMasterOCApi>;

class TestWorkerLivenessCheck : public worker::WorkerLivenessCheck {
public:
    TestWorkerLivenessCheck(const std::string &probePath, uint32_t probeTimeoutMs)
        : WorkerLivenessCheck(nullptr, probePath, probeTimeoutMs, HostPort(), "", false)
    {
    }

    using WorkerLivenessCheck::CheckLivenessProbeFile;
    using WorkerLivenessCheck::ExpireProbe;
    using WorkerLivenessCheck::RemoveProbe;
    using WorkerLivenessCheck::RenewProbe;
};

void AddDeviceRemoteGetMeta(master::QueryMetaRspPb &rsp, const std::string &objectKey, uint64_t version,
                            const HostPort &primaryAddress, DataFormat format, const std::string &address)
{
    auto *queryMeta = rsp.add_query_metas();
    queryMeta->set_address(address);
    queryMeta->mutable_meta()->set_object_key(objectKey);
    queryMeta->mutable_meta()->set_version(version);
    queryMeta->mutable_meta()->set_data_size(1);
    queryMeta->mutable_meta()->set_primary_address(primaryAddress.ToString());
    queryMeta->mutable_meta()->mutable_config()->set_data_format(static_cast<uint32_t>(format));
}

void ExpectRollbackCleanup(const std::vector<master::RemoveMetaReqPb> &requests,
                           const std::vector<std::string> &objectKeys, uint64_t version)
{
    ASSERT_EQ(requests.size(), 1U);
    EXPECT_EQ(requests.front().cause(), master::RemoveMetaReqPb::ROLLBACK_UNACK);
    EXPECT_THAT(requests.front().ids(), UnorderedElementsAreArray(objectKeys));
    ASSERT_EQ(requests.front().id_with_version_size(), static_cast<int>(objectKeys.size()));
    for (const auto &idWithVersion : requests.front().id_with_version()) {
        EXPECT_EQ(idWithVersion.version(), version);
    }
}

TEST(WorkerOcConstantsTest, ProviderParallelismStartsAbove100Requests)
{
    EXPECT_FALSE(object_cache::ShouldUseParallelWorkerBatchGet(
        object_cache::WORKER_BATCH_GET_PARALLEL_THRESHOLD, false, true));
    EXPECT_TRUE(object_cache::ShouldUseParallelWorkerBatchGet(
        object_cache::WORKER_BATCH_GET_PARALLEL_THRESHOLD + 1, false, true));
    EXPECT_FALSE(object_cache::ShouldUseParallelWorkerBatchGet(
        object_cache::WORKER_BATCH_GET_PARALLEL_THRESHOLD + 1, true, true));
    EXPECT_FALSE(object_cache::ShouldUseParallelWorkerBatchGet(
        object_cache::WORKER_BATCH_GET_PARALLEL_THRESHOLD + 1, false, false));
}

constexpr const char *K_REF_MOVING_RETRY_BEFORE_SLEEP_INJECT_POINT =
    "WorkerOcServiceGlobalReferenceImpl.SleepForRefMovingRetry.beforeSleep";
constexpr int64_t K_INJECT_WAIT_POLL_MS = 1;
constexpr uint64_t K_FIRST_INJECT_EXECUTE_COUNT = 1;
constexpr int K_EXPECTED_REF_MOVING_GROUP_RPC_CALLS = 3;
constexpr const char *K_LOCAL_TEST_HOST = "127.0.0.1";
constexpr uint16_t K_PEER_MASTER_PORT = 18482;
constexpr uint64_t K_REMOTE_GET_TEST_MEMORY_SIZE = 32 * 1024UL * 1024UL;
constexpr int64_t K_WAIT_FIRST_MOVING_CALL_TIMEOUT_MS = 1000;
constexpr int64_t K_WAIT_RETRY_SLEEP_INJECT_TIMEOUT_MS = 1000;
constexpr int64_t K_LOCK_PROBE_TIMEOUT_MS = 1000;
constexpr int64_t K_REJOIN_RECONCILIATION_LOCK_UPPER_BOUND_MS = 1000;
constexpr uint64_t K_METADATA_FAILURE_TEST_DATA_SIZE = 8;
constexpr const char *K_METADATA_FAILURE_TEST_EXTRA = "metadata_transport_extra";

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

bool WaitForCondition(const std::function<bool()> &condition, std::chrono::milliseconds timeout)
{
    const auto deadline = std::chrono::steady_clock::now() + timeout;
    while (std::chrono::steady_clock::now() < deadline) {
        if (condition()) {
            return true;
        }
        std::this_thread::sleep_for(std::chrono::milliseconds(K_INJECT_WAIT_POLL_MS));
    }
    return condition();
}

class FakeWorkerMasterOCApi final : public worker::WorkerLocalMasterOCApi {
public:
    using CreateMetaHandler = std::function<Status(master::CreateMetaReqPb &, master::CreateMetaRspPb &)>;
    using QueryMetaHandler = std::function<Status(int, master::QueryMetaRspPb &)>;
    using RemoveMetaHandler = std::function<Status(master::RemoveMetaReqPb &, master::RemoveMetaRspPb &)>;
    using DeleteAllCopyMetaHandler =
        std::function<Status(master::DeleteAllCopyMetaReqPb &, master::DeleteAllCopyMetaRspPb &)>;
    using PushMetaHandler =
        std::function<Status(master::PushMetaToMasterReqPb &, master::PushMetaToMasterRspPb &)>;
    using CheckLocationHandler =
        std::function<Status(master::CheckObjectDataLocationReqPb &, master::CheckObjectDataLocationRspPb &)>;

    explicit FakeWorkerMasterOCApi(const HostPort &localAddr) : WorkerLocalMasterOCApi(nullptr, localAddr)
    {
    }

    ~FakeWorkerMasterOCApi() override = default;

    Status Init() override
    {
        return Status::OK();
    }

    Status GIncreaseMasterRef(master::GIncreaseReqPb &req, master::GIncreaseRspPb &rsp) override
    {
        bool returnMoving = false;
        {
            std::lock_guard<std::mutex> lock(mutex_);
            ++increaseCallCount_;
            requestedObjectKeys_.assign(req.object_keys().begin(), req.object_keys().end());
            if (returnRefMovingOnce_) {
                returnRefMovingOnce_ = false;
                firstRefMovingCallSeen_ = true;
                returnMoving = true;
            }
        }
        if (returnMoving) {
            cv_.notify_all();
            rsp.Clear();
            rsp.set_ref_is_moving(true);
            return Status::OK();
        }
        {
            std::lock_guard<std::mutex> lock(mutex_);
            requestedObjectKeys_.assign(req.object_keys().begin(), req.object_keys().end());
        }
        rsp = response_;
        return status_;
    }

    Status GDecreaseMasterRef(master::GDecreaseReqPb &req, master::GDecreaseRspPb &rsp) override
    {
        bool returnMoving = false;
        {
            std::lock_guard<std::mutex> lock(mutex_);
            ++decreaseCallCount_;
            requestedObjectKeys_.assign(req.object_keys().begin(), req.object_keys().end());
            if (returnRefMovingOnce_) {
                returnRefMovingOnce_ = false;
                firstRefMovingCallSeen_ = true;
                returnMoving = true;
            }
        }
        if (returnMoving) {
            cv_.notify_all();
            rsp.Clear();
            rsp.set_ref_is_moving(true);
            return Status::OK();
        }
        rsp = decreaseResponse_;
        return Status::OK();
    }

    Status CreateMultiMeta(master::CreateMultiMetaReqPb &req, master::CreateMultiMetaRspPb &rsp,
                           bool retry = true) override
    {
        (void)retry;
        std::lock_guard<std::mutex> lock(mutex_);
        createMultiMetaRequests_.emplace_back(req);
        if (createMultiMetaHandler_) {
            return createMultiMetaHandler_(req, rsp);
        }
        return Status::OK();
    }

    Status CreateMeta(master::CreateMetaReqPb &req, master::CreateMetaRspPb &rsp) override
    {
        std::lock_guard<std::mutex> lock(mutex_);
        ++createMetaCallCount_;
        return createMetaHandler_ == nullptr ? Status::OK() : createMetaHandler_(req, rsp);
    }

    Status DeleteAllCopyMeta(master::DeleteAllCopyMetaReqPb &req, master::DeleteAllCopyMetaRspPb &rsp,
                              worker::RpcAttemptObservation *attempt = nullptr) override
    {
        auto rc = Status::OK();
        {
            std::lock_guard<std::mutex> lock(mutex_);
            ++deleteAllCopyMetaCallCount_;
            if (deleteAllCopyMetaHandler_ != nullptr) {
                rc = deleteAllCopyMetaHandler_(req, rsp);
            }
        }
        // Mirror the production contract: the slot records only actually attempted calls.
        if (attempt != nullptr) {
            attempt->dispatched = true;
            attempt->lastAttemptStatus = rc;
        }
        return rc;
    }

    Status QueryMeta(master::QueryMetaReqPb &request, uint64_t subTimeout, master::QueryMetaRspPb &response,
                     std::vector<RpcMessage> &payloads) override
    {
        (void)subTimeout;
        (void)payloads;
        std::lock_guard<std::mutex> lock(mutex_);
        queryMetaRequests_.emplace_back(request);
        ++queryMetaCallCount_;
        if (queryMetaHandler_) {
            return queryMetaHandler_(queryMetaCallCount_, response);
        }
        response = queryMetaResponse_;
        return queryMetaStatus_;
    }

    Status GetObjectLocations(master::GetObjectLocationsReqPb &, master::GetObjectLocationsRspPb &response) override
    {
        std::lock_guard<std::mutex> lock(mutex_);
        ++getObjectLocationsCallCount_;
        response = getObjectLocationsResponse_;
        return getObjectLocationsStatus_;
    }

    Status GetObjectLocations(master::GetObjectLocationsReqPb &request, master::GetObjectLocationsRspPb &response,
                              int64_t) override
    {
        return GetObjectLocations(request, response);
    }

    Status RemoveMeta(master::RemoveMetaReqPb &request, master::RemoveMetaRspPb &response) override
    {
        std::lock_guard<std::mutex> lock(mutex_);
        removeMetaRequests_.emplace_back(request);
        return removeMetaHandler_ == nullptr ? Status::OK() : removeMetaHandler_(request, response);
    }

    Status PureQueryMeta(master::PureQueryMetaReqPb &, master::PureQueryMetaRspPb &response) override
    {
        std::lock_guard<std::mutex> lock(mutex_);
        ++pureQueryMetaCallCount_;
        response = pureQueryMetaResponse_;
        return pureQueryMetaStatus_;
    }

    Status BatchExists(master::BatchExistsReqPb &req, master::BatchExistsRspPb &rsp) override
    {
        return batchExistsHandler_(req, rsp);
    }

    std::function<Status(master::BatchExistsReqPb &, master::BatchExistsRspPb &)> batchExistsHandler_ =
        [](master::BatchExistsReqPb &, master::BatchExistsRspPb &) {
            return Status(K_RUNTIME_ERROR, "Unexpected BatchExists");
        };

    Status PushMetadataToMaster(master::PushMetaToMasterReqPb &req,
                                master::PushMetaToMasterRspPb &rsp) override
    {
        auto status = pushMetaHandler_ == nullptr ? Status::OK() : pushMetaHandler_(req, rsp);
        if (status.IsOk() && req.report_recovery_errors() && acknowledgeRecoveryErrors_) {
            rsp.set_recovery_errors_reported(true);
        }
        return status;
    }

    Status CheckObjectDataLocation(master::CheckObjectDataLocationReqPb &req,
                                   master::CheckObjectDataLocationRspPb &rsp) override
    {
        return checkLocationHandler_ == nullptr ? Status::OK() : checkLocationHandler_(req, rsp);
    }

    void SetResponse(const master::GIncreaseRspPb &response)
    {
        response_ = response;
    }

    void SetQueryMetaStatus(const Status &status)
    {
        queryMetaStatus_ = status;
    }

    void SetQueryMetaResponse(const master::QueryMetaRspPb &response)
    {
        queryMetaResponse_ = response;
    }

    void SetQueryMetaHandler(QueryMetaHandler handler)
    {
        queryMetaHandler_ = std::move(handler);
    }

    void SetGetObjectLocationsStatus(const Status &status)
    {
        getObjectLocationsStatus_ = status;
    }

    void SetGetObjectLocationsResponse(const master::GetObjectLocationsRspPb &response)
    {
        getObjectLocationsResponse_ = response;
    }

    void SetPureQueryMetaStatus(const Status &status)
    {
        pureQueryMetaStatus_ = status;
    }

    void SetPureQueryMetaResponse(const master::PureQueryMetaRspPb &response)
    {
        pureQueryMetaResponse_ = response;
    }

    void SetDecreaseResponse(const master::GDecreaseRspPb &response)
    {
        decreaseResponse_ = response;
    }

    std::vector<std::string> RequestedObjectKeys() const
    {
        std::lock_guard<std::mutex> lock(mutex_);
        return requestedObjectKeys_;
    }

    void SetReturnRefMovingOnce()
    {
        std::lock_guard<std::mutex> lock(mutex_);
        returnRefMovingOnce_ = true;
        firstRefMovingCallSeen_ = false;
    }

    bool WaitForFirstRefMovingCall(std::chrono::milliseconds timeout)
    {
        std::unique_lock<std::mutex> lock(mutex_);
        return cv_.wait_for(lock, timeout, [this] { return firstRefMovingCallSeen_; });
    }

    int IncreaseCallCount() const
    {
        std::lock_guard<std::mutex> lock(mutex_);
        return increaseCallCount_;
    }

    int DecreaseCallCount() const
    {
        std::lock_guard<std::mutex> lock(mutex_);
        return decreaseCallCount_;
    }

    void SetCreateMultiMetaHandler(
        std::function<Status(master::CreateMultiMetaReqPb &, master::CreateMultiMetaRspPb &)> handler)
    {
        std::lock_guard<std::mutex> lock(mutex_);
        createMultiMetaHandler_ = std::move(handler);
    }

    void SetCreateMetaHandler(CreateMetaHandler handler)
    {
        std::lock_guard<std::mutex> lock(mutex_);
        createMetaHandler_ = std::move(handler);
    }

    void SetRemoveMetaHandler(RemoveMetaHandler handler)
    {
        std::lock_guard<std::mutex> lock(mutex_);
        removeMetaHandler_ = std::move(handler);
    }

    void SetDeleteAllCopyMetaHandler(DeleteAllCopyMetaHandler handler)
    {
        std::lock_guard<std::mutex> lock(mutex_);
        deleteAllCopyMetaHandler_ = std::move(handler);
    }

    int DeleteAllCopyMetaCallCount() const
    {
        std::lock_guard<std::mutex> lock(mutex_);
        return deleteAllCopyMetaCallCount_;
    }

    PushMetaHandler pushMetaHandler_;
    bool acknowledgeRecoveryErrors_{ true };
    CheckLocationHandler checkLocationHandler_;
    DeleteAllCopyMetaHandler deleteAllCopyMetaHandler_;
    int deleteAllCopyMetaCallCount_{ 0 };

    int CreateMetaCallCount() const
    {
        std::lock_guard<std::mutex> lock(mutex_);
        return createMetaCallCount_;
    }

    std::vector<master::CreateMultiMetaReqPb> CreateMultiMetaRequests() const
    {
        std::lock_guard<std::mutex> lock(mutex_);
        return createMultiMetaRequests_;
    }

    int QueryMetaCallCount() const
    {
        std::lock_guard<std::mutex> lock(mutex_);
        return queryMetaCallCount_;
    }

    std::vector<master::QueryMetaReqPb> QueryMetaRequests() const
    {
        std::lock_guard<std::mutex> lock(mutex_);
        return queryMetaRequests_;
    }

    int GetObjectLocationsCallCount() const
    {
        std::lock_guard<std::mutex> lock(mutex_);
        return getObjectLocationsCallCount_;
    }

    std::vector<master::RemoveMetaReqPb> RemoveMetaRequests() const
    {
        std::lock_guard<std::mutex> lock(mutex_);
        return removeMetaRequests_;
    }

    int PureQueryMetaCallCount() const
    {
        std::lock_guard<std::mutex> lock(mutex_);
        return pureQueryMetaCallCount_;
    }

private:
    mutable std::mutex mutex_;
    std::condition_variable cv_;
    master::GIncreaseRspPb response_;
    master::GDecreaseRspPb decreaseResponse_;
    master::QueryMetaRspPb queryMetaResponse_;
    master::GetObjectLocationsRspPb getObjectLocationsResponse_;
    master::PureQueryMetaRspPb pureQueryMetaResponse_;
    Status status_{ Status::OK() };
    Status queryMetaStatus_{ Status::OK() };
    Status getObjectLocationsStatus_{ Status::OK() };
    Status pureQueryMetaStatus_{ Status::OK() };
    std::vector<std::string> requestedObjectKeys_;
    bool returnRefMovingOnce_{ false };
    bool firstRefMovingCallSeen_{ false };
    int increaseCallCount_{ 0 };
    int decreaseCallCount_{ 0 };
    std::function<Status(master::CreateMultiMetaReqPb &, master::CreateMultiMetaRspPb &)> createMultiMetaHandler_;
    CreateMetaHandler createMetaHandler_;
    QueryMetaHandler queryMetaHandler_;
    RemoveMetaHandler removeMetaHandler_;
    std::vector<master::CreateMultiMetaReqPb> createMultiMetaRequests_;
    std::vector<master::RemoveMetaReqPb> removeMetaRequests_;
    std::vector<master::QueryMetaReqPb> queryMetaRequests_;
    int queryMetaCallCount_{ 0 };
    int getObjectLocationsCallCount_{ 0 };
    int pureQueryMetaCallCount_{ 0 };
    int createMetaCallCount_{ 0 };
};

class FakeWorkerMasterApiManager final : public worker::WorkerMasterApiManagerBase<worker::WorkerMasterOCApi> {
public:
    FakeWorkerMasterApiManager(HostPort &workerAddr, const worker::MetadataRouteResolver &metadataRoute)
        : WorkerMasterApiManagerBase<worker::WorkerMasterOCApi>(workerAddr, metadataRoute)
    {
    }

    ~FakeWorkerMasterApiManager() override = default;

    std::shared_ptr<worker::WorkerMasterOCApi> CreateWorkerMasterApi(const HostPort &masterAddress) override
    {
        (void)masterAddress;
        return api_;
    }

    std::shared_ptr<worker::WorkerMasterOCApi> GetWorkerMasterApi(const HostPort &masterAddress) override
    {
        auto iter = apis_.find(masterAddress);
        return iter == apis_.end() ? api_ : iter->second;
    }

    Status GetWorkerMasterApi(const HostPort &masterAddress, std::shared_ptr<worker::WorkerMasterOCApi> &api) override
    {
        if (lookupStatus_.IsError()) {
            return lookupStatus_;
        }
        auto iter = apis_.find(masterAddress);
        api = iter == apis_.end() ? api_ : iter->second;
        return api == nullptr ? Status(K_RUNTIME_ERROR, "test master api is nullptr") : Status::OK();
    }

    void SetApi(std::shared_ptr<worker::WorkerMasterOCApi> api)
    {
        api_ = std::move(api);
    }

    void SetApi(const HostPort &address, std::shared_ptr<worker::WorkerMasterOCApi> api)
    {
        apis_[address] = std::move(api);
    }

    void SetLookupStatus(Status status)
    {
        lookupStatus_ = std::move(status);
    }

private:
    std::shared_ptr<worker::WorkerMasterOCApi> api_;
    std::unordered_map<HostPort, std::shared_ptr<worker::WorkerMasterOCApi>> apis_;
    Status lookupStatus_;
};

class TestDistributedTopology final {
public:
    TestDistributedTopology(const HostPort &localAddress, const HostPort &peerAddress)
        : metadataRoute_(&placement_),
          membership_(snapshots_),
          endpointPolicy_(metadataRoute_, membership_)
    {
        initStatus_ = Init(localAddress, peerAddress);
    }

    ~TestDistributedTopology() = default;

    const Status &InitStatus() const
    {
        return initStatus_;
    }

    void SetOwner(const std::string &objectKey, const HostPort &address)
    {
        placement_.SetOwner(objectKey, address);
    }

    const worker::MetadataRouteResolver *Route() const
    {
        return &metadataRoute_;
    }

    const ObjectEndpointPolicy *EndpointPolicy() const
    {
        return &endpointPolicy_;
    }

private:
    static constexpr size_t MEMBER_ID_SIZE = 16;
    static constexpr size_t SHA256_HEX_SIZE = 64;
    static constexpr uint64_t TOPOLOGY_VERSION = 1;
    static constexpr char LOCAL_MEMBER_ID_FILL = 'l';
    static constexpr char PEER_MEMBER_ID_FILL = 'p';
    static constexpr char DIGEST_FILL = 'b';
    Status Init(const HostPort &localAddress, const HostPort &peerAddress)
    {
        const auto makeTokens = [](const std::string &address) {
            std::vector<uint32_t> tokens;
            for (uint32_t index = 0; index < 4; ++index) {
                tokens.emplace_back(cluster::HashAlgorithm::MakeToken(address, index, 0));
            }
            return tokens;
        };
        cluster::TopologyState topology;
        topology.clusterHasInit = true;
        topology.version = TOPOLOGY_VERSION;
        topology.tokensPerMember = 4;
        topology.members = {
            cluster::Member{ { std::string(MEMBER_ID_SIZE, LOCAL_MEMBER_ID_FILL), localAddress.ToString() },
                             cluster::MemberState::ACTIVE, makeTokens(localAddress.ToString()) },
            cluster::Member{ { std::string(MEMBER_ID_SIZE, PEER_MEMBER_ID_FILL), peerAddress.ToString() },
                             cluster::MemberState::ACTIVE, makeTokens(peerAddress.ToString()) }
        };
        std::shared_ptr<const cluster::TopologySnapshot> snapshot;
        RETURN_IF_NOT_OK(cluster::TopologySnapshot::Create(std::move(topology), TOPOLOGY_VERSION,
                                                           std::string(SHA256_HEX_SIZE, DIGEST_FILL), snapshot));
        cluster::SnapshotUpdateOutcome outcome;
        RETURN_IF_NOT_OK(snapshots_.Publish(std::move(snapshot), outcome));
        return Status::OK();
    }

    WorkerTestPlacementFacade placement_;
    worker::MetadataRouteResolver metadataRoute_;
    cluster::TopologySnapshotState snapshots_;
    cluster::MembershipEndpointView membership_;
    ObjectEndpointPolicy endpointPolicy_;
    Status initStatus_;
};

class TestGetObjectRemoteServerApi final
    : public ServerUnaryWriterReader<GetObjectRemoteRspPb, GetObjectRemoteReqPb> {
public:
    explicit TestGetObjectRemoteServerApi(GetObjectRemoteReqPb req) : req_(std::move(req))
    {
    }

    Status SendStatus(const Status &rc) override
    {
        (void)rc;
        return Status::OK();
    }

    Status Read(GetObjectRemoteReqPb &req) override
    {
        ++readCount_;
        req = req_;
        return Status::OK();
    }

    Status Write(const GetObjectRemoteRspPb &rsp) override
    {
        ++writeCount_;
        rsp_ = rsp;
        return writeStatus_;
    }

    Status Finish() override
    {
        return Status::OK();
    }

    Status ReceivePayload(std::vector<RpcMessage> &payload) override
    {
        payload = std::move(payload_);
        return Status::OK();
    }

    Status SendPayload(std::vector<RpcMessage> &payload) override
    {
        ++payloadSendCount_;
        payload_ = std::move(payload);
        return Status::OK();
    }

    Status SendPayload(const std::vector<MemView> &payload) override
    {
        (void)payload;
        return Status::OK();
    }

    Status GetOutMsg(RpcMsgFrames &outMsg) override
    {
        (void)outMsg;
        return Status::OK();
    }

    bool EnableMsgQ() override
    {
        return false;
    }

    void SetRequestInProgress() override
    {
    }

    void SetRequestComplete() override
    {
    }

    const GetObjectRemoteRspPb &Response() const
    {
        return rsp_;
    }

    const std::vector<RpcMessage> &Payload() const
    {
        return payload_;
    }

    void SetWriteStatus(const Status &rc)
    {
        writeStatus_ = rc;
    }

    size_t ReadCount() const
    {
        return readCount_;
    }

    size_t WriteCount() const
    {
        return writeCount_;
    }

    size_t PayloadSendCount() const
    {
        return payloadSendCount_;
    }

private:
    GetObjectRemoteReqPb req_;
    GetObjectRemoteRspPb rsp_;
    std::vector<RpcMessage> payload_;
    size_t readCount_{ 0 };
    size_t writeCount_{ 0 };
    size_t payloadSendCount_{ 0 };
    Status writeStatus_;
};

class TestBatchGetObjectRemoteServerApi final
    : public ServerUnaryWriterReader<BatchGetObjectRemoteRspPb, BatchGetObjectRemoteReqPb> {
public:
    explicit TestBatchGetObjectRemoteServerApi(BatchGetObjectRemoteReqPb req) : req_(std::move(req))
    {
    }

    Status SendStatus(const Status &rc) override
    {
        (void)rc;
        return Status::OK();
    }

    Status Read(BatchGetObjectRemoteReqPb &req) override
    {
        ++readCount_;
        req = req_;
        return Status::OK();
    }

    Status Write(const BatchGetObjectRemoteRspPb &rsp) override
    {
        ++writeCount_;
        rsp_ = rsp;
        return writeStatus_;
    }

    Status Finish() override
    {
        return Status::OK();
    }

    Status ReceivePayload(std::vector<RpcMessage> &payload) override
    {
        payload = std::move(payload_);
        return Status::OK();
    }

    Status SendPayload(std::vector<RpcMessage> &payload) override
    {
        ++payloadSendCount_;
        payload_ = std::move(payload);
        return Status::OK();
    }

    Status SendPayload(const std::vector<MemView> &payload) override
    {
        (void)payload;
        return Status::OK();
    }

    Status GetOutMsg(RpcMsgFrames &outMsg) override
    {
        (void)outMsg;
        return Status::OK();
    }

    bool EnableMsgQ() override
    {
        return false;
    }

    void SetRequestInProgress() override
    {
    }

    void SetRequestComplete() override
    {
    }

    const BatchGetObjectRemoteRspPb &Response() const
    {
        return rsp_;
    }

    const std::vector<RpcMessage> &Payload() const
    {
        return payload_;
    }

    void SetWriteStatus(const Status &rc)
    {
        writeStatus_ = rc;
    }

    size_t ReadCount() const
    {
        return readCount_;
    }

    size_t WriteCount() const
    {
        return writeCount_;
    }

    size_t PayloadSendCount() const
    {
        return payloadSendCount_;
    }

private:
    BatchGetObjectRemoteReqPb req_;
    BatchGetObjectRemoteRspPb rsp_;
    std::vector<RpcMessage> payload_;
    size_t readCount_{ 0 };
    size_t writeCount_{ 0 };
    size_t payloadSendCount_{ 0 };
    Status writeStatus_;
};

int GetFreeTcpPort()
{
    int sock = socket(AF_INET, SOCK_STREAM, 0);
    if (sock < 0) {
        return 0;
    }
    struct sockaddr_in addr;
    memset(&addr, 0, sizeof(addr));
    addr.sin_family = AF_INET;
    addr.sin_addr.s_addr = htonl(INADDR_LOOPBACK);
    addr.sin_port = 0;
    if (bind(sock, reinterpret_cast<struct sockaddr *>(&addr), sizeof(addr)) < 0) {
        close(sock);
        return 0;
    }
    socklen_t len = sizeof(addr);
    if (getsockname(sock, reinterpret_cast<struct sockaddr *>(&addr), &len) < 0) {
        close(sock);
        return 0;
    }
    close(sock);
    return ntohs(addr.sin_port);
}

#define FAKE_MASTER_SERVICE_METHOD(method, ...) \
    Status method(__VA_ARGS__) override          \
    {                                            \
        return Status(K_RUNTIME_ERROR, "fake master service method not used by this test"); \
    }

class FakeMasterOCServiceForDeadlineTest : public master::IMasterOCService {
public:
    Status DeleteAllCopyMeta(
        std::shared_ptr<ServerUnaryWriterReader<master::DeleteAllCopyMetaRspPb, master::DeleteAllCopyMetaReqPb>>
            serverApi) override
    {
        master::DeleteAllCopyMetaReqPb req;
        RETURN_IF_NOT_OK(serverApi->Read(req));
        {
            std::lock_guard<std::mutex> lock(mutex_);
            ++callCount_;
        }
        std::this_thread::sleep_for(std::chrono::milliseconds(10));
        master::DeleteAllCopyMetaRspPb rsp;
        return serverApi->Write(rsp);
    }

    size_t CallCount()
    {
        std::lock_guard<std::mutex> lock(mutex_);
        return callCount_;
    }

    FAKE_MASTER_SERVICE_METHOD(CreateMeta, const master::CreateMetaReqPb &, master::CreateMetaRspPb &)
    FAKE_MASTER_SERVICE_METHOD(CreateCopyMeta, const master::CreateCopyMetaReqPb &, master::CreateCopyMetaRspPb &)
    FAKE_MASTER_SERVICE_METHOD(CreateMultiCopyMeta, const master::CreateMultiCopyMetaReqPb &, master::CreateMultiCopyMetaRspPb &)
    FAKE_MASTER_SERVICE_METHOD(QueryMeta, const master::QueryMetaReqPb &, master::QueryMetaRspPb &, std::vector<RpcMessage> &)
    FAKE_MASTER_SERVICE_METHOD(RemoveMeta, const master::RemoveMetaReqPb &, master::RemoveMetaRspPb &)
    FAKE_MASTER_SERVICE_METHOD(UpdateMeta, const master::UpdateMetaReqPb &, master::UpdateMetaRspPb &)
    FAKE_MASTER_SERVICE_METHOD(GetObjectLocations, const master::GetObjectLocationsReqPb &, master::GetObjectLocationsRspPb &)
    FAKE_MASTER_SERVICE_METHOD(GIncreaseRef, const master::GIncreaseReqPb &, master::GIncreaseRspPb &)
    FAKE_MASTER_SERVICE_METHOD(GDecreaseRef, std::shared_ptr<ServerUnaryWriterReader<master::GDecreaseRspPb, master::GDecreaseReqPb>>)
    FAKE_MASTER_SERVICE_METHOD(QueryGlobalRefNum, const QueryGlobalRefNumReqPb &, QueryGlobalRefNumRspCollectionPb &)
    FAKE_MASTER_SERVICE_METHOD(IncrSeqNoMeta, const master::IncrSeqNoMetaReqPb &, master::IncrSeqNoMetaRspPb &)
    FAKE_MASTER_SERVICE_METHOD(GetSeqNoMeta, const master::GetSeqNoMetaReqPb &, master::GetSeqNoMetaRspPb &)
    FAKE_MASTER_SERVICE_METHOD(DelSeqNoMeta, const master::DelSeqNoMetaReqPb &, master::DelSeqNoMetaRspPb &)
    FAKE_MASTER_SERVICE_METHOD(PushMetaToMaster, const master::PushMetaToMasterReqPb &, master::PushMetaToMasterRspPb &)
    FAKE_MASTER_SERVICE_METHOD(GIncNestedRef, const master::GIncNestedRefReqPb &, master::GIncNestedRefRspPb &)
    FAKE_MASTER_SERVICE_METHOD(GDecNestedRef, const master::GDecNestedRefReqPb &, master::GDecNestedRefRspPb &)
    FAKE_MASTER_SERVICE_METHOD(ReconcileMembershipChange, std::shared_ptr<ServerUnaryWriterReader<master::ReconciliationRspPb, master::ReconciliationQueryPb>>)
    FAKE_MASTER_SERVICE_METHOD(MigrateMetadata, const master::MigrateMetadataReqPb &, master::MigrateMetadataRspPb &)
    FAKE_MASTER_SERVICE_METHOD(GIncreaseMasterAppRef, const master::GIncreaseReqPb &, master::GIncreaseRspPb &)
    FAKE_MASTER_SERVICE_METHOD(ReleaseGRefs, const master::ReleaseGRefsReqPb &, master::ReleaseGRefsRspPb &)
    FAKE_MASTER_SERVICE_METHOD(ReleaseGRefsOfRemoteClientId, const master::ReleaseGRefsReqPb &, master::ReleaseGRefsRspPb &)
    FAKE_MASTER_SERVICE_METHOD(CreateMultiMeta, const master::CreateMultiMetaReqPb &, master::CreateMultiMetaRspPb &)
    FAKE_MASTER_SERVICE_METHOD(ReportResource, const master::ResourceReportReqPb &, master::ResourceReportRspPb &)
    FAKE_MASTER_SERVICE_METHOD(ReportRebalanceResult, const master::ReportRebalanceResultReqPb &, master::ReportRebalanceResultRspPb &)
    FAKE_MASTER_SERVICE_METHOD(StartEvictionPolicyUpdate, const master::StartEvictionPolicyUpdateReqPb &, master::StartEvictionPolicyUpdateRspPb &)
    FAKE_MASTER_SERVICE_METHOD(GetEvictionPolicyUpdateProgress, const master::GetEvictionPolicyUpdateProgressReqPb &, master::GetEvictionPolicyUpdateProgressRspPb &)
    FAKE_MASTER_SERVICE_METHOD(LivenessCheck, const master::LivenessCheckReqPb &, master::LivenessCheckRspPb &)
    FAKE_MASTER_SERVICE_METHOD(PutP2PMeta, const PutP2PMetaReqPb &, PutP2PMetaRspPb &)
    FAKE_MASTER_SERVICE_METHOD(SubscribeReceiveEvent, std::shared_ptr<ServerUnaryWriterReader<SubscribeReceiveEventRspPb, SubscribeReceiveEventReqPb>>)
    FAKE_MASTER_SERVICE_METHOD(GetP2PMeta, std::shared_ptr<ServerUnaryWriterReader<GetP2PMetaRspPb, GetP2PMetaReqPb>>)
    FAKE_MASTER_SERVICE_METHOD(SendRootInfo, const SendRootInfoReqPb &, SendRootInfoRspPb &)
    FAKE_MASTER_SERVICE_METHOD(RecvRootInfo, std::shared_ptr<ServerUnaryWriterReader<RecvRootInfoRspPb, RecvRootInfoReqPb>>)
    FAKE_MASTER_SERVICE_METHOD(GetDataInfo, std::shared_ptr<ServerUnaryWriterReader<GetDataInfoRspPb, GetDataInfoReqPb>>)
    FAKE_MASTER_SERVICE_METHOD(AckRecvFinish, const AckRecvFinishReqPb &, AckRecvFinishRspPb &)
    FAKE_MASTER_SERVICE_METHOD(RemoveP2PLocation, const RemoveP2PLocationReqPb &, RemoveP2PLocationRspPb &)
    FAKE_MASTER_SERVICE_METHOD(ReleaseMetaData, const ReleaseMetaDataReqPb &, ReleaseMetaDataRspPb &)
    FAKE_MASTER_SERVICE_METHOD(ReplacePrimary, const master::ReplacePrimaryReqPb &, master::ReplacePrimaryRspPb &)
    FAKE_MASTER_SERVICE_METHOD(PureQueryMeta, const master::PureQueryMetaReqPb &, master::PureQueryMetaRspPb &)
    FAKE_MASTER_SERVICE_METHOD(RollbackMultiMeta, const master::RollbackMultiMetaReqPb &, master::RollbackMultiMetaRspPb &)
    FAKE_MASTER_SERVICE_METHOD(Expire, const master::ExpireReqPb &, master::ExpireRspPb &)
    FAKE_MASTER_SERVICE_METHOD(GetMetaInfo, const GetMetaInfoReqPb &, GetMetaInfoRspPb &)
    FAKE_MASTER_SERVICE_METHOD(CheckObjectDataLocation, const master::CheckObjectDataLocationReqPb &, master::CheckObjectDataLocationRspPb &)
    FAKE_MASTER_SERVICE_METHOD(BatchExists, const master::BatchExistsReqPb &, master::BatchExistsRspPb &)

private:
    std::mutex mutex_;
    size_t callCount_{ 0 };
};

#undef FAKE_MASTER_SERVICE_METHOD
}  // namespace

class WorkerOcServiceImplTest : public CommonTest {
public:
    void SetUp() override
    {
        CommonTest::SetUp();
        Init();
    }

    void Init()
    {
        objectTable_ = std::make_shared<object_cache::ObjectTable>();
        globalRefTable_ = std::make_shared<ObjectGlobalRefTable<ClientKey>>();
        localAddress_ = HostPort("127.0.0.1", 18481);
        DS_ASSERT_OK(topologyRuntime_.Init(localAddress_));
        endpointPolicy_ = std::make_unique<ObjectEndpointPolicy>(metadataRoute_,
                                                                 topologyRuntime_.Engine()->Membership());
        evictionManager_ = std::make_shared<WorkerOcEvictionManager>(objectTable_, localAddress_, localAddress_,
                                                                     metadataRoute_, nullptr);
        requestAuthenticator_ =
            std::make_shared<const worker::RequestAuthenticator>(std::make_shared<AkSkManager>(), false);
        WorkerOcServiceCrudParam param = MakeCrudParam();
        deleteProc_ = std::make_shared<WorkerOcServiceDeleteImpl>(param, requestAuthenticator_, localAddress_, nullptr);
        gRefProc_ = std::make_shared<WorkerOcServiceGlobalReferenceImpl>(param, globalRefTable_, requestAuthenticator_,
                                                                         localAddress_);
        impl_ = std::make_shared<WorkerOCServiceImpl>(
            localAddress_, localAddress_, objectTable_, requestAuthenticator_, evictionManager_, nullptr,
            nullptr, topologyRuntime_.Engine(), metadataRoute_, topologyRuntime_.Engine()->Membership(),
            &exitRequested_, topologyRuntime_.Engine()->IsRestart(), false);
        dataClearImpl_ = std::make_shared<WorkerOcServiceClearDataFlow>(
            objectTable_, globalRefTable_, nullptr, gRefProc_, deleteProc_, metadataRoute_, *endpointPolicy_,
            localAddress_.ToString());
        impl_->InitServiceImpl();
    }

    void TearDown() override
    {
        RecoverMasterAppRefEvent::GetInstance().RemoveSubscriber(kRecoverMasterAppRefSubscriber);
        dataClearImpl_.reset();
        deleteProc_.reset();
        gRefProc_.reset();
        impl_.reset();
        evictionManager_.reset();
        RELEASE_STUBS  // Clear global stubs to prevent interference with concurrent tests
        CommonTest::TearDown();
    }

    void StartSubscriptionGet(GetReqPb &req, int64_t rpcTimeoutMs, std::shared_ptr<GetRequest> &request,
                              std::future<std::pair<GetRspPb, Status>> &reply)
    {
        std::promise<std::pair<GetRspPb, Status>> promise;
        reply = promise.get_future();
        auto rpc = std::make_shared<LocalServerUnaryWriterReader<GetRspPb, GetReqPb>>(req, std::move(promise));
        DS_ASSERT_OK(rpc->Read(req));
        request = std::make_shared<GetRequest>(AccessRecorderKey::DS_POSIX_GET);
        DS_ASSERT_OK(request->Init("", req, impl_->memoryRefTable_, rpc, std::make_shared<ThreadPool>(1, 1, "get_test"),
                                   ClientKey::Intern("reader")));
        BINEXPECT_CALL(&WorkerOcServiceGetImpl::TryGetObjectFromRemote, (_, _, _)).WillOnce(Return(Status::OK()));
        ScopedRequestContext caller(ScopedRequestContext::IsolatedTask{});
        GetRequestContext()->reqTimeoutDuration.Init(rpcTimeoutMs);
        DS_ASSERT_OK(impl_->getProc_->ProcessGetObjectRequest(req.sub_timeout(), request));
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
        DS_ASSERT_OK(objectTable_->Insert(objectKey, std::move(obj)));
    }

    void AddReadableObject(const std::string &objectKey, uint64_t version = 1, uint64_t dataSize = 1024)
    {
        auto obj = std::make_unique<ObjCacheShmUnit>();
        obj->SetDataSize(dataSize);
        obj->SetCreateTime(version);
        obj->SetLifeState(ObjectLifeState::OBJECT_PUBLISHED);
        obj->modeInfo.SetWriteMode(WriteMode::NONE_L2_CACHE_EVICT);
        obj->stateInfo.SetDataFormat(DataFormat::BINARY);
        obj->stateInfo.SetPrimaryCopy(true);
        obj->SetShmUnit(std::make_shared<ShmUnit>());
        DS_ASSERT_OK(objectTable_->Insert(objectKey, std::move(obj)));
    }

    void AddTransferableObject(const std::string &objectKey, uint64_t dataSize)
    {
        auto obj = std::make_unique<ObjCacheShmUnit>();
        auto shmUnit = std::make_shared<ShmUnit>();
        DS_ASSERT_OK(shmUnit->AllocateMemory("", dataSize, false));
        obj->SetShmUnit(std::move(shmUnit));
        obj->SetDataSize(dataSize);
        obj->SetCreateTime(1);
        obj->SetLifeState(ObjectLifeState::OBJECT_PUBLISHED);
        obj->modeInfo.SetWriteMode(WriteMode::NONE_L2_CACHE);
        obj->stateInfo.SetDataFormat(DataFormat::BINARY);
        obj->stateInfo.SetPrimaryCopy(true);
        DS_ASSERT_OK(objectTable_->Insert(objectKey, std::move(obj)));
    }

    static void SetVerifiedUnavailablePorts(PeerUbAdmission *admission, const HostPort &peer)
    {
        ASSERT_NE(admission, nullptr);
        UbHealthSummary summary;
        summary.worker = peer;
        summary.incarnation = "remote-get-requester";
        summary.epoch = 1;
        summary.writable = false;
        summary.state = UbAdmissionState::UNAVAILABLE;
        summary.reason = UbFailureClass::PORT_UNAVAILABLE_ERROR4;
        summary.lastStatusCode = StatusCode::K_URMA_ERROR;
        admission->ReplaceGlobalSummaries({ summary });
        DS_ASSERT_OK(admission->CheckWriteTarget(peer, UbOperationKind::WORKER_REMOTE_GET_WRITEBACK));
        const UbPortHealthSummary ports{ true, 4, 4, 1, false };
        ASSERT_TRUE(admission->ApplyPortHealth(peer, ports, UbPortHealthEvidenceSource::QUERY_RESPONSE));
        ASSERT_EQ(admission->CheckWriteTarget(peer, UbOperationKind::WORKER_REMOTE_GET_WRITEBACK).GetCode(),
                  K_URMA_WORKER_UNAVAILABLE);
    }

    static GetObjectRemoteReqPb MakeUrmaRemoteGetRequest(const std::string &objectKey, uint64_t dataSize,
                                                         const HostPort &peer, uint64_t remoteOffset = 0)
    {
        GetObjectRemoteReqPb req;
        req.set_object_key(objectKey);
        req.set_data_size(dataSize);
        req.set_read_size(dataSize);
        auto *urmaInfo = req.mutable_urma_info();
        urmaInfo->set_seg_va(0x1000);
        urmaInfo->set_seg_data_offset(remoteOffset);
        urmaInfo->mutable_request_address()->set_host(peer.Host());
        urmaInfo->mutable_request_address()->set_port(peer.Port());
        return req;
    }

    void AddWorkerRef(const std::string &objectKey, const std::string &clientId = "client-id")
    {
        std::vector<std::string> objectKeys{ objectKey };
        std::vector<std::string> failIncIds;
        std::vector<std::string> firstIncIds;
        DS_ASSERT_OK(globalRefTable_->GIncreaseRef(ClientKey::Intern(clientId), objectKeys, failIncIds, firstIncIds));
        ASSERT_TRUE(failIncIds.empty());
    }

    void InitImplClearDataFlow()
    {
        impl_->clearDataFlow_ = std::make_unique<WorkerOcServiceClearDataFlow>(
            objectTable_, globalRefTable_, nullptr, impl_->gRefProc_, impl_->deleteProc_, metadataRoute_,
            *endpointPolicy_, localAddress_.ToString());
    }

    WorkerOcServiceCrudParam MakeCrudParam(std::shared_ptr<WorkerMasterOCApiManager> apiManager = nullptr,
                                           const worker::MetadataRouteResolver *metadataRoute = nullptr,
                                           const ObjectEndpointPolicy *endpointPolicy = nullptr,
                                           std::function<void(const HostPort &, const std::string &, const Status &)>
                                               observer = nullptr,
                                           std::function<bool(const HostPort &)> failureReported = nullptr)
    {
        return WorkerOcServiceCrudParam{
            .workerMasterApiManager = std::move(apiManager),
            .workerRequestManager = requestManager_,
            .memoryRefTable = nullptr,
            .objectTable = objectTable_,
            .evictionManager = evictionManager_,
            .workerDevOcManager = nullptr,
            .asyncPersistenceDelManager = nullptr,
            .asyncSendManager = nullptr,
            .metadataSize = 0,
            .persistenceApi = nullptr,
            .metadataRouteResolver = metadataRoute == nullptr ? &metadataRoute_ : metadataRoute,
            .endpointPolicy = endpointPolicy == nullptr ? endpointPolicy_.get() : endpointPolicy,
            .exitRequested = &exitRequested_,
            .metadataRpcObserver = std::move(observer),
            .allowDirectoryLag = false,
            .metadataRpcFailureReported = std::move(failureReported),
        };
    }

    std::unique_ptr<SafeObjType> MakeMetadataFailureObject(ObjectLifeState lifeState)
    {
        auto object = std::make_unique<ObjCacheShmUnit>();
        object->SetDataSize(K_METADATA_FAILURE_TEST_DATA_SIZE);
        object->SetLifeState(lifeState);
        object->modeInfo.SetWriteMode(WriteMode::NONE_L2_CACHE);
        object->stateInfo.SetDataFormat(DataFormat::BINARY);
        return std::make_unique<SafeObjType>(std::move(object));
    }

    std::unique_ptr<WorkerOcServicePublishImpl> MakePublishProcessor(
        const std::shared_ptr<WorkerMasterOCApiManager> &apiManager)
    {
        auto param = MakeCrudParam(apiManager);
        return std::make_unique<WorkerOcServicePublishImpl>(param, std::make_shared<ThreadPool>(1),
                                                            requestAuthenticator_, localAddress_);
    }

protected:
    static constexpr const char *kRecoverMasterAppRefSubscriber = "WorkerOcServiceImplTest.RecoverMasterAppRef";

    WorkerTestPlacementFacade placement_;
    worker::MetadataRouteResolver metadataRoute_{ &placement_ };
    ObjectTopologyTestRuntime topologyRuntime_;
    std::unique_ptr<ObjectEndpointPolicy> endpointPolicy_;
    std::atomic<bool> exitRequested_{ false };
    HostPort localAddress_;
    std::shared_ptr<ObjectTable> objectTable_;
    std::shared_ptr<ObjectGlobalRefTable<ClientKey>> globalRefTable_;
    std::shared_ptr<WorkerOcEvictionManager> evictionManager_;
    std::shared_ptr<const worker::RequestAuthenticator> requestAuthenticator_;
    WorkerRequestManager requestManager_;
    std::shared_ptr<WorkerOCServiceImpl> impl_;
    std::shared_ptr<WorkerOcServiceGlobalReferenceImpl> gRefProc_;
    std::shared_ptr<WorkerOcServiceDeleteImpl> deleteProc_;
    std::shared_ptr<WorkerOcServiceClearDataFlow> dataClearImpl_;
};

class WorkerOcServiceImplWithAllocatorTest : public WorkerOcServiceImplTest {
public:
    void SetUp() override
    {
        WorkerOcServiceImplTest::SetUp();
        savedArenaPerTenant_ = FLAGS_arena_per_tenant;
        FLAGS_arena_per_tenant = 1;
        allocator_ = memory::Allocator::Instance();
        allocator_->ResetForTest();
        DS_ASSERT_OK(allocator_->Init(K_REMOTE_GET_TEST_MEMORY_SIZE));
    }

    void TearDown() override
    {
        WorkerOcServiceImplTest::TearDown();
        objectTable_.reset();
        allocator_->ResetForTest();
        allocator_ = nullptr;
        FLAGS_arena_per_tenant = savedArenaPerTenant_;
    }

    void AddStagedAppend(const std::string &key, uint64_t size, std::shared_ptr<SafeObjType> &entry)
    {
        ASSERT_NO_FATAL_FAILURE(AddTransferableObject(key, size));
        DS_ASSERT_OK(objectTable_->Get(key, entry));
        DS_ASSERT_OK(entry->WLock());
        Raii unlock([&entry] { entry->WUnlock(); });
        auto *object = SafeObjType::GetDerived<ObjCacheShmUnit>(*entry);
        object->SetAppend();
        object->stateInfo.SetPrimaryCopy(false);
        object->stateInfo.SetMigrationUnconfirmed(true);
        DS_ASSERT_OK(object->GetAppendState()->RestoreCompacted(size, size));
    }

private:
    memory::Allocator *allocator_{ nullptr };
    uint32_t savedArenaPerTenant_{ 0 };
};

static void CaptureSubscriptionTimer(std::function<void()> &callback)
{
    ASSERT_TRUE(TimerQueue::GetInstance()->Initialize());
    BINEXPECT_CALL(&TimerQueue::AddTimer, (_, _, _))
        .WillOnce(testing::DoAll(testing::SaveArg<1>(&callback), Return(Status::OK())));
}

TEST_F(WorkerOcServiceImplWithAllocatorTest, MultiCreateChargesEachAggregateOnce)
{
    MultiCreateReqPb req;
    req.set_skip_check_existence(true);
    constexpr int count = 80;
    constexpr uint64_t size = 400 * 1024;
    for (int i = 0; i < count; ++i) {
        req.add_object_key(std::to_string(i));
        req.add_data_size(size);
    }
    MultiCreateRspPb resp;
    // Five objects share a 2 MiB allocation. Rounding each object separately would exceed 32 MiB.
    DS_ASSERT_OK(impl_->createProc_->CheckMultiCreateCapacity(req, {}, resp));
}

TEST_F(WorkerOcServiceImplWithAllocatorTest, MultiCreateRechecksPublishedNXKey)
{
    ScopedRequestContext ctx;
    GetRequestContext()->reqTimeoutDuration.Init(5000);
    const std::vector<std::string> keys{ "published", "missing" };
    MultiCreateReqPb req;
    req.set_client_id("nx-client");
    req.set_request_timeout(5000);
    MultiCreateRspPb resp;
    for (const auto &key : keys) {
        req.add_object_key(key);
        resp.add_exists(false);
    }
    req.add_data_size(K_REMOTE_GET_TEST_MEMORY_SIZE + 1);
    req.add_data_size(1024);
    ASSERT_NO_FATAL_FAILURE(AddReadableObject(keys.front()));
    DS_ASSERT_OK(impl_->createProc_->MultiCreateImpl(req, keys, resp));
    EXPECT_TRUE(resp.exists(0));
    EXPECT_FALSE(resp.exists(1));
    ASSERT_EQ(resp.results_size(), 2);
    EXPECT_FALSE(resp.results(1).shm_id().empty());
}

TEST_F(WorkerOcServiceImplWithAllocatorTest, MultiCreateStopsNXRecheckBeforeLockedKey)
{
    ScopedRequestContext ctx;
    const std::vector<std::string> keys{ "missing", "locked" };
    MultiCreateReqPb req;
    MultiCreateRspPb resp;
    for (const auto &key : keys) {
        req.add_object_key(key);
        resp.add_exists(false);
    }
    req.add_data_size(K_REMOTE_GET_TEST_MEMORY_SIZE + 1);
    req.add_data_size(K_REMOTE_GET_TEST_MEMORY_SIZE + 1);
    ASSERT_NO_FATAL_FAILURE(AddReadableObject(keys.back()));
    std::shared_ptr<SafeObjType> entry;
    DS_ASSERT_OK(objectTable_->Get(keys.back(), entry));
    DS_ASSERT_OK(entry->WLock());
    Raii unlock([&entry]() { entry->WUnlock(); });
    GetRequestContext()->reqTimeoutDuration.Init(100);
    EXPECT_EQ(impl_->createProc_->CheckMultiCreateCapacity(req, keys, resp).GetCode(), K_NO_SPACE);

    req.set_data_size(0, 1024);
    GetRequestContext()->reqTimeoutDuration.Init(10);
    EXPECT_EQ(impl_->createProc_->CheckMultiCreateCapacity(req, keys, resp).GetCode(), K_RPC_DEADLINE_EXCEEDED);
}

TEST_F(WorkerOcServiceImplWithAllocatorTest, GetTimerReturnsPartialHitDespiteExpiredThreadDeadline)
{
    DS_ASSERT_OK(evictionManager_->Init(globalRefTable_));
    constexpr int64_t rpcTimeoutMs = 30000;
    constexpr int64_t subTimeoutMs = 1000;
    constexpr size_t bytes = 64;
    AddTransferableObject("hit", bytes);
    GetReqPb req;
    req.add_object_keys("hit");
    req.add_object_keys("missing");
    req.set_sub_timeout(subTimeoutMs);
    std::future<std::pair<GetRspPb, Status>> reply;
    std::shared_ptr<GetRequest> request;
    std::function<void()> callback;
    CaptureSubscriptionTimer(callback);
    ScopedRequestContext timerThread(ScopedRequestContext::IsolatedTask{});
    GetRequestContext()->reqTimeoutDuration.Init(0);
    ASSERT_NO_FATAL_FAILURE(StartSubscriptionGet(req, rpcTimeoutMs, request, reply));
    ASSERT_TRUE(callback);
    ASSERT_EQ(request->GetReadyCount(), 1u);
    ASSERT_EQ(request->GetNotReadyCount(), 1u);
    callback();
    EXPECT_LE(GetRequestContext()->reqTimeoutDuration.CalcRealRemainingTime(), 0);
    ASSERT_EQ(reply.wait_for(std::chrono::seconds(0)), std::future_status::ready);
    auto [response, status] = reply.get();
    DS_ASSERT_OK(status);
    ASSERT_EQ(response.payload_info_size(), 1);
    EXPECT_EQ(response.payload_info(0).object_key(), "hit");
    EXPECT_EQ(response.payload_info(0).data_size(), bytes);
    ASSERT_EQ(response.objects_size(), 1);
    EXPECT_EQ(response.objects(0).object_key(), "missing");
    EXPECT_EQ(response.objects(0).data_size(), -1);
}

TEST_F(WorkerOcServiceImplTest, BatchGetNotFoundOnlyPreservesIoError)
{
    ScopedRequestContext context;
    for (const auto first : { K_IO_ERROR, K_OUT_OF_RANGE }) {
        SCOPED_TRACE(first);
        GetRequestContext()->reqTimeoutDuration.Init(10'000);
        GetReqPb req;
        req.add_object_keys("first");
        req.add_object_keys("missing");
        std::promise<std::pair<GetRspPb, Status>> promise;
        auto reply = promise.get_future();
        auto rpc = std::make_shared<LocalServerUnaryWriterReader<GetRspPb, GetReqPb>>(req, std::move(promise));
        DS_ASSERT_OK(rpc->Read(req));
        auto request = std::make_shared<GetRequest>(AccessRecorderKey::DS_POSIX_GET);
        DS_ASSERT_OK(request->Init("", req, impl_->memoryRefTable_, rpc, std::make_shared<ThreadPool>(1, 1, "get_test"),
                                   ClientKey::Intern("reader")));
        DS_ASSERT_OK(request->MarkFailed("first", Status(first, "first error")));
        DS_ASSERT_OK(request->MarkFailed("missing", Status(K_NOT_FOUND, "retry exhausted")));
        EXPECT_EQ(request->GetReadyCount(), 2u);
        EXPECT_EQ(request->GetNotReadyCount(), 0u);
        EXPECT_EQ(request->GetObjects().at("first").rc.GetCode(), first);
        EXPECT_EQ(request->GetObjects().at("missing").rc.GetCode(), K_NOT_FOUND);
        DS_ASSERT_OK(request->ReturnToClient());
        ASSERT_EQ(reply.wait_for(std::chrono::seconds(0)), std::future_status::ready);
        const auto [response, status] = reply.get();
        DS_ASSERT_OK(status);
        EXPECT_EQ(response.last_rc().error_code(), first == K_IO_ERROR ? K_IO_ERROR : K_NOT_FOUND);
    }
}

TEST_F(WorkerOcServiceImplTest, GetTimerDoesNotRestartExpiredRpcDeadline)
{
    constexpr int64_t rpcTimeoutMs = 100;
    constexpr int64_t subTimeoutMs = 1000;
    GetReqPb req;
    req.add_object_keys("missing");
    req.set_sub_timeout(subTimeoutMs);
    std::future<std::pair<GetRspPb, Status>> reply;
    std::shared_ptr<GetRequest> request;
    std::function<void()> callback;
    CaptureSubscriptionTimer(callback);
    ScopedRequestContext timerThread(ScopedRequestContext::IsolatedTask{});
    GetRequestContext()->reqTimeoutDuration.Init();
    ASSERT_NO_FATAL_FAILURE(StartSubscriptionGet(req, rpcTimeoutMs, request, reply));
    ASSERT_TRUE(callback);
    std::this_thread::sleep_for(std::chrono::milliseconds(rpcTimeoutMs));
    callback();
    EXPECT_GT(GetRequestContext()->reqTimeoutDuration.CalcRealRemainingTime(), 0);
    ASSERT_EQ(reply.wait_for(std::chrono::seconds(0)), std::future_status::ready);
    EXPECT_EQ(reply.get().second.GetCode(), K_RPC_DEADLINE_EXCEEDED);
}

TEST_F(WorkerOcServiceImplTest, DeviceGetTimerIgnoresExpiredThreadDeadline)
{
    constexpr int64_t rpcTimeoutMs = 30000;
    constexpr int64_t subTimeoutMs = 1000;
    WorkerDeviceOcManager manager(impl_.get());
    GetDeviceObjectReqPb req;
    std::promise<std::pair<GetDeviceObjectRspPb, Status>> promise;
    auto reply = promise.get_future();
    auto rpc = std::make_shared<LocalServerUnaryWriterReader<GetDeviceObjectRspPb, GetDeviceObjectReqPb>>(
        req, std::move(promise));
    std::function<void()> callback;
    CaptureSubscriptionTimer(callback);
    BINEXPECT_CALL(&WorkerDeviceOcManager::TryGetDeviceObjectFromRemote, (_, _, _)).WillOnce(Return(Status::OK()));
    ScopedRequestContext timerThread(ScopedRequestContext::IsolatedTask{});
    GetRequestContext()->reqTimeoutDuration.Init(0);
    {
        ScopedRequestContext caller(ScopedRequestContext::IsolatedTask{});
        GetRequestContext()->reqTimeoutDuration.Init(rpcTimeoutMs);
        DS_ASSERT_OK(manager.ProcessGetDeviceObjectRequest({ "missing" }, rpc, subTimeoutMs,
                                                           ClientKey::Intern("reader")));
    }
    ASSERT_TRUE(callback);
    callback();
    EXPECT_LE(GetRequestContext()->reqTimeoutDuration.CalcRealRemainingTime(), 0);
    ASSERT_EQ(reply.wait_for(std::chrono::seconds(0)), std::future_status::ready);
    DS_ASSERT_OK(reply.get().second);
}

#ifdef BUILD_PIPLN_H2D
TEST_F(WorkerOcServiceImplWithAllocatorTest, Rh2dFullQueueLeavesBothRefilledObjectsUnlocked)
{
    constexpr size_t coldCount = 2;
    constexpr size_t bytes = SpillFileManager::LARGE_OBJ_SIZE_THRESHOLD;
    auto *spill = WorkerOcSpill::Instance();
    spill->ResetForTest();
    const auto oldDirectory = std::exchange(FLAGS_spill_directory, GetTestCaseDataDir());
    const auto oldMode = std::exchange(FLAGS_spill_io_mode, "buffered");
    const auto pipelineEnabled = ClientPipelineRH2DEnabled().exchange(true);
    Raii restore([&] {
        spill->ResetForTest();
        FLAGS_spill_directory = oldDirectory;
        FLAGS_spill_io_mode = oldMode;
        ClientPipelineRH2DEnabled().store(pipelineEnabled);
    });
    DS_ASSERT_OK(spill->Init());
    DS_ASSERT_OK(evictionManager_->Init(globalRefTable_));
    BINEXPECT_CALL(&WorkerOcSpill::HasAsyncReadBackend, ()).WillRepeatedly(Return(true));

    auto request = std::make_shared<GetRequest>(AccessRecorderKey::DS_POSIX_GET);
    auto &objects = request->GetObjects();
    for (const auto *key : { "a", "b", "c", "d" }) {
        objects.try_emplace(key);
    }
    // Assign roles in Get traversal order: both refills, the hot enqueue, then an ordinary remote miss.
    std::vector<std::string> keys;
    for (const auto &object : objects) {
        keys.push_back(object.first);
    }
    auto &chunks = request->GetH2DChunkManager();
    auto producer = std::make_shared<OsXprtPipln::PipelineRH2DQueueProducer>();
    chunks.RegisterPipelineProducer(producer, 0);
    std::array<std::shared_ptr<SafeObjType>, coldCount> cold;
    for (size_t i = 0; i <= coldCount; ++i) {
        OsXprtPipln::DevShmInfo device{ .devType = OsXprtPipln::TargetDeviceType::MOCK, .devId = 0,
                                       .ptr = nullptr, .size = bytes };
        DS_ASSERT_OK(chunks.AddKey(keys[i], i + 1, device));
        chunks.AddReqIdMap(i + 1, i + 1);
        if (i == coldCount) {
            AddTransferableObject(keys[i], bytes);
            break;
        }
        const std::string value(bytes, static_cast<char>('a' + i));
        DS_ASSERT_OK(spill->Spill(keys[i], value.data(), value.size()));
        ASSERT_TRUE(FileExist(spill->GetObjectLocation(keys[i])));
        AddObject(keys[i], 1, bytes);
        DS_ASSERT_OK(objectTable_->Get(keys[i], cold[i]));
        (*cold[i])->stateInfo.SetSpillState(true);
    }
    Queue<uint64_t> queue(coldCount);
    std::promise<void> full;
    BINEXPECT_CALL(&OsXprtPipln::PipelineRH2DQueueProducer::ProduceOne, (_, _, _)).Times(3).WillRepeatedly(
        Invoke([&](uint32_t, const OsXprtPipln::PipelineRH2DMsg &msg, uint32_t) {
            const uint64_t id = msg.chunkTag.reqId;
            auto rc = queue.Add(id);
            if (rc.GetCode() == K_TRY_AGAIN) {
                EXPECT_EQ(id, coldCount + 1);
                full.set_value();
                return queue.Offer(id, 3000);
            }
            return rc;
        }));
    constexpr char lookup[] = "worker.SpillReadBatch.lookup";
    DS_ASSERT_OK(inject::Set(lookup, "call()"));
    Raii clear([&] { (void)inject::Clear(lookup); });
    auto get = std::async(std::launch::async, [&] {
        ScopedRequestContext context;
        GetRequestContext()->reqTimeoutDuration.Init(5000);
        std::set<ReadKey> misses;
        return impl_->getProc_->TryGetObjectFromLocal(request, misses);
    });
    ASSERT_EQ(full.get_future().wait_for(std::chrono::seconds(2)), std::future_status::ready);
    for (size_t i = 0; i < coldCount; ++i) {
        DS_ASSERT_OK(cold[i]->TryWLock());
        Raii unlock([&] { cold[i]->WUnlock(); });
        ASSERT_TRUE((*cold[i])->IsShmUnitExistsAndComplete());
        const auto *data = static_cast<const char *>((*cold[i])->GetShmUnit()->GetPointer())
                           + (*cold[i])->GetMetadataSize();
        EXPECT_TRUE(std::all_of(data, data + bytes, [i](char c) { return c == static_cast<char>('a' + i); }));
    }
    EXPECT_EQ(get.wait_for(std::chrono::milliseconds(0)), std::future_status::timeout);
    uint64_t consumed = 0;
    DS_ASSERT_OK(queue.Poll(&consumed, 1000));
    EXPECT_EQ(consumed, 1u);
    DS_ASSERT_OK(get.get());
    EXPECT_EQ(inject::GetExecuteCount(lookup), 0u);
    EXPECT_NE(objects.at(keys[coldCount]).params, nullptr);
}
#endif

TEST_F(WorkerOcServiceImplTest, DeprecatedHashRpcReturnsInvalid)
{
    HgetRequestPb getRequest;
    HgetReplyPb getReply;
    EXPECT_EQ(impl_->Hget(getRequest, getReply).GetCode(), K_INVALID);
    EXPECT_TRUE(getReply.ShortDebugString().empty());

    HsetRequestPb setRequest;
    HsetReplyPb setReply;
    EXPECT_EQ(impl_->Hset(setRequest, setReply).GetCode(), K_INVALID);
    EXPECT_TRUE(setReply.ShortDebugString().empty());

    HdelRequestPb delRequest;
    HdelReplyPb delReply;
    EXPECT_EQ(impl_->Hdel(delRequest, delReply).GetCode(), K_INVALID);
    EXPECT_TRUE(delReply.ShortDebugString().empty());

    HgetallRequestPb getAllRequest;
    HgetallReplyPb getAllReply;
    EXPECT_EQ(impl_->Hgetall(getAllRequest, getAllReply).GetCode(), K_INVALID);
    EXPECT_TRUE(getAllReply.ShortDebugString().empty());
}

TEST_F(WorkerOcServiceImplTest, ObjectEntryOnlyAcceptsBinaryAndHeteroMetadataFormats)
{
    auto makeMeta = [](uint32_t dataFormat) {
        ObjectMetaPb meta;
        meta.set_object_key("metadata-format-entry");
        meta.set_data_size(8);
        meta.mutable_config()->set_data_format(dataFormat);
        return meta;
    };

    for (uint32_t format :
         { static_cast<uint32_t>(DataFormat::LIST), static_cast<uint32_t>(DataFormat::HASH_MAP), 99U }) {
        SafeObjType entry;
        auto rc = SetObjectEntryAccordingToMeta(makeMeta(format), impl_->GetMetadataSize(), entry);
        EXPECT_EQ(rc.GetCode(), K_INVALID);
        EXPECT_EQ(entry.Get(), nullptr);
    }

    SafeObjType binaryEntry;
    DS_ASSERT_OK(SetObjectEntryAccordingToMeta(makeMeta(static_cast<uint32_t>(DataFormat::BINARY)),
                                               impl_->GetMetadataSize(), binaryEntry));
    ASSERT_NE(binaryEntry.Get(), nullptr);
    EXPECT_TRUE(binaryEntry->IsBinary());

    SafeObjType heteroEntry;
    DS_ASSERT_OK(SetObjectEntryAccordingToMeta(makeMeta(static_cast<uint32_t>(DataFormat::HETERO)),
                                               impl_->GetMetadataSize(), heteroEntry));
    ASSERT_NE(heteroEntry.Get(), nullptr);
    EXPECT_TRUE(heteroEntry->IsHetero());
}

TEST_F(WorkerOcServiceImplTest, NodeRestartAlwaysTriggersMetadataRecovery)
{
    const std::map<std::string, int64_t> restartFacts{ { "127.0.0.1:18482", 123 } };
    using RecoverRestartedWorkersMethod =
        Status (WorkerOCServiceImpl::*)(const std::map<std::string, int64_t> &);
    BINEXPECT_CALL((RecoverRestartedWorkersMethod)&WorkerOCServiceImpl::RecoverMetadataOfRestartedWorkers, (_))
        .WillOnce(Invoke([&restartFacts](const std::map<std::string, int64_t> &actualFacts) {
            EXPECT_EQ(actualFacts, restartFacts);
            return Status::OK();
        }));

    DS_ASSERT_OK(impl_->HandleNodeRestartEvent(restartFacts, true));
}

using WorkerOcRemoteGetAdmissionTest = WorkerOcServiceImplWithAllocatorTest;

TEST(DeprecatedPersistenceDeleteTest, RejectsWithoutWorkerOrStorageAccess)
{
    object_cache::MasterWorkerOCServiceImpl service(nullptr);
    DeletePersistenceObjectReqPb request;
    DeletePersistenceObjectRspPb response;
    DS_ASSERT_OK(service.DeletePersistenceObject(request, response));
    EXPECT_EQ(response.last_rc().error_code(), K_NOT_SUPPORTED);
    EXPECT_FALSE(response.last_rc().error_msg().empty());
}

TEST_F(WorkerOcServiceImplTest, AllocationIdReservationUsesStableShmIdAndRejectsConcurrentDuplicate)
{
    const std::string allocationId = GetStringUuid();
    constexpr size_t requestCount = 16;
    std::vector<std::future<Status>> requests;
    requests.reserve(requestCount);
    for (size_t i = 0; i < requestCount; ++i) {
        requests.emplace_back(std::async(std::launch::async, [this, &allocationId] {
            ShmKey shmId;
            return impl_->createProc_->ReserveAllocationId(allocationId, shmId);
        }));
    }

    size_t successCount = 0;
    size_t retryCount = 0;
    for (auto &request : requests) {
        Status rc = request.get();
        successCount += rc.IsOk() ? 1 : 0;
        retryCount += rc.GetCode() == K_TRY_AGAIN ? 1 : 0;
    }
    EXPECT_EQ(successCount, 1u);
    EXPECT_EQ(retryCount, requestCount - 1);
    EXPECT_EQ(impl_->createProc_->creatingAllocations_.erase(ShmKey::Intern(allocationId)), 1u);
}

TEST_F(WorkerOcServiceImplTest, AllocationIdReservationPreventsStaleShmLookupRace)
{
    constexpr const char *injectPoint = "WorkerOcServiceCreateImpl.ReserveAllocationId.afterShmLookup";
    const std::string allocationId = GetStringUuid();
    const ShmKey shmId = ShmKey::Intern(allocationId);
    DS_ASSERT_OK(inject::Set(injectPoint, "1*pause()"));

    auto pausedRequest = std::async(std::launch::async, [this, &allocationId] {
        ShmKey reservedShmId;
        return impl_->createProc_->ReserveAllocationId(allocationId, reservedShmId);
    });
    Raii clearInject([injectPoint]() { (void)inject::Clear(injectPoint); });
    ASSERT_TRUE(WaitForInjectPointExecuteCount(injectPoint, 1, std::chrono::seconds(1)));

    ShmKey concurrentShmId;
    const Status concurrentRc = impl_->createProc_->ReserveAllocationId(allocationId, concurrentShmId);
    const auto clientId = ClientKey::Intern("stale-lookup-client");
    if (concurrentRc.IsOk()) {
        auto shmUnit = std::make_shared<ShmUnit>();
        shmUnit->id = shmId;
        impl_->memoryRefTable_->AddShmUnit(clientId, shmUnit);
        (void)impl_->createProc_->creatingAllocations_.erase(shmId);
    }

    DS_ASSERT_OK(inject::Clear(injectPoint));
    EXPECT_EQ(concurrentRc.GetCode(), K_TRY_AGAIN);
    ASSERT_EQ(pausedRequest.wait_for(std::chrono::seconds(1)), std::future_status::ready);
    DS_EXPECT_OK(pausedRequest.get());
    EXPECT_EQ(impl_->createProc_->creatingAllocations_.erase(shmId), 1u);
    if (concurrentRc.IsOk()) {
        DS_EXPECT_OK(impl_->memoryRefTable_->RemoveShmUnit(clientId, shmId));
    }
}

TEST_F(WorkerOcServiceImplTest, ResolveCreateShmIdUsesAllocationIdAndRejectsInvalidUuid)
{
    const std::string allocationId = GetStringUuid();
    ShmKey shmId;
    bool reserved = false;

    DS_ASSERT_OK(impl_->createProc_->ResolveCreateShmId(allocationId, shmId, reserved));
    EXPECT_TRUE(reserved);
    EXPECT_EQ(shmId.ToString(), allocationId);
    EXPECT_EQ(impl_->createProc_->creatingAllocations_.erase(shmId), 1u);

    auto shmUnit = std::make_shared<ShmUnit>();
    shmUnit->id = shmId;
    const auto clientId = ClientKey::Intern("allocation-id-client");
    impl_->memoryRefTable_->AddShmUnit(clientId, shmUnit, K_META_MOVING_RETRY_TIMEOUT_MS, true);
    EXPECT_EQ(impl_->createProc_->ReserveAllocationId(allocationId, shmId).GetCode(), K_DUPLICATED);
    DS_EXPECT_OK(impl_->memoryRefTable_->RemoveShmUnit(clientId, shmId));

    EXPECT_EQ(impl_->createProc_->ResolveCreateShmId("not-a-uuid", shmId, reserved).GetCode(), K_INVALID);
}

TEST_F(WorkerOcServiceImplTest, ReserveMultiAllocationIdsPreservesPositionAndValidatesCount)
{
    const std::vector<std::string> allocationIds = { GetStringUuid(), GetStringUuid() };
    MultiCreateReqPb request;
    request.add_object_key("key-0");
    request.add_object_key("key-1");
    for (const auto &allocationId : allocationIds) {
        request.add_allocation_ids(allocationId);
    }

    std::vector<ShmKey> shmIds;
    std::vector<ShmKey> reservations;
    DS_ASSERT_OK(impl_->createProc_->ReserveMultiAllocationIds(request, shmIds, reservations));
    ASSERT_EQ(shmIds.size(), allocationIds.size());
    for (size_t index = 0; index < allocationIds.size(); ++index) {
        EXPECT_EQ(shmIds[index].ToString(), allocationIds[index]);
    }
    impl_->createProc_->ReleaseReservations(reservations);

    request.add_object_key("key-2");
    EXPECT_EQ(impl_->createProc_->ReserveMultiAllocationIds(request, shmIds, reservations).GetCode(), K_INVALID);
}

TEST_F(WorkerOcServiceImplTest, DecreaseMemoryRefDelaysOnlyMarkedShmUnit)
{
    SetUnhealthy();
    Raii restoreHealth([] { SetUnhealthy(); });
    placement_.SetOwner("decrease-memory-ref", localAddress_);
    DS_ASSERT_OK(topologyRuntime_.StartWithActiveLocalMember(localAddress_));
    impl_->healthStateUpdatesEnabled_.store(true, std::memory_order_release);
    impl_->reconciliationReady_.store(true, std::memory_order_release);
    DS_ASSERT_OK(impl_->RefreshStartupHealth());

    ScopedRequestContext requestContext;
    GetRequestContext()->reqTimeoutDuration.Init(K_META_MOVING_RETRY_TIMEOUT_MS);
    const auto clientId = ClientKey::Intern("delay-release-client");
    const auto remainingClientId = ClientKey::Intern("remaining-reference-client");

    auto delayedShmUnit = std::make_shared<ShmUnit>();
    delayedShmUnit->id = ShmKey::Intern("delay-release-shm");
    const std::weak_ptr<ShmUnit> delayedWeak = delayedShmUnit;
    impl_->memoryRefTable_->AddShmUnit(clientId, delayedShmUnit);
    impl_->memoryRefTable_->AddShmUnit(remainingClientId, delayedShmUnit);
    DS_ASSERT_OK(impl_->DecreaseMemoryRef(clientId, { delayedShmUnit->GetId() }, true));
    DS_ASSERT_OK(impl_->DecreaseMemoryRef(remainingClientId, { delayedShmUnit->GetId() }, false));
    delayedShmUnit.reset();
    EXPECT_FALSE(delayedWeak.expired());

    auto immediateShmUnit = std::make_shared<ShmUnit>();
    immediateShmUnit->id = ShmKey::Intern("immediate-release-shm");
    const std::weak_ptr<ShmUnit> immediateWeak = immediateShmUnit;
    impl_->memoryRefTable_->AddShmUnit(clientId, immediateShmUnit);
    DS_ASSERT_OK(impl_->DecreaseMemoryRef(clientId, { immediateShmUnit->GetId() }, false));
    immediateShmUnit.reset();
    EXPECT_TRUE(immediateWeak.expired());

    EXPECT_TRUE(WaitForCondition(
        [&delayedWeak] { return delayedWeak.expired(); },
        std::chrono::milliseconds(DEFAULT_SHM_DELAY_RELEASE_MS * 10)));
}

TEST_F(WorkerOcServiceImplTest, RemoteGetTryLockMissDoesNotLeaveEmptyEntry)
{
    constexpr size_t kAttemptCount = 2;
    const std::string objectKey = "remote-get-try-lock-missing-key";
    ScopedRequestContext requestContext;
    WorkerWorkerOCServiceImpl remoteService(
        impl_, topologyRuntime_.Engine()->Membership(), []() { return true; },
        []() { return cluster::ControlBackendObservation{}; });

    for (size_t i = 0; i < kAttemptCount; ++i) {
        std::shared_ptr<SafeObjType> safeEntry;
        auto rc = remoteService.GetSafeObjectEntry(objectKey, true, 0, safeEntry);

        ASSERT_EQ(rc.GetCode(), K_NOT_FOUND);
        EXPECT_THAT(rc.GetMsg(), HasSubstr("Object not found"));
        EXPECT_THAT(rc.GetMsg(), Not(HasSubstr("realObject is null")));
        EXPECT_EQ(objectTable_->Contains(objectKey).GetCode(), K_NOT_FOUND);
    }
}

TEST_F(WorkerOcServiceImplTest, MigrationUbAdmissionUsesExistingTcpFallback)
{
    const bool oldTransportFallback = FLAGS_enable_transport_fallback;
    Raii restoreFlag([oldTransportFallback]() { FLAGS_enable_transport_fallback = oldTransportFallback; });
    BINEXPECT_CALL(&datasystem::IsUrmaEnabled, ()).WillRepeatedly(Return(true));
    const HostPort target("127.0.0.1", 18482);
    PeerUbAdmission admission;
    UbOpOutcome failure(target, UbOperationKind::MIGRATION_WRITE, Status(K_URMA_ERROR, "remote ack timeout"));
    failure.cqeStatus = URMA_REMOTE_ACK_TIMEOUT_STATUS;
    admission.ReportOutcome(failure);
    DataMigrator migrator(MigrateType::SCALE_DOWN, metadataRoute_, topologyRuntime_.Engine()->Membership(),
                          *endpointPolicy_, &exitRequested_, localAddress_, objectTable_);
    migrator.SetUbAdmission(&admission);
    FLAGS_enable_transport_fallback = true;
    EXPECT_TRUE(migrator.CheckUbAdmission(target, UbOperationKind::MIGRATION_WRITE).IsOk());

    FLAGS_enable_transport_fallback = false;
    EXPECT_EQ(migrator.CheckUbAdmission(target, UbOperationKind::MIGRATION_WRITE).GetCode(),
              K_URMA_WORKER_UNAVAILABLE);
}

TEST_F(WorkerOcServiceImplTest, MigrationHealthSummaryUsesDedicatedObserver)
{
    DataMigrator migrator(MigrateType::SCALE_DOWN, metadataRoute_, topologyRuntime_.Engine()->Membership(),
                          *endpointPolicy_, &exitRequested_, localAddress_, objectTable_);
    MigrateDataHandler::MigrateResult result;
    result.ubHealthSummary = UbHealthSummary{};
    result.ubHealthSummary->worker = HostPort("127.0.0.1", 18482);
    result.ubHealthSummary->incarnation = "worker-incarnation";
    size_t observations = 0;
    migrator.SetUbHealthSummaryObserver([&](const UbHealthSummary &summary) {
        ++observations;
        EXPECT_EQ(summary.worker, result.ubHealthSummary->worker);
        EXPECT_EQ(summary.incarnation, result.ubHealthSummary->incarnation);
    });

    migrator.ObserveUbHealthSummary(result);
    EXPECT_EQ(observations, 1u);
    result.ubHealthSummary.reset();
    migrator.ObserveUbHealthSummary(result);
    EXPECT_EQ(observations, 1u);

    result.ubHealthSummary = UbHealthSummary{};
    migrator.SetUbHealthSummaryObserver([](const UbHealthSummary &) { throw std::runtime_error("observer failure"); });
    EXPECT_NO_THROW(migrator.ObserveUbHealthSummary(result));
}

TEST_F(WorkerOcServiceImplTest, RemoteGetL2MissDoesNotLeaveEmptyEntry)
{
    const std::string objectKey = "remote-get-l2-missing-key";
    ScopedRequestContext requestContext;
    WorkerWorkerOCServiceImpl remoteService(
        impl_, topologyRuntime_.Engine()->Membership(), []() { return true; },
        []() { return cluster::ControlBackendObservation{}; });
    std::shared_ptr<SafeObjType> safeEntry;

    auto rc = remoteService.GetSafeObjectEntry(objectKey, false, 0, safeEntry);

    ASSERT_EQ(rc.GetCode(), K_NOT_FOUND);
    EXPECT_EQ(objectTable_->Contains(objectKey).GetCode(), K_NOT_FOUND);
}

TEST_F(WorkerOcRemoteGetAdmissionTest, BlockingRemoteGetAdmissionFailureFallsBackToPayloadWithoutUrmaPost)
{
    constexpr uint64_t dataSize = UrmaFallbackTcpLimiter::kMaxSinglePayloadBytes - 1;
    const std::string objectKey = "blocked-remote-get-fallback";
    const HostPort requester("192.0.2.30", 18481);
    AddTransferableObject(objectKey, dataSize);
    SetVerifiedUnavailablePorts(impl_->GetUbAdmission(), requester);
    const bool savedFallback = FLAGS_enable_transport_fallback;
    Raii restoreFallback([savedFallback] { FLAGS_enable_transport_fallback = savedFallback; });
    FLAGS_enable_transport_fallback = true;
    BINEXPECT_CALL(&datasystem::IsUrmaEnabled, ()).WillRepeatedly(Return(true));
    BINEXPECT_CALL(&datasystem::CheckTransportConnectionStable, (_, _, _)).Times(0);
    BINEXPECT_CALL(&datasystem::UrmaWritePayload, (_, _, _, _, _, _, _, _, _, _, _, _, _, _, _)).Times(0);
    WorkerWorkerOCServiceImpl remoteService(
        impl_, topologyRuntime_.Engine()->Membership(), []() { return true; },
        []() { return cluster::ControlBackendObservation{}; });
    auto req = MakeUrmaRemoteGetRequest(objectKey, dataSize, requester);
    auto serverApi = std::make_shared<TestGetObjectRemoteServerApi>(std::move(req));

    auto rc = remoteService.GetObjectRemote(serverApi);

    ASSERT_TRUE(rc.IsOk()) << rc.ToString();
    EXPECT_EQ(serverApi->ReadCount(), 1);
    EXPECT_EQ(serverApi->WriteCount(), 1);
    EXPECT_EQ(serverApi->PayloadSendCount(), 1);
    EXPECT_EQ(serverApi->Response().error().error_code(), K_OK);
    EXPECT_EQ(serverApi->Response().data_source(), DataTransferSource::DATA_IN_PAYLOAD);
    ASSERT_EQ(serverApi->Payload().size(), 1);
    EXPECT_EQ(serverApi->Payload().front().Size(), dataSize);
}

TEST_F(WorkerOcRemoteGetAdmissionTest, BlockingRemoteGetAdmissionFailureRejectsPayloadAtSingleLimit)
{
    constexpr uint64_t dataSize = UrmaFallbackTcpLimiter::kMaxSinglePayloadBytes;
    const std::string objectKey = "blocked-remote-get-large-fallback";
    const HostPort requester("192.0.2.34", 18481);
    AddTransferableObject(objectKey, dataSize);
    SetVerifiedUnavailablePorts(impl_->GetUbAdmission(), requester);
    const bool savedFallback = FLAGS_enable_transport_fallback;
    Raii restoreFallback([savedFallback] { FLAGS_enable_transport_fallback = savedFallback; });
    FLAGS_enable_transport_fallback = true;
    BINEXPECT_CALL(&datasystem::IsUrmaEnabled, ()).WillRepeatedly(Return(true));
    BINEXPECT_CALL(&datasystem::CheckTransportConnectionStable, (_, _, _)).Times(0);
    BINEXPECT_CALL(&datasystem::UrmaWritePayload, (_, _, _, _, _, _, _, _, _, _, _, _, _, _, _)).Times(0);
    WorkerWorkerOCServiceImpl remoteService(
        impl_, topologyRuntime_.Engine()->Membership(), []() { return true; },
        []() { return cluster::ControlBackendObservation{}; });
    auto req = MakeUrmaRemoteGetRequest(objectKey, dataSize, requester);
    auto serverApi = std::make_shared<TestGetObjectRemoteServerApi>(std::move(req));

    auto rc = remoteService.GetObjectRemote(serverApi);

    EXPECT_EQ(rc.GetCode(), K_URMA_WORKER_UNAVAILABLE);
    EXPECT_THAT(rc.GetMsg(), HasSubstr("is not smaller than the limit"));
    EXPECT_EQ(serverApi->ReadCount(), 1);
    EXPECT_EQ(serverApi->WriteCount(), 0);
    EXPECT_EQ(serverApi->PayloadSendCount(), 0);
    EXPECT_TRUE(serverApi->Payload().empty());
}

TEST_F(WorkerOcRemoteGetAdmissionTest, BlockingRemoteGetAdmissionFailureReturnsUnavailableWhenFallbackDisabled)
{
    constexpr uint64_t dataSize = 16;
    const std::string objectKey = "blocked-remote-get-no-fallback";
    const HostPort requester("192.0.2.31", 18481);
    AddTransferableObject(objectKey, dataSize);
    SetVerifiedUnavailablePorts(impl_->GetUbAdmission(), requester);
    const bool savedFallback = FLAGS_enable_transport_fallback;
    Raii restoreFallback([savedFallback] { FLAGS_enable_transport_fallback = savedFallback; });
    FLAGS_enable_transport_fallback = false;
    BINEXPECT_CALL(&datasystem::IsUrmaEnabled, ()).WillRepeatedly(Return(true));
    BINEXPECT_CALL(&datasystem::CheckTransportConnectionStable, (_, _, _)).Times(0);
    BINEXPECT_CALL(&datasystem::UrmaWritePayload, (_, _, _, _, _, _, _, _, _, _, _, _, _, _, _)).Times(0);
    WorkerWorkerOCServiceImpl remoteService(
        impl_, topologyRuntime_.Engine()->Membership(), []() { return true; },
        []() { return cluster::ControlBackendObservation{}; });
    auto req = MakeUrmaRemoteGetRequest(objectKey, dataSize, requester);
    auto serverApi = std::make_shared<TestGetObjectRemoteServerApi>(std::move(req));

    auto rc = remoteService.GetObjectRemote(serverApi);

    EXPECT_EQ(rc.GetCode(), K_URMA_WORKER_UNAVAILABLE);
    EXPECT_EQ(serverApi->ReadCount(), 1);
    EXPECT_EQ(serverApi->WriteCount(), 0);
    EXPECT_EQ(serverApi->PayloadSendCount(), 0);
    EXPECT_TRUE(serverApi->Payload().empty());
}

TEST_F(WorkerOcRemoteGetAdmissionTest, BatchAdmissionPinsRequestToTcpBeforeLaneAndGather)
{
    constexpr uint64_t dataSize = 16;
    constexpr size_t objectCount = object_cache::WORKER_BATCH_GET_PARALLEL_THRESHOLD + 1;
    const HostPort requester("192.0.2.32", 18481);
    SetVerifiedUnavailablePorts(impl_->GetUbAdmission(), requester);
    BatchGetObjectRemoteReqPb req;
    req.set_allow_aggregate_gather(true);
    req.set_aggregate_gather_metadata_size(impl_->GetMetadataSize());
    for (size_t i = 0; i < objectCount; ++i) {
        const auto objectKey = "blocked-batch-remote-get-" + std::to_string(i);
        AddTransferableObject(objectKey, dataSize);
        req.add_requests()->CopyFrom(
            MakeUrmaRemoteGetRequest(objectKey, dataSize, requester,
                                     impl_->GetMetadataSize() + i * dataSize));
    }
    const bool savedFallback = FLAGS_enable_transport_fallback;
    Raii restoreFlags([savedFallback] { FLAGS_enable_transport_fallback = savedFallback; });
    FLAGS_enable_transport_fallback = true;
    BINEXPECT_CALL(&datasystem::IsUrmaEnabled, ()).WillRepeatedly(Return(true));
    BINEXPECT_CALL(&datasystem::AcquireUrmaSendLane, (_, _)).Times(0);
    BINEXPECT_CALL(&datasystem::UrmaWritePayload, (_, _, _, _, _, _, _, _, _, _, _, _, _, _, _)).Times(0);
    BINEXPECT_CALL(&datasystem::UrmaWritePayloadWithLane, (_, _, _, _, _, _, _, _, _, _, _, _, _, _, _, _)).Times(0);
    BINEXPECT_CALL(&datasystem::UrmaGatherWrite, (_, _, _, _, _, _, _)).Times(0);
    BINEXPECT_CALL(&datasystem::UrmaGatherWriteWithLane, (_, _, _, _, _, _, _)).Times(0);
    WorkerWorkerOCServiceImpl remoteService(
        impl_, topologyRuntime_.Engine()->Membership(), []() { return true; },
        []() { return cluster::ControlBackendObservation{}; });
    WorkerWorkerOCServiceImpl::BatchTransportContext batchTransportContext;
    BatchGetObjectRemoteRspPb rsp;
    std::vector<RpcMessage> payload;
    std::vector<WorkerWorkerOCServiceImpl::HitSource> stagedHits;
    ScopedRequestContext requestContext;

    DS_ASSERT_OK(remoteService.PrepareBatchGetObjectRemoteReq(req, batchTransportContext));
    ASSERT_TRUE(batchTransportContext.IsUrmaTcpFallback());
    DS_ASSERT_OK(remoteService.BatchGetObjectRemoteImpl(req, rsp, payload, stagedHits, batchTransportContext));

    ASSERT_EQ(rsp.responses_size(), static_cast<int>(objectCount));
    EXPECT_EQ(payload.size(), objectCount);
    for (const auto &response : rsp.responses()) {
        EXPECT_EQ(response.error().error_code(), K_OK);
        EXPECT_EQ(response.data_source(), DataTransferSource::DATA_IN_PAYLOAD);
    }
}

TEST_F(WorkerOcServiceImplTest, DisabledUrmaRejectsStaleSingleAndMixedBatchReads)
{
    BINEXPECT_CALL(&datasystem::IsUrmaEnabled, ()).WillRepeatedly(Return(false));
    WorkerWorkerOCServiceImpl service(
        impl_, topologyRuntime_.Engine()->Membership(), []() { return true; },
        []() { return cluster::ControlBackendObservation{}; });
    WorkerWorkerOCServiceImpl::BatchTransportContext context;
    auto req = MakeUrmaRemoteGetRequest("stale", 16, HostPort("192.0.2.33", 18481));
    EXPECT_EQ(service.PrepareSingleGetObjectRemoteReq(req, context).GetCode(), K_URMA_NEED_CONNECT);
    BatchGetObjectRemoteReqPb batch;
    batch.add_requests()->set_object_key("tcp");
    DS_ASSERT_OK(service.PrepareBatchGetObjectRemoteReq(batch, context));
    batch.add_requests()->CopyFrom(req);
    EXPECT_EQ(service.PrepareBatchGetObjectRemoteReq(batch, context).GetCode(), K_URMA_NEED_CONNECT);
    EXPECT_FALSE(context.IsUrmaTcpFallback());
}

TEST_F(WorkerOcServiceImplTest, QueryAndGetCollectsAdmissionWaitOnlyWhenSampled)
{
    WorkerQueryAndGetImpl service(nullptr, nullptr, HostPort("127.0.0.1", 0), nullptr);
    std::shared_ptr<ServerUnaryWriterReader<QueryAndGetRspPb, QueryAndGetReqPb>> api;
    bool sampled = true;
    LatencyTraceConfig config{ 1000000000, 1000000000 };
    Status result;
    bool recordWait = true;
    uint64_t waitUs = 11;
    uint16_t dropped = 0;
    std::vector<std::string> accessMessages;
    BINEXPECT_CALL(&AccessRecorderManager::LogPerformance, (_, _, _, _, _, _, _, _))
        .WillRepeatedly(Invoke([&](const std::string &, AccessKeyType, int64_t, int, const std::string &,
                                   const std::string &request, const std::string &, uint64_t) {
            accessMessages.push_back(request);
            return Status::OK();
        }));
    BINEXPECT_CALL(&LogSampler::ShouldRecordAccess, (_)).WillRepeatedly(Invoke([&](AccessRecorderKey) {
        return sampled;
    }));
    BINEXPECT_CALL(&GetServerLatencyTraceConfig, ()).WillRepeatedly(Invoke([&] { return config; }));
    BINEXPECT_CALL(&WorkerQueryAndGetImpl::ReadAndAuthenticate, (_, _)).WillRepeatedly(Return(Status::OK()));
    BINEXPECT_CALL(&WorkerQueryAndGetImpl::ProcessAndDeliver, (_, _)).WillRepeatedly(Invoke([&](const auto &, auto &) {
        EXPECT_EQ(Trace::Instance().GetLatencyTickCount() > 0, sampled && config.LatencyTraceEnabled());
        if (recordWait && Trace::Instance().GetLatencyTickCount() > 0) {
            Trace::Instance().AddDownstreamPhase(LatencySummaryPhase::URMA_WR_TOKEN_WAIT, waitUs);
            Trace::Instance().AddDownstreamPhase(LatencySummaryPhase::URMA_WR_TOKEN_WAIT, waitUs);
            Trace::Instance().AddDownstreamPhaseDroppedCount(dropped);
        }
        return result;
    }));
    // Fast sampled requests use the existing access log; completion diagnostics keep the slow threshold.
    for (int scenario = 0; scenario < 7; ++scenario) {
        ScopedRequestContext context("query-wr-observe-" + std::to_string(scenario));
        sampled = scenario != 3;
        config = scenario == 4 ? LatencyTraceConfig{} : LatencyTraceConfig{ 1000000000, 1000000000 };
        recordWait = scenario != 2;
        waitUs = scenario == 5 ? 0 : 11;
        dropped = scenario == 6 ? 2 : 0;
        result = scenario == 1 ? Status(K_URMA_TRY_AGAIN, "admission rejected") : Status::OK();
        accessMessages.clear();
        EXPECT_EQ(service.QueryAndGet(api).GetCode(), result.GetCode());
        EXPECT_EQ(accessMessages.size(), sampled ? 1u : 0u);
        const auto &phases = Trace::Instance().GetDownstreamPhases();
        if (sampled && config.LatencyTraceEnabled() && recordWait) {
            ASSERT_EQ(phases.count, 1u);
            EXPECT_EQ(phases.entries[0].durationUs, waitUs * 2);
            ASSERT_EQ(accessMessages.size(), 1u);
            EXPECT_NE(accessMessages[0].find("urma.wr_token_wait:" + std::to_string(waitUs * 2)), std::string::npos);
            if (dropped != 0) {
                EXPECT_NE(accessMessages[0].find("phase_dropped:2"), std::string::npos);
            }
        } else {
            EXPECT_EQ(phases.count, 0u);
            if (!accessMessages.empty()) {
                EXPECT_EQ(accessMessages[0].find("latencySummary:"), std::string::npos);
            }
        }
        if (scenario == 2 || scenario == 3 || scenario == 5 || scenario == 6) {
            config = { 1, 1 };
            service.LogCompletion(WorkerQueryAndGetImpl::RequestState{}, result, 2);
        }
    }
}

TEST_F(WorkerOcServiceImplTest, ParallelBatchDoesNotRunTbbTasksOnMigratableBthread)
{
    WorkerWorkerOCServiceImpl remoteService(
        impl_, topologyRuntime_.Engine()->Membership(), []() { return true; },
        []() { return cluster::ControlBackendObservation{}; });
    BINEXPECT_CALL(&WorkerWorkerOCServiceImpl::PrepareAggregateMemory, (_, _)).WillRepeatedly(Return(Status::OK()));
    BINEXPECT_CALL(&WorkerWorkerOCServiceImpl::GatherWrite, (_, _, _, _, _, _)).WillRepeatedly(Return(Status::OK()));
    std::atomic<size_t> bthreadCalls{ 0 };
    std::atomic<size_t> changedDeadline{ 0 };
    std::chrono::steady_clock::time_point parentDeadline;
    std::atomic<size_t> calls{ 0 };
    BINEXPECT_CALL(&WorkerWorkerOCServiceImpl::GetObjectRemoteBatchWrite, (_, _, _, _, _))
        .WillRepeatedly(Invoke([&](uint32_t, const GetObjectRemoteReqPb &,
                                   std::vector<WorkerWorkerOCServiceImpl::ParallelRes> &,
                                   std::shared_ptr<WorkerWorkerOCServiceImpl::AggregateMemory>,
                                   WorkerWorkerOCServiceImpl::BatchTransportContext *) {
            ++calls;
            bthreadCalls += bthread_self() != 0;
            changedDeadline += ApiDeadline::Instance().GetDeadline() != parentDeadline;
            return Status::OK();
        }));
    for (int i = 0; i < 2; ++i) {
        BatchGetObjectRemoteReqPb req;
        for (size_t j = 0; j < 64; ++j) {
            req.add_requests();
        }
        std::vector<WorkerWorkerOCServiceImpl::ParallelRes> results;
        WorkerWorkerOCServiceImpl::BatchTransportContext transport;
        Status status;
        bthread_t task;
        ASSERT_EQ(StartBackgroundTask(&task,
                                      [&] {
                                          ScopedRequestContext context("parallel-bthread");
                                          ApiDeadline::Instance().InitUs(1000000);
                                          parentDeadline = ApiDeadline::Instance().GetDeadline();
                                          status = remoteService.ParallelBatchGetObject(req, results, transport);
                                      }),
                  0);
        ASSERT_EQ(bthread_join(task, nullptr), 0);
        DS_ASSERT_OK(status);
    }
    EXPECT_EQ(calls.load(), 128u);
    EXPECT_EQ(bthreadCalls.load(), 0u);
    EXPECT_EQ(changedDeadline.load(), 0u);
    BINEXPECT_CALL(&WorkerWorkerOCServiceImpl::GatherWrite, (_, _, _, _, _, _))
        .WillRepeatedly(Throw(std::runtime_error("parallel task failed")));
    BatchGetObjectRemoteReqPb req;
    req.add_requests();
    std::vector<WorkerWorkerOCServiceImpl::ParallelRes> results;
    WorkerWorkerOCServiceImpl::BatchTransportContext transport;
    EXPECT_THROW(remoteService.ParallelBatchGetObject(req, results, transport), std::runtime_error);
}

#ifdef USE_URMA
TEST_F(WorkerOcServiceImplTest, ParallelBatchAdmissionInheritsExpiredParentDeadline)
{
    WorkerWorkerOCServiceImpl remoteService(
        impl_, topologyRuntime_.Engine()->Membership(), []() { return true; },
        []() { return cluster::ControlBackendObservation{}; });
    ScopedRequestContext parent("parallel-wr-deadline");
    auto *parentContext = GetRequestContext();
    ApiDeadline::Instance().InitUs(-1);
    Trace::Instance().AddLatencyTick(LatencyTickKey::DATA_REMOTEGET_START);
    Trace::Instance().AddDownstreamPhase(LatencySummaryPhase::URMA_WR_TOKEN_WAIT, 7);
    const auto caller = std::this_thread::get_id();

    std::atomic<size_t> externalCalls{ 0 };
    std::atomic<size_t> wrongDeadline{ 0 };
    std::atomic<size_t> sharedParent{ 0 };
    WrTokenBucket bucket(1);
    WrToken held;
    uint64_t waited = 0;
    ASSERT_TRUE(bucket.Acquire(1, 0, std::chrono::steady_clock::now() + std::chrono::seconds(1), held, waited).IsOk());
    BINEXPECT_CALL(&WorkerWorkerOCServiceImpl::PrepareAggregateMemory, (_, _)).WillRepeatedly(Return(Status::OK()));
    BINEXPECT_CALL(&WorkerWorkerOCServiceImpl::GatherWrite, (_, _, _, _, _, _)).WillRepeatedly(Return(Status::OK()));
    BINEXPECT_CALL(&WorkerWorkerOCServiceImpl::GetObjectRemoteBatchWrite, (_, _, _, _, _))
        .WillRepeatedly(Invoke([&](uint32_t, const GetObjectRemoteReqPb &,
                                   std::vector<WorkerWorkerOCServiceImpl::ParallelRes> &,
                                   std::shared_ptr<WorkerWorkerOCServiceImpl::AggregateMemory>,
                                   WorkerWorkerOCServiceImpl::BatchTransportContext *) {
            if (std::this_thread::get_id() != caller) {
                ++externalCalls;
            }
            sharedParent += GetRequestContext() == parentContext;
            Trace::Instance().AddDownstreamPhase(LatencySummaryPhase::URMA_WR_TOKEN_WAIT, 1);
            WrToken token;
            uint64_t waitUs = 0;
            const auto deadline =
                std::chrono::steady_clock::now() + std::chrono::microseconds(ApiDeadline::Instance().ApiRemainingUs());
            wrongDeadline += bucket.Acquire(1, 0, deadline, token, waitUs).GetCode() != K_RPC_DEADLINE_EXCEEDED;
            return Status::OK();
        }));
    BatchGetObjectRemoteReqPb req;
    constexpr size_t requestCount = 64;
    for (size_t i = 0; i < requestCount; ++i) {
        req.add_requests();
    }
    std::vector<WorkerWorkerOCServiceImpl::ParallelRes> results;
    WorkerWorkerOCServiceImpl::BatchTransportContext transport;
    DS_ASSERT_OK(remoteService.ParallelBatchGetObject(req, results, transport));
    EXPECT_EQ(externalCalls.load(), requestCount);
    EXPECT_EQ(wrongDeadline.load(), 0u);
    EXPECT_EQ(sharedParent.load(), 0u);
    EXPECT_EQ(GetRequestContext(), parentContext);
    EXPECT_LE(ApiDeadline::Instance().ApiRemainingUs(), 0);
    EXPECT_EQ(bucket.Outstanding(), 1u);
    const auto &phases = Trace::Instance().GetDownstreamPhases();
    ASSERT_EQ(phases.count, 1u);
    EXPECT_EQ(phases.entries[0].durationUs, requestCount + 7);
}
#endif

TEST_F(WorkerOcServiceImplTest, BatchAdmissionFailsBeforeLaneWhenFallbackDisabled)
{
    const HostPort requester("192.0.2.33", 18481);
    SetVerifiedUnavailablePorts(impl_->GetUbAdmission(), requester);
    BatchGetObjectRemoteReqPb req;
    req.add_requests()->CopyFrom(MakeUrmaRemoteGetRequest("blocked-batch-no-fallback", 16, requester));
    const bool savedFallback = FLAGS_enable_transport_fallback;
    Raii restoreFallback([savedFallback] { FLAGS_enable_transport_fallback = savedFallback; });
    FLAGS_enable_transport_fallback = false;
    BINEXPECT_CALL(&datasystem::IsUrmaEnabled, ()).WillRepeatedly(Return(true));
    BINEXPECT_CALL(&datasystem::AcquireUrmaSendLane, (_, _)).Times(0);
    WorkerWorkerOCServiceImpl remoteService(
        impl_, topologyRuntime_.Engine()->Membership(), []() { return true; },
        []() { return cluster::ControlBackendObservation{}; });
    WorkerWorkerOCServiceImpl::BatchTransportContext batchTransportContext;

    auto rc = remoteService.PrepareBatchGetObjectRemoteReq(req, batchTransportContext);

    EXPECT_EQ(rc.GetCode(), K_URMA_WORKER_UNAVAILABLE);
}

namespace {
// CacheHitInfo is a process-wide counter; tests only reason about deltas against a snapshot.
std::string ExpectedHitInfoWithMemDelta(const std::string &before, long delta)
{
    const auto slash = before.find('/');
    return std::to_string(std::stol(before.substr(0, slash)) + delta) + before.substr(slash);
}

// Changes one field of the formatted hit info string: 0 mem, 1 disk, 2 l2, 3 remote, 4 miss.
std::string ExpectedHitInfoWithDelta(const std::string &before, size_t field, long delta)
{
    std::vector<std::string> fields;
    size_t start = 0;
    while (true) {
        const auto pos = before.find('/', start);
        fields.push_back(before.substr(start, pos == std::string::npos ? std::string::npos : pos - start));
        if (pos == std::string::npos) {
            break;
        }
        start = pos + 1;
    }
    fields.at(field) = std::to_string(std::stol(fields.at(field)) + delta);
    std::string out;
    for (size_t i = 0; i < fields.size(); ++i) {
        if (i != 0) {
            out += '/';
        }
        out += fields[i];
    }
    return out;
}
}  // namespace

TEST_F(WorkerOcServiceImplTest, BatchRemoteGetDiscardsFailedSpillPayload)
{
    BatchGetObjectRemoteReqPb req;
    for (const std::string key : { "bad", "one", "two" }) {
        AddObject(key, 1, key.size());
        std::shared_ptr<SafeObjType> entry;
        DS_ASSERT_OK(objectTable_->Get(key, entry));
        DS_ASSERT_OK(entry->WLock());
        (*entry)->stateInfo.SetSpillState(true);
        entry->WUnlock();
        auto *subReq = req.add_requests();
        subReq->set_object_key(key);
        subReq->set_data_size(key.size());
        subReq->set_read_size(key.size());
        subReq->set_try_lock(true);
    }
    using GetMessages = Status (WorkerOcSpill::*)(const std::string &, std::vector<RpcMessage> &, size_t, size_t);
    auto getSpillMessages = static_cast<GetMessages>(&WorkerOcSpill::Get);
    BINEXPECT_CALL(getSpillMessages, (_, _, _, _))
        .WillRepeatedly([](const std::string &key, std::vector<RpcMessage> &messages, size_t, size_t) {
            RETURN_IF_NOT_OK(messages.emplace_back().CopyString(key));
            return key == "bad" ? Status(K_IO_ERROR, "injected spill read error") : Status::OK();
        });
    WorkerWorkerOCServiceImpl remoteService(
        impl_, topologyRuntime_.Engine()->Membership(), []() { return true; },
        []() { return cluster::ControlBackendObservation{}; });
    const bool savedFallback = FLAGS_enable_transport_fallback;
    Raii restore([savedFallback] { FLAGS_enable_transport_fallback = savedFallback; });
    ScopedRequestContext requestContext;
    for (bool fallback : { false, true }) {
        SCOPED_TRACE(fallback);
        FLAGS_enable_transport_fallback = fallback;
        auto serverApi = std::make_shared<TestBatchGetObjectRemoteServerApi>(req);
        DS_ASSERT_OK(remoteService.BatchGetObjectRemote(serverApi));
        const auto &rsp = serverApi->Response();
        ASSERT_EQ(rsp.responses_size(), 3);
        EXPECT_EQ(rsp.responses(0).error().error_code(), K_IO_ERROR);
        EXPECT_THAT(rsp.responses(0).error().error_msg(), HasSubstr("injected spill read error"));
        EXPECT_EQ(rsp.responses(1).error().error_code(), K_OK);
        EXPECT_EQ(rsp.responses(2).error().error_code(), K_OK);
        const auto &payload = serverApi->Payload();
        ASSERT_EQ(payload.size(), 2u);
        EXPECT_EQ(std::string(static_cast<const char *>(payload[0].Data()), payload[0].Size()), "one");
        EXPECT_EQ(std::string(static_cast<const char *>(payload[1].Data()), payload[1].Size()), "two");
    }
}

TEST(ObjectAppendStateTest, CompactedAppendResumesAtLogicalEndAndRetainsQuota)
{
    constexpr uint64_t published = 6;
    constexpr uint64_t limit = 8;
    std::atomic<uint64_t> length{ 0 };
    ObjectAppendState state(length);
    DS_ASSERT_OK(state.RestoreCompacted(published, limit));
    EXPECT_EQ(state.Tail(), published);
    EXPECT_FALSE(state.HasReservations());
    EXPECT_EQ(length.load(), published);
    uint64_t offset = 0;
    const auto deadline = std::chrono::steady_clock::now() + std::chrono::seconds(1);
    DS_ASSERT_OK(state.Reserve(limit - published, deadline, limit, offset));
    EXPECT_EQ(offset, published);
    EXPECT_FALSE(state.HasQuotaFor(1));
    state.FinishReservation(offset);
    EXPECT_TRUE(state.CanEvict());
    DS_ASSERT_OK(state.Freeze());
    EXPECT_FALSE(state.CanEvict());
    EXPECT_EQ(state.Reserve(1, deadline, limit, offset).GetCode(), K_TRY_AGAIN);
}

TEST_F(WorkerOcServiceImplWithAllocatorTest, AppendSizeReusesMatchingDirectoryVersionWithoutActivation)
{
    ScopedRequestContext ctx;
    GetRequestContext()->reqTimeoutDuration.Init(K_META_MOVING_RETRY_TIMEOUT_MS);
    const std::string key = "append-staged-size";
    constexpr uint64_t size = 6;
    std::shared_ptr<SafeObjType> entry;
    ASSERT_NO_FATAL_FAILURE(AddStagedAppend(key, size, entry));
    placement_.SetOwner(key, localAddress_);
    auto api = std::make_shared<FakeWorkerMasterOCApi>(localAddress_);
    api->SetPureQueryMetaStatus(Status(K_RPC_UNAVAILABLE, "owner unavailable"));
    auto manager = std::make_shared<FakeWorkerMasterApiManager>(localAddress_, metadataRoute_);
    manager->SetApi(api);
    auto param = MakeCrudParam(manager);
    WorkerOcServiceAppendImpl append(param, localAddress_);
    master::QueryMetaInfoPb result;
    auto *meta = result.mutable_meta();
    meta->set_object_key(key);
    meta->set_is_append(true);
    meta->set_primary_address(localAddress_.ToString());
    meta->set_version(1);
    meta->set_data_size(2);
    std::unordered_map<std::string, uint64_t> sizes;
    EXPECT_THAT(append.CollectLocalSizes({ key }, sizes), ElementsAre(key));
    DS_ASSERT_OK(append.QuerySizes({ result }, sizes));
    EXPECT_EQ(sizes.at(key), size);
    EXPECT_EQ(api->PureQueryMetaCallCount(), 0);
    WorkerOcServiceAppendImpl::LocalRead read;
    DS_ASSERT_OK(entry->TryRLock());
    EXPECT_TRUE((*entry)->stateInfo.IsMigrationUnconfirmed());
    EXPECT_FALSE((*entry)->stateInfo.IsPrimaryCopy());
    EXPECT_EQ(append.ReadLocalAppendLocked(key, *entry, read).GetCode(), K_NO_AVAILABLE_WORKER);
    entry->RUnlock();
    EXPECT_EQ(append.ReadLocalSize(key, read).GetCode(), K_RPC_UNAVAILABLE);
    EXPECT_EQ(api->PureQueryMetaCallCount(), 1);

    meta->set_version(2);
    EXPECT_EQ(append.QuerySizes({ result }, sizes).GetCode(), K_NO_AVAILABLE_WORKER);
    EXPECT_TRUE(sizes.empty());
    meta->set_version(1);
    DS_ASSERT_OK(entry->TryWLock());
    (*entry)->stateInfo.SetIncompleted(true);
    entry->WUnlock();
    EXPECT_EQ(append.QuerySizes({ result }, sizes).GetCode(), K_NO_AVAILABLE_WORKER);
    DS_ASSERT_OK(entry->TryWLock());
    (*entry)->stateInfo.SetIncompleted(false);
    (*entry)->stateInfo.SetNeedToDelete(true);
    entry->WUnlock();
    EXPECT_EQ(append.QuerySizes({ result }, sizes).GetCode(), K_NO_AVAILABLE_WORKER);
    EXPECT_EQ(api->PureQueryMetaCallCount(), 1);
}

TEST_F(WorkerOcServiceImplWithAllocatorTest, AppendReadRechecksDeadlineAfterUnlockingForResolution)
{
    ScopedRequestContext ctx;
    DS_ASSERT_OK(evictionManager_->Init(globalRefTable_));
    const std::string key = "append-staged-deadline";
    std::shared_ptr<SafeObjType> entry;
    ASSERT_NO_FATAL_FAILURE(AddStagedAppend(key, 6, entry));
    BINEXPECT_CALL(&WorkerOcServiceAppendImpl::ResolveStaged, (_, _, false))
        .Times(3)
        .WillRepeatedly(Invoke([](const std::string &, SafeObjType &object, bool) {
            RETURN_IF_NOT_OK(object.TryWLock());
            object.WUnlock();
            GetRequestContext()->reqTimeoutDuration.InitUs(0);
            return Status::OK();
        }));
    GetRequestContext()->reqTimeoutDuration.Init(K_META_MOVING_RETRY_TIMEOUT_MS);
    WorkerOcServiceAppendImpl::LocalRead read;
    EXPECT_EQ(impl_->appendProc_->ReadLocalSize(key, read).GetCode(), K_RPC_DEADLINE_EXCEEDED);
    GetRequestContext()->reqTimeoutDuration.Init(K_META_MOVING_RETRY_TIMEOUT_MS);
    WorkerWorkerOCServiceImpl remoteService(
        impl_, topologyRuntime_.Engine()->Membership(), [] { return true; },
        [] { return cluster::ControlBackendObservation{}; });
    GetObjectRemoteReqPb req;
    req.set_object_key(key);
    GetObjectRemoteRspPb rsp;
    std::vector<RpcMessage> payload;
    DS_ASSERT_OK(entry->TryRLock());
    const auto rc = remoteService.ReadAppendObject(req, rsp, payload, nullptr, *entry, true);
    EXPECT_EQ(rc.GetCode(), K_RPC_DEADLINE_EXCEEDED);
    GetRequestContext()->reqTimeoutDuration.Init(K_META_MOVING_RETRY_TIMEOUT_MS);
    GetObjInfo info;
    EXPECT_EQ(impl_->getProc_->TryAcquireLocalObject(key, info.params).GetCode(), K_RPC_DEADLINE_EXCEEDED);
    DS_ASSERT_OK(entry->TryWLock());
    entry->WUnlock();

    RELEASE_STUBS
    GetRequestContext()->reqTimeoutDuration.Init(K_META_MOVING_RETRY_TIMEOUT_MS);
    ObjectMetaPb meta;
    meta.set_is_append(true);
    meta.set_primary_address(localAddress_.ToString());
    meta.set_version(1);
    BINEXPECT_CALL(&WorkerOcServiceAppendImpl::QueryDirectory, (key, _, _))
        .WillOnce(DoAll(SetArgReferee<1>(meta), Return(Status::OK())));
    BINEXPECT_CALL(&GetRequest::IsRoutedShmGet, (key)).WillOnce(Return(true));
    GetRequest request(AccessRecorderKey::DS_POSIX_GET);
    std::set<ReadKey> misses;
    DS_ASSERT_OK(impl_->getProc_->PreProcessGetObject(ReadKey(key), info, misses, false, &request));
    EXPECT_TRUE(misses.empty());
    ASSERT_TRUE(info.params && info.params->dataSize == 6);
    EXPECT_TRUE(info.params->objectState.IsPrimaryCopy());
    EXPECT_FALSE(info.params->objectState.IsMigrationUnconfirmed());
}

TEST_F(WorkerOcServiceImplWithAllocatorTest, AppendTcpPayloadRetainsSingleFragmentAtPhysicalOffset)
{
    constexpr uint64_t headerSize = 8;
    constexpr uint64_t fragmentOffset = 12;
    const std::string value("A\0B", 3);
    GetObjEntryParams snapshot{};
    snapshot.metaSize = headerSize;
    snapshot.dataSize = value.size();
    snapshot.shmUnit = std::make_shared<ShmUnit>();
    DS_ASSERT_OK(snapshot.shmUnit->AllocateMemory("", headerSize + fragmentOffset + value.size(), false));
    auto *fragment = static_cast<uint8_t *>(snapshot.shmUnit->GetPointer()) + headerSize + fragmentOffset;
    std::copy(value.begin(), value.end(), fragment);
    auto &record = snapshot.appendRecords.emplace_back();
    record.set_offset(fragmentOffset);
    record.set_data_size(value.size());

    const std::weak_ptr<ShmUnit> block = snapshot.shmUnit;
    RpcMessage payload;
    DS_ASSERT_OK(WorkerOcServiceAppendImpl::BuildTcpPayload(snapshot, payload));
    EXPECT_EQ(payload.Data(), fragment);
    snapshot.shmUnit.reset();
    ASSERT_FALSE(block.expired());
    EXPECT_EQ(payload.ToString(), value);
    payload.Clear();
    EXPECT_TRUE(block.expired());
}

namespace {
GetObjEntryParams MakeAppendUbSnapshot(const std::string &value, uint64_t headerSize)
{
    GetObjEntryParams snapshot{};
    snapshot.metaSize = headerSize;
    snapshot.dataSize = value.size();
    snapshot.shmUnit = std::make_shared<ShmUnit>();
    const auto allocRc = snapshot.shmUnit->AllocateMemory("", headerSize + value.size(), false);
    if (allocRc.IsError()) {
        ADD_FAILURE() << "AllocateMemory failed: " << allocRc.ToString();
        return snapshot;
    }
    auto *fragment = static_cast<uint8_t *>(snapshot.shmUnit->GetPointer()) + headerSize;
    std::copy(value.begin(), value.end(), fragment);
    auto &record = snapshot.appendRecords.emplace_back();
    record.set_offset(0);
    record.set_data_size(value.size());
    return snapshot;
}

UrmaRemoteAddrPb MakeAppendUbRemote()
{
    UrmaRemoteAddrPb remote;
    remote.set_seg_va(0x1000);
    remote.set_seg_data_offset(0);
    remote.mutable_request_address()->set_host("192.0.2.43");
    remote.mutable_request_address()->set_port(18481);
    return remote;
}
}  // namespace

TEST_F(WorkerOcServiceImplWithAllocatorTest, AppendUbSingleWriteForwardsBufferOwner)
{
    constexpr uint64_t headerSize = 8;
    const std::string value("A\0B", 3);
    auto snapshot = MakeAppendUbSnapshot(value, headerSize);
    const auto remote = MakeAppendUbRemote();

    std::shared_ptr<void> capturedOwner;
    BINEXPECT_CALL(&datasystem::IsUrmaEnabled, ()).WillRepeatedly(Return(true));
    BINEXPECT_CALL(&datasystem::UrmaGatherWrite, (_, _, _, _, _, _, _))
        .WillRepeatedly(Return(Status(K_OUT_OF_RANGE, "gather unavailable")));
    BINEXPECT_CALL(&datasystem::UrmaWritePayload, (_, _, _, _, _, _, _, _, _, _, _, _, _, _, _))
        .WillRepeatedly(testing::Invoke(
            [&capturedOwner](const UrmaRemoteAddrPb &, const uint64_t &, const uint64_t &, const uint64_t &,
                             const uint64_t &, const uint64_t &, const uint64_t &, uint8_t, uint8_t, bool,
                             std::vector<uint64_t> &, std::shared_ptr<EventWaiter>, UrmaWriteFailure *,
                             std::optional<UrmaLateCompletionContext>, std::shared_ptr<void> owner) {
                capturedOwner = owner;
                return Status(K_URMA_ERROR, "injected post failure");
            }));

    uint64_t bytesWritten = 0;
    UrmaWriteFailure failure;
    const auto rc = WorkerOcServiceAppendImpl::WriteToUb(snapshot, remote, value.size(), bytesWritten, &failure,
                                                         std::nullopt, nullptr);
    EXPECT_EQ(rc.GetCode(), K_URMA_ERROR);
    EXPECT_EQ(bytesWritten, 0u);
    ASSERT_NE(capturedOwner, nullptr);
    EXPECT_EQ(std::static_pointer_cast<ShmUnit>(capturedOwner), snapshot.shmUnit);
}

TEST_F(WorkerOcServiceImplWithAllocatorTest, AppendUbGatherWriteForwardsBufferOwner)
{
    constexpr uint64_t headerSize = 8;
    const std::string value("A\0B", 3);
    auto snapshot = MakeAppendUbSnapshot(value, headerSize);
    const auto remote = MakeAppendUbRemote();

    std::shared_ptr<void> capturedOwner;
    BINEXPECT_CALL(&datasystem::IsUrmaEnabled, ()).WillRepeatedly(Return(true));
    BINEXPECT_CALL(&datasystem::UrmaGatherWrite, (_, _, _, _, _, _, _))
        .WillOnce(testing::Invoke(
            [&capturedOwner](const RemoteSegInfo &, const std::vector<LocalSgeInfo> &, bool,
                             std::vector<uint64_t> &, std::optional<UrmaLateCompletionContext>,
                             const UrmaRemoteAddrPb *, std::shared_ptr<void> owner) {
                capturedOwner = owner;
                return Status(K_URMA_ERROR, "injected gather failure");
            }));

    uint64_t bytesWritten = 0;
    UrmaWriteFailure failure;
    const auto rc = WorkerOcServiceAppendImpl::WriteToUb(snapshot, remote, value.size(), bytesWritten, &failure,
                                                         std::nullopt, nullptr);
    EXPECT_EQ(rc.GetCode(), K_URMA_ERROR);
    EXPECT_EQ(bytesWritten, 0u);
    ASSERT_NE(capturedOwner, nullptr);
    EXPECT_EQ(std::static_pointer_cast<ShmUnit>(capturedOwner), snapshot.shmUnit);
}

TEST_F(WorkerOcServiceImplWithAllocatorTest, BatchRemoteGetHitCommitsOnceAfterDelivery)
{
    constexpr uint64_t dataSize = 16;
    AddTransferableObject("hit-batch-delivered-0", dataSize);
    AddTransferableObject("hit-batch-delivered-1", dataSize);
    BatchGetObjectRemoteReqPb req;
    for (int i = 0; i < 2; ++i) {
        auto *subReq = req.add_requests();
        subReq->set_object_key("hit-batch-delivered-" + std::to_string(i));
        subReq->set_data_size(dataSize);
        subReq->set_read_size(dataSize);
        subReq->set_try_lock(true);
    }
    WorkerWorkerOCServiceImpl remoteService(
        impl_, topologyRuntime_.Engine()->Membership(), []() { return true; },
        []() { return cluster::ControlBackendObservation{}; });
    auto serverApi = std::make_shared<TestBatchGetObjectRemoteServerApi>(std::move(req));
    ScopedRequestContext requestContext;
    const std::string hitBefore = CacheHitInfo::Instance().GetHitInfo();

    const auto rc = remoteService.BatchGetObjectRemote(serverApi);

    DS_ASSERT_OK(rc);
    EXPECT_EQ(serverApi->ReadCount(), 1);
    EXPECT_EQ(serverApi->WriteCount(), 1);
    EXPECT_EQ(serverApi->PayloadSendCount(), 1);
    ASSERT_EQ(serverApi->Response().responses_size(), 2);
    for (const auto &response : serverApi->Response().responses()) {
        EXPECT_EQ(response.error().error_code(), K_OK);
        EXPECT_EQ(response.data_source(), DataTransferSource::DATA_IN_PAYLOAD);
    }
    EXPECT_EQ(CacheHitInfo::Instance().GetHitInfo(), ExpectedHitInfoWithMemDelta(hitBefore, 2));
}

TEST_F(WorkerOcServiceImplWithAllocatorTest, BatchRemoteGetHitDiscardedWhenDeliveryFails)
{
    constexpr uint64_t dataSize = 16;
    AddTransferableObject("hit-batch-write-fails", dataSize);
    BatchGetObjectRemoteReqPb req;
    auto *subReq = req.add_requests();
    subReq->set_object_key("hit-batch-write-fails");
    subReq->set_data_size(dataSize);
    subReq->set_read_size(dataSize);
    subReq->set_try_lock(true);
    WorkerWorkerOCServiceImpl remoteService(
        impl_, topologyRuntime_.Engine()->Membership(), []() { return true; },
        []() { return cluster::ControlBackendObservation{}; });
    auto serverApi = std::make_shared<TestBatchGetObjectRemoteServerApi>(std::move(req));
    serverApi->SetWriteStatus(Status(K_RUNTIME_ERROR, "injected write failure"));
    ScopedRequestContext requestContext;
    const std::string hitBefore = CacheHitInfo::Instance().GetHitInfo();

    const auto rc = remoteService.BatchGetObjectRemote(serverApi);

    EXPECT_EQ(rc.GetCode(), K_RUNTIME_ERROR);
    EXPECT_EQ(serverApi->WriteCount(), 1);
    EXPECT_EQ(serverApi->PayloadSendCount(), 0);
    EXPECT_EQ(CacheHitInfo::Instance().GetHitInfo(), hitBefore);
}

TEST_F(WorkerOcServiceImplWithAllocatorTest, SingleRemoteGetHitDiscardedWhenDeliveryFails)
{
    constexpr uint64_t dataSize = 16;
    AddTransferableObject("hit-single-write-fails", dataSize);
    GetObjectRemoteReqPb req;
    req.set_object_key("hit-single-write-fails");
    req.set_data_size(dataSize);
    req.set_read_size(dataSize);
    req.set_try_lock(true);
    WorkerWorkerOCServiceImpl remoteService(
        impl_, topologyRuntime_.Engine()->Membership(), []() { return true; },
        []() { return cluster::ControlBackendObservation{}; });
    auto serverApi = std::make_shared<TestGetObjectRemoteServerApi>(std::move(req));
    serverApi->SetWriteStatus(Status(K_RUNTIME_ERROR, "injected write failure"));
    ScopedRequestContext requestContext;
    const std::string hitBefore = CacheHitInfo::Instance().GetHitInfo();

    const auto rc = remoteService.GetObjectRemote(serverApi);

    EXPECT_EQ(rc.GetCode(), K_RUNTIME_ERROR);
    EXPECT_EQ(serverApi->WriteCount(), 1);
    EXPECT_EQ(serverApi->PayloadSendCount(), 0);
    EXPECT_EQ(CacheHitInfo::Instance().GetHitInfo(), hitBefore);
}

TEST_F(WorkerOcServiceImplWithAllocatorTest, BatchUrmaWaitFailureWithFallbackDisabledDoesNotCount)
{
    constexpr uint64_t dataSize = 16;
    const HostPort requester("192.0.2.41", 18481);
    const std::string objectKey = "hit-batch-urma-wait-failure";
    AddTransferableObject(objectKey, dataSize);
    const bool savedFallback = FLAGS_enable_transport_fallback;
    Raii restoreFallback([savedFallback] { FLAGS_enable_transport_fallback = savedFallback; });
    FLAGS_enable_transport_fallback = false;
    BINEXPECT_CALL(&datasystem::IsUrmaEnabled, ()).WillRepeatedly(Return(true));
    BINEXPECT_CALL(&datasystem::CheckTransportConnectionStable, (_, _, _)).WillRepeatedly(Return(Status::OK()));
    BINEXPECT_CALL(&datasystem::AcquireUrmaSendLane, (_, _)).WillRepeatedly(testing::Invoke(
        [](const UrmaRemoteAddrPb &, std::shared_ptr<UrmaSendLaneLease> &laneLease) {
            laneLease = nullptr;
            return Status::OK();
        }));
    BINEXPECT_CALL(&datasystem::UrmaWritePayload, (_, _, _, _, _, _, _, _, _, _, _, _, _, _, _))
        .WillRepeatedly(testing::Invoke(
            [](const UrmaRemoteAddrPb &, const uint64_t &, const uint64_t &, const uint64_t &, const uint64_t &,
               const uint64_t &, const uint64_t &, uint8_t, uint8_t, bool, std::vector<uint64_t> &eventKeys,
               std::shared_ptr<EventWaiter>, UrmaWriteFailure *, std::optional<UrmaLateCompletionContext>,
               std::shared_ptr<void>) {
                eventKeys.push_back(0x1234);
                return Status::OK();
            }));
    BINEXPECT_CALL(&datasystem::WaitFastTransportEventWithFailure, (_, _, _, _)).WillRepeatedly(testing::Invoke(
        [](std::vector<uint64_t> &, const std::function<int64_t(void)> &,
           const std::function<Status(Status &)> &errorHandler, UrmaWriteFailure *) {
            Status waitRc(K_URMA_WAIT_TIMEOUT, "injected wait failure");
            return errorHandler(waitRc);
        }));
    BatchGetObjectRemoteReqPb req;
    req.add_requests()->CopyFrom(MakeUrmaRemoteGetRequest(objectKey, dataSize, requester));
    req.mutable_requests(0)->set_try_lock(true);
    WorkerWorkerOCServiceImpl remoteService(
        impl_, topologyRuntime_.Engine()->Membership(), []() { return true; },
        []() { return cluster::ControlBackendObservation{}; });
    auto serverApi = std::make_shared<TestBatchGetObjectRemoteServerApi>(std::move(req));
    ScopedRequestContext requestContext;
    const std::string hitBefore = CacheHitInfo::Instance().GetHitInfo();

    const auto rc = remoteService.BatchGetObjectRemote(serverApi);

    DS_ASSERT_OK(rc);
    EXPECT_EQ(serverApi->WriteCount(), 1);
    ASSERT_EQ(serverApi->Response().responses_size(), 1);
    EXPECT_TRUE(serverApi->Response().responses(0).has_error());
    EXPECT_EQ(CacheHitInfo::Instance().GetHitInfo(), hitBefore);
}

TEST_F(WorkerOcServiceImplWithAllocatorTest, BatchUrmaFallbackToTcpCountsOnce)
{
    constexpr uint64_t dataSize = 16;
    const HostPort requester("192.0.2.42", 18481);
    const std::string objectKey = "hit-batch-urma-fallback-tcp";
    AddTransferableObject(objectKey, dataSize);
    const bool savedFallback = FLAGS_enable_transport_fallback;
    Raii restoreFallback([savedFallback] { FLAGS_enable_transport_fallback = savedFallback; });
    FLAGS_enable_transport_fallback = true;
    BINEXPECT_CALL(&datasystem::IsUrmaEnabled, ()).WillRepeatedly(Return(true));
    BINEXPECT_CALL(&datasystem::CheckTransportConnectionStable, (_, _, _)).WillRepeatedly(Return(Status::OK()));
    BINEXPECT_CALL(&datasystem::AcquireUrmaSendLane, (_, _)).WillRepeatedly(testing::Invoke(
        [](const UrmaRemoteAddrPb &, std::shared_ptr<UrmaSendLaneLease> &laneLease) {
            laneLease = nullptr;
            return Status::OK();
        }));
    BINEXPECT_CALL(&datasystem::UrmaWritePayload, (_, _, _, _, _, _, _, _, _, _, _, _, _, _, _))
        .WillRepeatedly(Return(Status(K_URMA_WAIT_TIMEOUT, "injected write failure")));
    BatchGetObjectRemoteReqPb req;
    req.add_requests()->CopyFrom(MakeUrmaRemoteGetRequest(objectKey, dataSize, requester));
    req.mutable_requests(0)->set_try_lock(true);
    WorkerWorkerOCServiceImpl remoteService(
        impl_, topologyRuntime_.Engine()->Membership(), []() { return true; },
        []() { return cluster::ControlBackendObservation{}; });
    auto serverApi = std::make_shared<TestBatchGetObjectRemoteServerApi>(std::move(req));
    ScopedRequestContext requestContext;
    const std::string hitBefore = CacheHitInfo::Instance().GetHitInfo();

    const auto rc = remoteService.BatchGetObjectRemote(serverApi);

    DS_ASSERT_OK(rc);
    EXPECT_EQ(serverApi->WriteCount(), 1);
    EXPECT_EQ(serverApi->PayloadSendCount(), 1);
    ASSERT_EQ(serverApi->Response().responses_size(), 1);
    EXPECT_EQ(serverApi->Response().responses(0).error().error_code(), K_OK);
    EXPECT_EQ(serverApi->Response().responses(0).data_source(), DataTransferSource::DATA_IN_PAYLOAD);
    EXPECT_EQ(CacheHitInfo::Instance().GetHitInfo(), ExpectedHitInfoWithMemDelta(hitBefore, 1));
}

TEST_F(WorkerOcServiceImplWithAllocatorTest, MigrationPullDoesNotCountHitInfo)
{
    constexpr uint64_t dataSize = 16;
    const std::string objectKey = "migration-pull-no-count";
    const HostPort dataWorker("192.0.2.40", 18481);
    ReadKey readKey(objectKey, 0, dataSize);
    master::QueryMetaInfoPb queryMeta;
    auto *meta = queryMeta.mutable_meta();
    meta->set_object_key(objectKey);
    meta->set_data_size(dataSize);
    meta->set_version(1);
    meta->set_primary_address(dataWorker.ToString());
    std::map<ReadKey, WorkerOcServiceGetImpl::LockedEntity> lockedEntries;
    std::unordered_set<std::string> failObjects;
    DS_ASSERT_OK(impl_->getProc_->BatchLockForGet({readKey}, lockedEntries, failObjects));
    ASSERT_EQ(lockedEntries.count(readKey), 1u);
    auto &lockedEntity = lockedEntries.at(readKey);
    std::list<WorkerOcServiceGetImpl::GetObjectInfo> infos;
    infos.push_back({&readKey, &lockedEntity, &queryMeta});
    BatchGetObjectRemoteRspPb rsp;
    auto *subResp = rsp.add_responses();
    subResp->set_data_size(dataSize);
    subResp->set_data_source(DataTransferSource::DATA_IN_PAYLOAD);
    std::vector<RpcMessage> payloads;
    RpcMessage payload;
    DS_ASSERT_OK(payload.CopyString(std::string(dataSize, 'x')));
    payloads.emplace_back(std::move(payload));
    std::vector<std::string> successIds;
    std::vector<ReadKey> needRetryIds;
    std::unordered_set<std::string> failedIds;
    std::list<WorkerOcServiceGetImpl::GetObjectInfo> failedInfos;
    bool dataSizeChange = false;
    Status checkConnectStatus;
    // Production wires this via Init at worker startup; the fixture skips it, and ClockEvictionStrategy
    // holds a reference to gRefTable_, so wiring here is enough without touching strategy state.
    DS_ASSERT_OK(evictionManager_->Init(globalRefTable_));
    const std::string hitBefore = CacheHitInfo::Instance().GetHitInfo();

    // countHit=false mirrors FetchNotifyRemoteGetGroup, i.e. a scale-in migration pull.
    const auto rc = impl_->getProc_->ProcessBatchResponse(dataWorker.ToString(), checkConnectStatus, infos, nullptr,
                                                          Status::OK(), rsp, payloads, successIds, needRetryIds,
                                                          failedIds, failedInfos, dataSizeChange, false);

    DS_ASSERT_OK(rc);
    ASSERT_EQ(successIds.size(), 1u);
    EXPECT_EQ(CacheHitInfo::Instance().GetHitInfo(), hitBefore);
}

TEST_F(WorkerOcServiceImplWithAllocatorTest, NullRequestRemotePullStillCounts)
{
    constexpr uint64_t dataSize = 16;
    const std::string objectKey = "device-null-request-pull";
    const HostPort dataWorker("192.0.2.42", 18481);
    ReadKey readKey(objectKey, 0, dataSize);
    master::QueryMetaInfoPb queryMeta;
    auto *meta = queryMeta.mutable_meta();
    meta->set_object_key(objectKey);
    meta->set_data_size(dataSize);
    meta->set_version(1);
    meta->set_primary_address(dataWorker.ToString());
    std::map<ReadKey, WorkerOcServiceGetImpl::LockedEntity> lockedEntries;
    std::unordered_set<std::string> failObjects;
    DS_ASSERT_OK(impl_->getProc_->BatchLockForGet({readKey}, lockedEntries, failObjects));
    ASSERT_EQ(lockedEntries.count(readKey), 1u);
    auto &lockedEntity = lockedEntries.at(readKey);
    std::list<WorkerOcServiceGetImpl::GetObjectInfo> infos;
    infos.push_back({&readKey, &lockedEntity, &queryMeta});
    BatchGetObjectRemoteRspPb rsp;
    auto *subResp = rsp.add_responses();
    subResp->set_data_size(dataSize);
    subResp->set_data_source(DataTransferSource::DATA_IN_PAYLOAD);
    std::vector<RpcMessage> payloads;
    RpcMessage payload;
    DS_ASSERT_OK(payload.CopyString(std::string(dataSize, 'x')));
    payloads.emplace_back(std::move(payload));
    std::vector<std::string> successIds;
    std::vector<ReadKey> needRetryIds;
    std::unordered_set<std::string> failedIds;
    std::list<WorkerOcServiceGetImpl::GetObjectInfo> failedInfos;
    bool dataSizeChange = false;
    Status checkConnectStatus;
    DS_ASSERT_OK(evictionManager_->Init(globalRefTable_));
    const std::string hitBefore = CacheHitInfo::Instance().GetHitInfo();

    // Device remote pulls also pass a null GetRequest (ProcessObjectsNotExistInLocal default), but they are
    // client-visible reads and must keep counting remoteHit.
    const auto rc = impl_->getProc_->ProcessBatchResponse(dataWorker.ToString(), checkConnectStatus, infos, nullptr,
                                                          Status::OK(), rsp, payloads, successIds, needRetryIds,
                                                          failedIds, failedInfos, dataSizeChange);

    DS_ASSERT_OK(rc);
    ASSERT_EQ(successIds.size(), 1u);
    EXPECT_EQ(CacheHitInfo::Instance().GetHitInfo(), ExpectedHitInfoWithDelta(hitBefore, 3, 1));
}

class TestWorkerOcServiceCrudCommonApi : public WorkerOcServiceCrudCommonApi {
public:
    using WorkerOcServiceCrudCommonApi::TranslateQualifiedMetadataDeadline;
    using WorkerOcServiceCrudCommonApi::ValidateRollbackUnackResponse;
    using WorkerOcServiceCrudCommonApi::WorkerOcServiceCrudCommonApi;
};

void ExpectScaleInRequestVersions(
    const master::RemoveMetaReqPb &request, const std::unordered_map<std::string, uint64_t> &versions)
{
    EXPECT_EQ(request.cause(), master::RemoveMetaReqPb::GIVEUP_PRIMARY);
    EXPECT_FALSE(request.topology_operation_id().empty());
    ASSERT_EQ(request.ids_size(), request.id_with_version_size());
    for (int i = 0; i < request.ids_size(); ++i) {
        const auto &item = request.id_with_version(i);
        EXPECT_EQ(item.id(), request.ids(i));
        auto version = versions.find(item.id());
        ASSERT_NE(version, versions.end());
        EXPECT_EQ(item.version(), version->second);
    }
}

void SetScaleInBatchHandlers(
    const std::shared_ptr<FakeWorkerMasterOCApi> &api, const std::shared_ptr<FakeWorkerMasterOCApi> &redirectApi,
    const HostPort &peer, const std::vector<std::string> &keys,
    const std::unordered_map<std::string, uint64_t> &versions)
{
    api->SetRemoveMetaHandler([&](master::RemoveMetaReqPb &req, master::RemoveMetaRspPb &rsp) {
        ExpectScaleInRequestVersions(req, versions);
        for (const auto &key : req.ids()) {
            if (key != keys.front()) {
                rsp.add_success_ids(key);
            }
        }
        if (req.ids(0) == keys.front()) {
            auto *redirect = rsp.add_info();
            redirect->set_redirect_meta_address(peer.ToString());
            redirect->add_change_meta_ids(keys.front());
        }
        return Status::OK();
    });
    redirectApi->SetRemoveMetaHandler([&](master::RemoveMetaReqPb &req, master::RemoveMetaRspPb &rsp) {
        ExpectScaleInRequestVersions(req, versions);
        EXPECT_FALSE(req.redirect());
        EXPECT_THAT(req.ids(), ElementsAre(keys.front()));
        rsp.add_success_ids(keys.front());
        return Status::OK();
    });
}

TEST_F(WorkerOcServiceImplTest, ScaleInRemoveMetaVersionsMatchBatchAndRedirectKeys)
{
    const HostPort peer("127.0.0.1", 18482);
    TestDistributedTopology topology(localAddress_, peer);
    DS_ASSERT_OK(topology.InitStatus());
    std::vector<std::string> keys;
    std::unordered_map<std::string, uint64_t> versions;
    for (size_t i = 0; i < 601; ++i) {
        keys.emplace_back("scale-in-batch-" + std::to_string(i));
        versions.emplace(keys.back(), i + 1);
        topology.SetOwner(keys.back(), localAddress_);
    }
    auto api = std::make_shared<FakeWorkerMasterOCApi>(localAddress_);
    auto redirectApi = std::make_shared<FakeWorkerMasterOCApi>(peer);
    SetScaleInBatchHandlers(api, redirectApi, peer, keys, versions);
    auto apiManager = std::make_shared<FakeWorkerMasterApiManager>(localAddress_, *topology.Route());
    apiManager->SetApi(api);
    apiManager->SetApi(peer, redirectApi);
    auto param = MakeCrudParam(apiManager, topology.Route(), topology.EndpointPolicy());
    TestWorkerOcServiceCrudCommonApi common(param);
    ScopedRequestContext context;
    GetRequestContext()->reqTimeoutDuration.Init(5'000);
    std::vector<std::string> failed, migrate, wait, l2;
    common.GroupAndRemoveMeta(keys, master::RemoveMetaReqPb::GIVEUP_PRIMARY, localAddress_.ToString(), versions,
                             failed, migrate, wait, l2, "scale-in-batch");
    EXPECT_TRUE(failed.empty());
    const auto requests = api->RemoveMetaRequests();
    ASSERT_EQ(requests.size(), 3U);
    EXPECT_EQ(requests[0].ids_size(), 300);
    EXPECT_EQ(requests[1].ids_size(), 300);
    EXPECT_EQ(requests[2].ids_size(), 1);
    EXPECT_EQ(redirectApi->RemoveMetaRequests().size(), 1U);
}

TEST_F(WorkerOcServiceImplTest, ScaleInVersionSnapshotRejectsBusyCancelledAndExpiredObjects)
{
    const std::string key = "scale-in-snapshot";
    AddObject(key, 7);
    std::shared_ptr<SafeObjType> entry;
    DS_ASSERT_OK(objectTable_->Get(key, entry));
    DS_ASSERT_OK(entry->WLock());
    Raii unlock([&] { entry->WUnlock(); });
    cluster::CancellationToken cancellation;
    const auto deadline = std::chrono::steady_clock::now() + std::chrono::seconds(5);
    std::unordered_map<std::string, uint64_t> versions;
    EXPECT_EQ(impl_->CollectScaleInObjectVersions({ key }, versions, deadline, cancellation).GetCode(), K_TRY_AGAIN);
    EXPECT_TRUE(versions.empty());
    EXPECT_EQ(impl_->CollectScaleInObjectVersions({ key }, versions, std::chrono::steady_clock::now(), cancellation)
                  .GetCode(), K_RPC_DEADLINE_EXCEEDED);
    cancellation.Cancel();
    EXPECT_EQ(impl_->CollectScaleInObjectVersions({ key }, versions, deadline, cancellation).GetCode(), K_NOT_READY);
    entry->WUnlock();
    cluster::CancellationToken active;
    DS_ASSERT_OK(impl_->CollectScaleInObjectVersions({ key }, versions, deadline, active));
    EXPECT_EQ(versions.at(key), 7U);
    versions.clear();
    EXPECT_EQ(impl_->CollectScaleInObjectVersions({ "absent" }, versions, deadline, active).GetCode(), K_TRY_AGAIN);
}

void StubScaleInMigration(bool &migrated, const std::string &key)
{
    using MigrateMethod =
        Status (WorkerOCServiceImpl::*)(const std::vector<std::string> &, const std::string &,
                                       std::chrono::steady_clock::time_point, const cluster::CancellationToken &);
    BINEXPECT_CALL((MigrateMethod)&WorkerOCServiceImpl::MigrateData, (_, _, _, _))
        .WillRepeatedly(Invoke([&](const std::vector<std::string> &ids, const std::string &,
                                  std::chrono::steady_clock::time_point, const cluster::CancellationToken &) {
            if (!ids.empty()) {
                EXPECT_THAT(ids, ElementsAre(key));
                migrated = true;
            }
            return Status::OK();
        }));
}

TEST_F(WorkerOcServiceImplTest, ScaleInDrainRetryKeepsVersionedHandoffAfterCommitFailure)
{
    const std::string key = "scale-in-drain-retry";
    AddObject(key, 7);
    placement_.SetOwner(key, localAddress_);
    auto api = std::make_shared<FakeWorkerMasterOCApi>(localAddress_);
    bool migrated = false;
    bool failCommit = true;
    api->SetRemoveMetaHandler([&](master::RemoveMetaReqPb &req, master::RemoveMetaRspPb &rsp) {
        ExpectScaleInRequestVersions(req, { { key, 7 } });
        if (!migrated) {
            rsp.add_need_data_ids(key);
        } else if (failCommit) {
            rsp.add_failed_ids(key);
        } else {
            rsp.add_success_ids(key);
        }
        return Status::OK();
    });
    auto apiManager = std::make_shared<FakeWorkerMasterApiManager>(localAddress_, metadataRoute_);
    apiManager->SetApi(api);
    auto param = MakeCrudParam(apiManager);
    impl_->getProc_ =
        std::make_shared<WorkerOcServiceGetImpl>(param, nullptr, nullptr, nullptr, localAddress_, nullptr);
    StubScaleInMigration(migrated, key);
    ScopedRequestContext context;
    GetRequestContext()->reqTimeoutDuration.Init(5'000);
    cluster::TopologyPhaseAction action;
    action.taskId = "scale-in-drain-retry";
    cluster::CancellationToken cancellation;
    const auto deadline = std::chrono::steady_clock::now() + std::chrono::seconds(5);
    for (int attempt = 0; attempt < 2; ++attempt) {
        EXPECT_EQ(impl_->DrainTopologyScaleInData(action, "scale-in-drain-retry", deadline, cancellation).GetCode(),
                  K_TRY_AGAIN);
        std::shared_ptr<SafeObjType> entry;
        DS_ASSERT_OK(objectTable_->Get(key, entry));
        EXPECT_TRUE((*entry)->stateInfo.IsPrimaryCopy());
        EXPECT_EQ((*entry)->GetCreateTime(), 7U);
    }
    EXPECT_EQ(api->RemoveMetaRequests().size(), 4U);
    failCommit = false;
    DS_ASSERT_OK(impl_->DrainTopologyScaleInData(action, "scale-in-drain-retry", deadline, cancellation));
    EXPECT_EQ(api->RemoveMetaRequests().size(), 5U);
}

TEST_F(WorkerOcServiceImplTest, EmptyRollbackResponseIsOnlyUnsupportedCompatibilityCase)
{
    master::RemoveMetaRspPb emptyResponse;
    master::RemoveMetaRspPb explicitResponse;
    explicitResponse.add_failed_ids("object-key");

    EXPECT_EQ(TestWorkerOcServiceCrudCommonApi::ValidateRollbackUnackResponse(
                  master::RemoveMetaReqPb::ROLLBACK_UNACK, emptyResponse)
                  .GetCode(),
              K_NOT_SUPPORTED);
    DS_EXPECT_OK(TestWorkerOcServiceCrudCommonApi::ValidateRollbackUnackResponse(
        master::RemoveMetaReqPb::NORMAL, emptyResponse));
    DS_EXPECT_OK(TestWorkerOcServiceCrudCommonApi::ValidateRollbackUnackResponse(
        master::RemoveMetaReqPb::ROLLBACK_UNACK, explicitResponse));
}

TEST_F(WorkerOcServiceImplTest, MetadataDeadlineTriggersRefreshStatusOnlyAfterFailureQualification)
{
    const HostPort masterAddress("127.0.0.1", 18482);
    auto api = std::make_shared<FakeWorkerMasterOCApi>(masterAddress);
    bool qualified = false;
    WorkerOcServiceCrudParam param = MakeCrudParam(
        nullptr, nullptr, nullptr, nullptr,
        [&qualified, &masterAddress](const HostPort &target) { return qualified && target == masterAddress; });
    TestWorkerOcServiceCrudCommonApi common(param);
    const Status deadline(K_RPC_DEADLINE_EXCEEDED, "metadata timeout");

    EXPECT_EQ(common.TranslateQualifiedMetadataDeadline(api, deadline, true).GetCode(), K_RPC_DEADLINE_EXCEEDED);
    qualified = true;
    EXPECT_EQ(common.TranslateQualifiedMetadataDeadline(api, deadline, false).GetCode(), K_RPC_DEADLINE_EXCEEDED);
    EXPECT_EQ(common.TranslateQualifiedMetadataDeadline(api, deadline, true).GetCode(), K_METADATA_OWNER_UNAVAILABLE);
    EXPECT_EQ(common.TranslateQualifiedMetadataDeadline(api, Status::OK(), true).GetCode(), K_OK);
}

TEST_F(WorkerOcServiceImplTest, CreateMetadataMapsDispatchedOwnerPeerDead)
{
    ScopedRequestContext requestContext;
    GetRequestContext()->reqTimeoutDuration.Init(K_META_MOVING_RETRY_TIMEOUT_MS);
    const std::string objectKey = "create-metadata-peer-dead";
    placement_.SetOwner(objectKey, localAddress_);
    auto api = std::make_shared<FakeWorkerMasterOCApi>(localAddress_);
    api->SetCreateMetaHandler([](master::CreateMetaReqPb &, master::CreateMetaRspPb &) {
        return Status(K_RPC_PEER_DEAD, "metadata owner peer dead").WithExtra(K_METADATA_FAILURE_TEST_EXTRA);
    });
    auto apiManager = std::make_shared<FakeWorkerMasterApiManager>(localAddress_, metadataRoute_);
    apiManager->SetApi(api);
    auto publish = MakePublishProcessor(apiManager);
    auto safeObj = MakeMetadataFailureObject(ObjectLifeState::OBJECT_INVALID);
    ObjectKV objectKV(objectKey, *safeObj);
    const std::vector<std::string> nestedKeys;
    const WorkerOcServicePublishImpl::PublishParams params{
        ObjectLifeState::OBJECT_PUBLISHED, nestedKeys, false, 0, ExistenceOptPb::NONE
    };

    auto rc = publish->RequestingToMasterCore(objectKV, params);

    EXPECT_EQ(rc.GetCode(), K_METADATA_OWNER_UNAVAILABLE);
    EXPECT_EQ(rc.GetExtra(), K_METADATA_FAILURE_TEST_EXTRA);
    EXPECT_EQ(api->CreateMetaCallCount(), 1);
}

TEST_F(WorkerOcServiceImplTest, CreateMetadataPreservesCapacityRejection)
{
    ScopedRequestContext requestContext;
    GetRequestContext()->reqTimeoutDuration.Init(K_META_MOVING_RETRY_TIMEOUT_MS);
    const std::string objectKey = "create-metadata-capacity-rejection";
    placement_.SetOwner(objectKey, localAddress_);
    auto api = std::make_shared<FakeWorkerMasterOCApi>(localAddress_);
    api->SetCreateMetaHandler([](master::CreateMetaReqPb &, master::CreateMetaRspPb &) {
        return Status(K_OUT_OF_MEMORY, "metadata capacity exceeded").WithExtra(K_METADATA_FAILURE_TEST_EXTRA);
    });
    auto apiManager = std::make_shared<FakeWorkerMasterApiManager>(localAddress_, metadataRoute_);
    apiManager->SetApi(api);
    auto publish = MakePublishProcessor(apiManager);
    auto safeObj = MakeMetadataFailureObject(ObjectLifeState::OBJECT_INVALID);
    ObjectKV objectKV(objectKey, *safeObj);
    const std::vector<std::string> nestedKeys;
    const WorkerOcServicePublishImpl::PublishParams params{
        ObjectLifeState::OBJECT_PUBLISHED, nestedKeys, false, 0, ExistenceOptPb::NONE
    };
    const Status rc = publish->RequestingToMasterCore(objectKV, params);
    EXPECT_EQ(rc.GetCode(), K_OUT_OF_MEMORY);
    EXPECT_EQ(rc.GetMsg(), "metadata capacity exceeded");
    EXPECT_EQ(rc.GetExtra(), K_METADATA_FAILURE_TEST_EXTRA);
    EXPECT_EQ(api->CreateMetaCallCount(), 1);
}

TEST_F(WorkerOcServiceImplTest, PublishSetsFirstHopRedirectOnCreateMeta)
{
    ScopedRequestContext requestContext;
    GetRequestContext()->reqTimeoutDuration.Init(K_META_MOVING_RETRY_TIMEOUT_MS);
    const std::string objectKey = "create-metadata-first-hop-redirect";
    placement_.SetOwner(objectKey, localAddress_);
    auto api = std::make_shared<FakeWorkerMasterOCApi>(localAddress_);
    bool firstHopRedirect = false;
    api->SetCreateMetaHandler([&firstHopRedirect](master::CreateMetaReqPb &req, master::CreateMetaRspPb &) {
        firstHopRedirect = req.redirect();
        return Status::OK();
    });
    auto apiManager = std::make_shared<FakeWorkerMasterApiManager>(localAddress_, metadataRoute_);
    apiManager->SetApi(api);
    auto publish = MakePublishProcessor(apiManager);
    auto safeObj = MakeMetadataFailureObject(ObjectLifeState::OBJECT_INVALID);
    ObjectKV objectKV(objectKey, *safeObj);
    const std::vector<std::string> nestedKeys;
    const WorkerOcServicePublishImpl::PublishParams params{
        ObjectLifeState::OBJECT_PUBLISHED, nestedKeys, false, 0, ExistenceOptPb::NONE
    };

    auto rc = publish->RequestingToMasterCore(objectKV, params);

    EXPECT_EQ(rc, Status::OK());
    EXPECT_EQ(api->CreateMetaCallCount(), 1);
    EXPECT_TRUE(firstHopRedirect);
}

TEST_F(WorkerOcServiceImplTest, PublishCreateMetaNxRejectsAtCommittedOwnerDuringHandoff)
{
    ScopedRequestContext requestContext;
    GetRequestContext()->reqTimeoutDuration.Init(K_META_MOVING_RETRY_TIMEOUT_MS);
    const std::string objectKey = "create-metadata-nx-committed-reject-key";
    const HostPort sourceAddress("127.0.0.1", 18487);
    const std::string facadeLocal = "127.0.0.1:1";
    TestRoutingAlgorithm algorithm;
    algorithm.SetHandoffOwner(objectKey, { std::string(16, 'p'), sourceAddress.ToString() },
                              cluster::MemberState::LEAVING, { std::string(16, 'l'), facadeLocal });
    cluster::TopologyState topology;
    topology.version = 2;
    topology.clusterHasInit = true;
    topology.activeBatch = cluster::ActiveBatch{ cluster::TopologyChangeType::SCALE_IN, 2 };
    topology.members = {
        cluster::Member{ { std::string(16, 'l'), facadeLocal }, cluster::MemberState::ACTIVE, { 10, 100 } },
        cluster::Member{ { std::string(16, 'p'), sourceAddress.ToString() }, cluster::MemberState::LEAVING, { 50 } },
    };
    std::shared_ptr<const cluster::TopologySnapshot> snapshot;
    DS_ASSERT_OK(cluster::TopologySnapshot::Create(topology, 2, std::string(64, 'a'), snapshot));
    cluster::TopologySnapshotState snapshots;
    cluster::SnapshotUpdateOutcome outcome;
    DS_ASSERT_OK(snapshots.Publish(snapshot, outcome));
    cluster::PlacementFacade placement(snapshots, algorithm, facadeLocal);
    worker::MetadataRouteResolver resolver(&placement);

    // The create routes to the committed owner first: it holds the authoritative record, so NX is enforced
    // by its own existence check (CheckExistenceOpt) instead of a worker-side pre-query.
    auto sourceApi = std::make_shared<FakeWorkerMasterOCApi>(sourceAddress);
    sourceApi->SetCreateMetaHandler([](master::CreateMetaReqPb &req, master::CreateMetaRspPb &) {
        EXPECT_TRUE(req.redirect());
        return Status(K_OC_KEY_ALREADY_EXIST, "object exists at the committed owner");
    });
    auto finalOwnerApi = std::make_shared<FakeWorkerMasterOCApi>(localAddress_);
    auto apiManager = std::make_shared<FakeWorkerMasterApiManager>(localAddress_, resolver);
    apiManager->SetApi(sourceAddress, sourceApi);
    apiManager->SetApi(finalOwnerApi);
    WorkerOcServiceCrudParam param = MakeCrudParam(apiManager, &resolver);
    WorkerOcServicePublishImpl publish(param, std::make_shared<ThreadPool>(1), requestAuthenticator_, localAddress_);
    auto safeObj = MakeMetadataFailureObject(ObjectLifeState::OBJECT_INVALID);
    ObjectKV objectKV(objectKey, *safeObj);
    const std::vector<std::string> nestedKeys;
    const WorkerOcServicePublishImpl::PublishParams params{
        ObjectLifeState::OBJECT_PUBLISHED, nestedKeys, false, 0, ExistenceOptPb::NX
    };

    auto rc = publish.RequestingToMasterCore(objectKV, params);

    EXPECT_EQ(rc.GetCode(), K_OC_KEY_ALREADY_EXIST);
    EXPECT_EQ(sourceApi->CreateMetaCallCount(), 1);
    EXPECT_EQ(finalOwnerApi->CreateMetaCallCount(), 0);
}

TEST_F(WorkerOcServiceImplTest, PublishCreateMetaNxProceedsViaCommittedOwnerRedirect)
{
    ScopedRequestContext requestContext;
    GetRequestContext()->reqTimeoutDuration.Init(K_META_MOVING_RETRY_TIMEOUT_MS);
    const std::string objectKey = "create-metadata-nx-committed-miss-key";
    const HostPort sourceAddress("127.0.0.1", 18488);
    const std::string facadeLocal = "127.0.0.1:1";
    TestRoutingAlgorithm algorithm;
    algorithm.SetHandoffOwner(objectKey, { std::string(16, 'p'), sourceAddress.ToString() },
                              cluster::MemberState::LEAVING, { std::string(16, 'l'), facadeLocal });
    cluster::TopologyState topology;
    topology.version = 2;
    topology.clusterHasInit = true;
    topology.activeBatch = cluster::ActiveBatch{ cluster::TopologyChangeType::SCALE_IN, 2 };
    topology.members = {
        cluster::Member{ { std::string(16, 'l'), facadeLocal }, cluster::MemberState::ACTIVE, { 10, 100 } },
        cluster::Member{ { std::string(16, 'p'), sourceAddress.ToString() }, cluster::MemberState::LEAVING, { 50 } },
    };
    std::shared_ptr<const cluster::TopologySnapshot> snapshot;
    DS_ASSERT_OK(cluster::TopologySnapshot::Create(topology, 2, std::string(64, 'a'), snapshot));
    cluster::TopologySnapshotState snapshots;
    cluster::SnapshotUpdateOutcome outcome;
    DS_ASSERT_OK(snapshots.Publish(snapshot, outcome));
    cluster::PlacementFacade placement(snapshots, algorithm, facadeLocal);
    worker::MetadataRouteResolver resolver(&placement);

    // A missing key at the committed owner answers with redirect info to the batch-final home; the worker
    // follows the target, which executes the create there.
    auto sourceApi = std::make_shared<FakeWorkerMasterOCApi>(sourceAddress);
    sourceApi->SetCreateMetaHandler([&facadeLocal](master::CreateMetaReqPb &req, master::CreateMetaRspPb &rsp) {
        EXPECT_TRUE(req.redirect());
        rsp.mutable_info()->set_redirect_meta_address(facadeLocal);
        return Status::OK();
    });
    auto finalOwnerApi = std::make_shared<FakeWorkerMasterOCApi>(localAddress_);
    finalOwnerApi->SetCreateMetaHandler([](master::CreateMetaReqPb &req, master::CreateMetaRspPb &rsp) {
        EXPECT_TRUE(req.redirect());
        rsp.set_version(21);
        return Status::OK();
    });
    auto apiManager = std::make_shared<FakeWorkerMasterApiManager>(localAddress_, resolver);
    apiManager->SetApi(sourceAddress, sourceApi);
    apiManager->SetApi(finalOwnerApi);
    WorkerOcServiceCrudParam param = MakeCrudParam(apiManager, &resolver);
    WorkerOcServicePublishImpl publish(param, std::make_shared<ThreadPool>(1), requestAuthenticator_, localAddress_);
    auto safeObj = MakeMetadataFailureObject(ObjectLifeState::OBJECT_INVALID);
    ObjectKV objectKV(objectKey, *safeObj);
    const std::vector<std::string> nestedKeys;
    const WorkerOcServicePublishImpl::PublishParams params{
        ObjectLifeState::OBJECT_PUBLISHED, nestedKeys, false, 0, ExistenceOptPb::NX
    };

    auto rc = publish.RequestingToMasterCore(objectKV, params);

    EXPECT_EQ(rc, Status::OK());
    EXPECT_EQ(sourceApi->CreateMetaCallCount(), 1);
    EXPECT_EQ(finalOwnerApi->CreateMetaCallCount(), 1);
}

TEST_F(WorkerOcServiceImplTest, PublishRearmsFirstHopRedirectOnRouteRefreshRetry)
{
    ScopedRequestContext requestContext;
    GetRequestContext()->reqTimeoutDuration.Init(K_META_MOVING_RETRY_TIMEOUT_MS);
    const HostPort targetAddress("127.0.0.1", 18483);
    const std::string objectKey = "create-metadata-rearm-redirect-retry";
    placement_.SetOwner(objectKey, localAddress_);
    auto sourceApi = std::make_shared<FakeWorkerMasterOCApi>(localAddress_);
    std::vector<bool> sourceRedirects;
    sourceApi->SetCreateMetaHandler([&sourceRedirects, &targetAddress](master::CreateMetaReqPb &req,
                                                                      master::CreateMetaRspPb &rsp) {
        sourceRedirects.push_back(req.redirect());
        if (!req.redirect()) {
            // Master with redirect=false skips owner validation and creates locally.
            rsp.set_version(K_META_MOVING_SUCCESS_VERSION);
            return Status::OK();
        }
        rsp.mutable_info()->set_redirect_meta_address(targetAddress.ToString());
        return Status::OK();
    });
    auto targetApi = std::make_shared<FakeWorkerMasterOCApi>(localAddress_);
    int targetCalls = 0;
    targetApi->SetCreateMetaHandler([&targetCalls](master::CreateMetaReqPb &req, master::CreateMetaRspPb &rsp) {
        EXPECT_TRUE(req.redirect());
        if (++targetCalls == 1) {
            return Status(K_RPC_UNAVAILABLE, "target master unavailable");
        }
        rsp.set_version(K_META_MOVING_SUCCESS_VERSION);
        return Status::OK();
    });
    auto apiManager = std::make_shared<FakeWorkerMasterApiManager>(localAddress_, metadataRoute_);
    apiManager->SetApi(localAddress_, sourceApi);
    apiManager->SetApi(targetAddress, targetApi);
    auto publish = MakePublishProcessor(apiManager);
    auto safeObj = MakeMetadataFailureObject(ObjectLifeState::OBJECT_INVALID);
    ObjectKV objectKV(objectKey, *safeObj);
    const std::vector<std::string> nestedKeys;
    const WorkerOcServicePublishImpl::PublishParams params{
        ObjectLifeState::OBJECT_PUBLISHED, nestedKeys, false, 0, ExistenceOptPb::NONE
    };

    auto rc = publish->RequestingToMasterCore(objectKV, params);

    EXPECT_EQ(rc, Status::OK());
    ASSERT_EQ(sourceRedirects.size(), static_cast<size_t>(2));
    EXPECT_TRUE(sourceRedirects.front());
    EXPECT_TRUE(sourceRedirects.back());
    EXPECT_EQ(targetCalls, 2);
}

TEST_F(WorkerOcServiceImplTest, CreateMetadataMapsUndispatchedOwnerPeerDead)
{
    ScopedRequestContext requestContext;
    GetRequestContext()->reqTimeoutDuration.Init(K_META_MOVING_RETRY_TIMEOUT_MS);
    const std::string objectKey = "create-metadata-route-peer-dead";
    placement_.SetOwner(objectKey, localAddress_);
    auto api = std::make_shared<FakeWorkerMasterOCApi>(localAddress_);
    auto apiManager = std::make_shared<FakeWorkerMasterApiManager>(localAddress_, metadataRoute_);
    apiManager->SetApi(api);
    apiManager->SetLookupStatus(
        Status(K_RPC_PEER_DEAD, "metadata route peer dead").WithExtra(K_METADATA_FAILURE_TEST_EXTRA));
    auto publish = MakePublishProcessor(apiManager);
    auto safeObj = MakeMetadataFailureObject(ObjectLifeState::OBJECT_INVALID);
    ObjectKV objectKV(objectKey, *safeObj);
    const std::vector<std::string> nestedKeys;
    const WorkerOcServicePublishImpl::PublishParams params{
        ObjectLifeState::OBJECT_PUBLISHED, nestedKeys, false, 0, ExistenceOptPb::NONE
    };

    auto rc = publish->RequestingToMasterCore(objectKV, params);

    EXPECT_EQ(rc.GetCode(), K_METADATA_OWNER_UNAVAILABLE);
    EXPECT_EQ(rc.GetExtra(), K_METADATA_FAILURE_TEST_EXTRA);
    EXPECT_EQ(api->CreateMetaCallCount(), 0);
}

TEST_F(WorkerOcServiceImplTest, MultiPublishPreservesLayoutsAfterNxSkipAndPartialRetry)
{
    DS_ASSERT_OK(evictionManager_->Init(globalRefTable_));
    ScopedRequestContext context;
    GetRequestContext()->reqTimeoutDuration.Init(K_META_MOVING_RETRY_TIMEOUT_MS);
    std::vector<std::string> keys{ "nx-hit", "first", "retry" };
    MultiPublishReqPb req;
    std::vector<std::shared_ptr<SafeObjType>> entries;
    for (const auto &key : keys) {
        placement_.SetOwner(key, localAddress_);
        auto *info = req.add_object_info();
        info->set_object_key(key);
        info->add_blob_sizes(key == "retry" ? 16 : 8);
        if (key != "retry") {
            info->add_blob_sizes(8);
        }
        entries.emplace_back(MakeMetadataFailureObject(ObjectLifeState::OBJECT_INVALID));
        (*entries.back())->SetDataSize(16);
    }
    entries.front().reset();
    auto api = std::make_shared<FakeWorkerMasterOCApi>(localAddress_);
    api->SetCreateMultiMetaHandler([](master::CreateMultiMetaReqPb &request, master::CreateMultiMetaRspPb &rsp) {
        if (request.metas_size() == 2) {
            rsp.add_failed_object_keys("retry");
            rsp.mutable_last_rc()->set_error_code(K_TRY_AGAIN);
        }
        return Status::OK();
    });
    auto manager = std::make_shared<FakeWorkerMasterApiManager>(localAddress_, metadataRoute_);
    manager->SetApi(localAddress_, api);
    auto param = MakeCrudParam(manager);
    auto pool = std::make_shared<ThreadPool>(1);
    WorkerOcServiceMultiPublishImpl publish(param, pool, pool, requestAuthenticator_, localAddress_);
    std::unordered_set<std::string> failed;
    std::unordered_set<std::string> rollback;
    Status lastRc;
    DS_ASSERT_OK(publish.SendToMasterAndUpdateObject(req, keys, failed, entries, lastRc, rollback));
    pool->Submit([] {}).get();
    DS_ASSERT_OK(lastRc);
    auto requests = api->CreateMultiMetaRequests();
    ASSERT_EQ(requests.size(), 2U);
    ASSERT_EQ(requests.front().metas_size(), 2);
    ASSERT_EQ(requests.back().metas_size(), 1);
    for (const auto &request : requests) {
        const auto &meta = request.metas(request.metas_size() - 1);
        EXPECT_EQ(meta.object_key(), "retry");
        ASSERT_EQ(meta.device_info().blob_sizes_size(), 1);
        EXPECT_EQ(meta.device_info().blob_sizes(0), 16);
    }
}

TEST_F(WorkerOcServiceImplTest, HixlPublishKeepsBlobSizesInMasterMetadata)
{
    const auto savedDevices = FLAGS_ascend_device_ids;
    const auto savedType = FLAGS_ascend_transfer_type;
    Raii restore([&] {
        FLAGS_ascend_device_ids = savedDevices;
        FLAGS_ascend_transfer_type = savedType;
    });
    FLAGS_ascend_device_ids = "0";
    MultiPublishReqPb publishReq;
    publishReq.set_hixl_write_complete(true);
    auto *item = publishReq.add_object_info();
    item->set_object_key("flat");
    item->set_data_size(8);
    item->add_blob_sizes(3);
    item->add_blob_sizes(5);
    auto param = MakeCrudParam();
    WorkerOcServiceMultiPublishImpl publish(param, nullptr, nullptr, requestAuthenticator_, localAddress_);
    std::vector<std::shared_ptr<SafeObjType>> entries;
    entries.emplace_back(MakeMetadataFailureObject(ObjectLifeState::OBJECT_INVALID));
    (*entries.front())->SetDataSize(8);
    for (const std::string mode : { "ROCE", "HccsBufferPool", "HccsFabricMem" }) {
        FLAGS_ascend_transfer_type = mode;
        master::CreateMultiMetaReqPb masterReq;
        publish.ConstructCreateReq({ { "flat", 0 } }, entries, { 0 }, publishReq, masterReq);
        ASSERT_EQ(masterReq.metas_size(), 1);
        EXPECT_EQ(masterReq.metas(0).data_size(), 8u);
        const auto &sizes = masterReq.metas(0).device_info().blob_sizes();
        ASSERT_EQ(sizes.size(), 2);
        EXPECT_EQ(sizes.Get(0), 3);
        EXPECT_EQ(sizes.Get(1), 5);
    }
}

TEST_F(WorkerOcServiceImplTest, MultiPublishCreateMultiMetaFollowsRedirectToTarget)
{
    ScopedRequestContext requestContext;
    GetRequestContext()->reqTimeoutDuration.Init(K_META_MOVING_RETRY_TIMEOUT_MS);
    const HostPort targetAddress("127.0.0.1", 18483);
    const std::string objectKey = "scale-out-absent-key";
    auto sourceApi = std::make_shared<FakeWorkerMasterOCApi>(localAddress_);
    sourceApi->SetCreateMultiMetaHandler([&targetAddress, &objectKey](master::CreateMultiMetaReqPb &request,
                                                                      master::CreateMultiMetaRspPb &response) {
        EXPECT_TRUE(request.redirect());
        auto *info = response.add_info();
        info->set_redirect_meta_address(targetAddress.ToString());
        info->add_change_meta_ids(objectKey);
        return Status::OK();
    });
    auto targetApi = std::make_shared<FakeWorkerMasterOCApi>(localAddress_);
    targetApi->SetCreateMultiMetaHandler([&objectKey](master::CreateMultiMetaReqPb &request,
                                                      master::CreateMultiMetaRspPb &response) {
        EXPECT_TRUE(request.redirect());
        EXPECT_EQ(request.metas_size(), 1);
        EXPECT_EQ(request.metas(0).object_key(), objectKey);
        response.set_version(42);
        return Status::OK();
    });
    auto apiManager = std::make_shared<FakeWorkerMasterApiManager>(localAddress_, metadataRoute_);
    apiManager->SetApi(targetAddress, targetApi);
    WorkerOcServiceCrudParam param = MakeCrudParam(apiManager);
    auto memCpyThreadPool = std::make_shared<ThreadPool>(1);
    auto notifyThreadPool = std::make_shared<ThreadPool>(1);
    WorkerOcServiceMultiPublishImpl multiPublish(param, memCpyThreadPool, notifyThreadPool, requestAuthenticator_,
                                                 localAddress_);
    master::CreateMultiMetaReqPb request;
    request.set_redirect(true);
    request.add_metas()->set_object_key(objectKey);
    master::CreateMultiMetaRspPb response;
    std::unordered_map<std::string, uint64_t> versionsByKey;

    DS_ASSERT_OK(multiPublish.RetryCreateMultiMetaForTest(sourceApi, request, response, versionsByKey));

    EXPECT_TRUE(response.failed_object_keys().empty());
    EXPECT_TRUE(response.existing_object_keys().empty());
    EXPECT_EQ(versionsByKey.at(objectKey), 42U);
    EXPECT_EQ(sourceApi->CreateMultiMetaRequests().size(), 1U);
    EXPECT_EQ(targetApi->CreateMultiMetaRequests().size(), 1U);
}

TEST_F(WorkerOcServiceImplTest, MultiPublishQualifiedMetadataDeadlineRequestsRingRefresh)
{
    ScopedRequestContext requestContext;
    GetRequestContext()->reqTimeoutDuration.Init(K_META_MOVING_RETRY_TIMEOUT_MS);
    auto sourceApi = std::make_shared<FakeWorkerMasterOCApi>(localAddress_);
    sourceApi->SetCreateMultiMetaHandler([](master::CreateMultiMetaReqPb &, master::CreateMultiMetaRspPb &) {
        return Status(K_RPC_DEADLINE_EXCEEDED, "metadata timeout");
    });
    size_t observedFailures = 0;
    WorkerOcServiceCrudParam param = MakeCrudParam(
        nullptr, nullptr, nullptr,
        [&observedFailures](const HostPort &, const std::string &, const Status &status) {
            if (status.GetCode() == K_RPC_DEADLINE_EXCEEDED) {
                ++observedFailures;
            }
        },
        [](const HostPort &) { return true; });
    auto memCpyThreadPool = std::make_shared<ThreadPool>(1);
    auto notifyThreadPool = std::make_shared<ThreadPool>(1);
    WorkerOcServiceMultiPublishImpl multiPublish(param, memCpyThreadPool, notifyThreadPool, requestAuthenticator_,
                                                 localAddress_);
    master::CreateMultiMetaReqPb request;
    request.set_redirect(true);
    request.add_metas()->set_object_key("qualified-deadline-key");
    master::CreateMultiMetaRspPb response;
    std::unordered_map<std::string, uint64_t> versionsByKey;

    const auto status = multiPublish.RetryCreateMultiMetaForTest(sourceApi, request, response, versionsByKey);

    EXPECT_EQ(observedFailures, 1U);
    EXPECT_EQ(status.GetCode(), K_METADATA_OWNER_UNAVAILABLE);
}

TEST_F(WorkerOcServiceImplTest, MultiPublishCreateMultiMetaPartitionsLocalAndMultipleRedirectTargets)
{
    ScopedRequestContext requestContext;
    GetRequestContext()->reqTimeoutDuration.Init(K_META_MOVING_RETRY_TIMEOUT_MS);
    const HostPort targetAAddress("127.0.0.1", 18483);
    const HostPort targetBAddress("127.0.0.1", 18484);
    const std::string localKey = "scale-out-local-key";
    const std::string targetAKey = "scale-out-target-a-key";
    const std::string targetBKey = "scale-out-target-b-key";
    const std::string existingKey = "scale-out-target-b-existing-key";
    auto sourceApi = std::make_shared<FakeWorkerMasterOCApi>(localAddress_);
    sourceApi->SetCreateMultiMetaHandler([&](master::CreateMultiMetaReqPb &request,
                                             master::CreateMultiMetaRspPb &response) {
        EXPECT_TRUE(request.redirect());
        if (request.metas_size() == 1) {
            EXPECT_EQ(request.metas(0).object_key(), localKey);
            response.set_version(100);
            return Status::OK();
        }
        auto *targetAInfo = response.add_info();
        targetAInfo->set_redirect_meta_address(targetAAddress.ToString());
        targetAInfo->add_change_meta_ids(targetAKey);
        auto *targetBInfo = response.add_info();
        targetBInfo->set_redirect_meta_address(targetBAddress.ToString());
        targetBInfo->add_change_meta_ids(targetBKey);
        targetBInfo->add_change_meta_ids(existingKey);
        return Status::OK();
    });
    auto targetAApi = std::make_shared<FakeWorkerMasterOCApi>(localAddress_);
    targetAApi->SetCreateMultiMetaHandler([&](master::CreateMultiMetaReqPb &request,
                                              master::CreateMultiMetaRspPb &response) {
        EXPECT_TRUE(request.redirect());
        EXPECT_EQ(request.metas_size(), 1);
        EXPECT_EQ(request.metas(0).object_key(), targetAKey);
        response.set_version(101);
        return Status::OK();
    });
    auto targetBApi = std::make_shared<FakeWorkerMasterOCApi>(localAddress_);
    targetBApi->SetCreateMultiMetaHandler([&](master::CreateMultiMetaReqPb &request,
                                              master::CreateMultiMetaRspPb &response) {
        EXPECT_TRUE(request.redirect());
        EXPECT_EQ(request.metas_size(), 2);
        EXPECT_EQ(request.metas(0).object_key(), targetBKey);
        EXPECT_EQ(request.metas(1).object_key(), existingKey);
        response.set_version(102);
        response.add_existing_object_keys(existingKey);
        return Status::OK();
    });
    auto apiManager = std::make_shared<FakeWorkerMasterApiManager>(localAddress_, metadataRoute_);
    apiManager->SetApi(targetAAddress, targetAApi);
    apiManager->SetApi(targetBAddress, targetBApi);
    WorkerOcServiceCrudParam param = MakeCrudParam(apiManager);
    auto memCpyThreadPool = std::make_shared<ThreadPool>(1);
    auto notifyThreadPool = std::make_shared<ThreadPool>(1);
    WorkerOcServiceMultiPublishImpl multiPublish(param, memCpyThreadPool, notifyThreadPool, requestAuthenticator_,
                                                 localAddress_);
    master::CreateMultiMetaReqPb request;
    request.set_redirect(true);
    request.add_metas()->set_object_key(localKey);
    request.add_metas()->set_object_key(targetAKey);
    request.add_metas()->set_object_key(targetBKey);
    request.add_metas()->set_object_key(existingKey);
    master::CreateMultiMetaRspPb response;
    std::unordered_map<std::string, uint64_t> versionsByKey;

    DS_ASSERT_OK(multiPublish.RetryCreateMultiMetaForTest(sourceApi, request, response, versionsByKey));

    ASSERT_EQ(sourceApi->CreateMultiMetaRequests().size(), 2U);
    EXPECT_TRUE(sourceApi->CreateMultiMetaRequests()[0].redirect());
    EXPECT_TRUE(sourceApi->CreateMultiMetaRequests()[1].redirect());
    EXPECT_EQ(targetAApi->CreateMultiMetaRequests().size(), 1U);
    EXPECT_EQ(targetBApi->CreateMultiMetaRequests().size(), 1U);
    ASSERT_EQ(response.existing_object_keys_size(), 1);
    EXPECT_EQ(response.existing_object_keys(0), existingKey);
    EXPECT_EQ(versionsByKey.at(localKey), 100U);
    EXPECT_EQ(versionsByKey.at(targetAKey), 101U);
    EXPECT_EQ(versionsByKey.at(targetBKey), 102U);
    EXPECT_EQ(versionsByKey.count(existingKey), 0U);
}

TEST_F(WorkerOcServiceImplTest, MultiPublishCreateMultiMetaPreservesSuccessAcrossCapacityRejection)
{
    ScopedRequestContext requestContext;
    const HostPort targetAddress("127.0.0.1", 18483);
    const std::string localKey = "capacity-local-key";
    const std::string targetKey = "capacity-target-key";
    auto sourceApi = std::make_shared<FakeWorkerMasterOCApi>(localAddress_);
    auto targetApi = std::make_shared<FakeWorkerMasterOCApi>(localAddress_);
    auto apiManager = std::make_shared<FakeWorkerMasterApiManager>(localAddress_, metadataRoute_);
    apiManager->SetApi(targetAddress, targetApi);
    WorkerOcServiceCrudParam param = MakeCrudParam(apiManager);
    auto memCpyThreadPool = std::make_shared<ThreadPool>(1);
    auto notifyThreadPool = std::make_shared<ThreadPool>(1);
    WorkerOcServiceMultiPublishImpl multiPublish(param, memCpyThreadPool, notifyThreadPool, requestAuthenticator_,
                                                 localAddress_);
    for (const bool rejectLocal : { false, true }) {
        SCOPED_TRACE(rejectLocal);
        GetRequestContext()->reqTimeoutDuration.Init(K_META_MOVING_RETRY_TIMEOUT_MS);
        const std::string &failedKey = rejectLocal ? localKey : targetKey;
        const std::string &successKey = rejectLocal ? targetKey : localKey;
        // The real master contract validates ownership per key even when redirect=true: a batch is answered
        // with redirect info only for keys this node does not own. The source owns localKey and redirects
        // targetKey; the target owns targetKey. (A responder that always redirected on redirect=true would
        // contradict that contract and make every hop loop.)
        auto sourceHandler = [&](master::CreateMultiMetaReqPb &request, master::CreateMultiMetaRspPb &response) {
            bool hasTargetKey = false;
            for (const auto &meta : request.metas()) {
                hasTargetKey = hasTargetKey || meta.object_key() == targetKey;
            }
            if (request.redirect() && hasTargetKey) {
                auto *info = response.add_info();
                info->set_redirect_meta_address(targetAddress.ToString());
                info->add_change_meta_ids(targetKey);
                return Status::OK();
            }
            EXPECT_EQ(request.metas_size(), 1);
            if (request.metas(0).object_key() == failedKey) {
                response.add_failed_object_keys(failedKey);
                response.mutable_last_rc()->set_error_code(K_OUT_OF_MEMORY);
                response.mutable_last_rc()->set_error_msg("Metadata capacity exceeded");
            } else {
                EXPECT_EQ(request.metas(0).object_key(), successKey);
                response.set_version(42);
                response.mutable_last_rc()->set_error_code(K_OK);
            }
            return Status::OK();
        };
        auto targetHandler = [&](master::CreateMultiMetaReqPb &request, master::CreateMultiMetaRspPb &response) {
            EXPECT_EQ(request.metas_size(), 1);
            if (request.metas(0).object_key() == failedKey) {
                response.add_failed_object_keys(failedKey);
                response.mutable_last_rc()->set_error_code(K_OUT_OF_MEMORY);
                response.mutable_last_rc()->set_error_msg("Metadata capacity exceeded");
            } else {
                EXPECT_EQ(request.metas(0).object_key(), successKey);
                response.set_version(42);
                response.mutable_last_rc()->set_error_code(K_OK);
            }
            return Status::OK();
        };
        sourceApi->SetCreateMultiMetaHandler(sourceHandler);
        targetApi->SetCreateMultiMetaHandler(targetHandler);
        master::CreateMultiMetaReqPb request;
        request.set_redirect(true);
        request.add_metas()->set_object_key(localKey);
        request.add_metas()->set_object_key(targetKey);
        master::CreateMultiMetaRspPb response;
        std::unordered_map<std::string, uint64_t> versionsByKey;
        DS_ASSERT_OK(multiPublish.RetryCreateMultiMetaForTest(sourceApi, request, response, versionsByKey));
        ASSERT_EQ(response.failed_object_keys_size(), 1);
        EXPECT_EQ(response.failed_object_keys(0), failedKey);
        EXPECT_EQ(response.last_rc().error_code(), K_OUT_OF_MEMORY);
        EXPECT_EQ(response.last_rc().error_msg(), "Metadata capacity exceeded");
        ASSERT_EQ(versionsByKey.size(), 1U);
        EXPECT_EQ(versionsByKey.at(successKey), 42U);
        EXPECT_TRUE(response.existing_object_keys().empty());
    }
}

TEST_F(WorkerOcServiceImplTest, MultiPublishCreateMultiMetaRetriesTargetWhenMoving)
{
    ScopedRequestContext requestContext;
    GetRequestContext()->reqTimeoutDuration.Init(K_META_MOVING_RETRY_TIMEOUT_MS);
    const HostPort targetAddress("127.0.0.1", 18483);
    const std::string objectKey = "scale-out-target-moving-key";
    auto sourceApi = std::make_shared<FakeWorkerMasterOCApi>(localAddress_);
    sourceApi->SetCreateMultiMetaHandler([&targetAddress, &objectKey](master::CreateMultiMetaReqPb &,
                                                                      master::CreateMultiMetaRspPb &response) {
        auto *info = response.add_info();
        info->set_redirect_meta_address(targetAddress.ToString());
        info->add_change_meta_ids(objectKey);
        return Status::OK();
    });
    auto targetApi = std::make_shared<FakeWorkerMasterOCApi>(localAddress_);
    int targetCallCount = 0;
    targetApi->SetCreateMultiMetaHandler([&targetCallCount](master::CreateMultiMetaReqPb &request,
                                                            master::CreateMultiMetaRspPb &response) {
        EXPECT_TRUE(request.redirect());
        if (++targetCallCount == 1) {
            response.set_meta_is_moving(true);
            return Status::OK();
        }
        response.set_version(44);
        return Status::OK();
    });
    auto apiManager = std::make_shared<FakeWorkerMasterApiManager>(localAddress_, metadataRoute_);
    apiManager->SetApi(targetAddress, targetApi);
    WorkerOcServiceCrudParam param = MakeCrudParam(apiManager);
    auto memCpyThreadPool = std::make_shared<ThreadPool>(1);
    auto notifyThreadPool = std::make_shared<ThreadPool>(1);
    WorkerOcServiceMultiPublishImpl multiPublish(param, memCpyThreadPool, notifyThreadPool, requestAuthenticator_,
                                                 localAddress_);
    master::CreateMultiMetaReqPb request;
    request.set_redirect(true);
    request.add_metas()->set_object_key(objectKey);
    master::CreateMultiMetaRspPb response;
    std::unordered_map<std::string, uint64_t> versionsByKey;

    DS_ASSERT_OK(multiPublish.RetryCreateMultiMetaForTest(sourceApi, request, response, versionsByKey));

    EXPECT_EQ(sourceApi->CreateMultiMetaRequests().size(), 1U);
    EXPECT_EQ(targetApi->CreateMultiMetaRequests().size(), 2U);
    EXPECT_EQ(versionsByKey.at(objectKey), 44U);
}

TEST_F(WorkerOcServiceImplTest, MultiPublishCreateMultiMetaRetriesWholeBatchWhenMoving)
{
    ScopedRequestContext requestContext;
    GetRequestContext()->reqTimeoutDuration.Init(K_META_MOVING_RETRY_TIMEOUT_MS);
    const std::string firstKey = "scale-out-moving-first";
    const std::string secondKey = "scale-out-moving-second";
    auto sourceApi = std::make_shared<FakeWorkerMasterOCApi>(localAddress_);
    int callCount = 0;
    sourceApi->SetCreateMultiMetaHandler([&callCount](master::CreateMultiMetaReqPb &request,
                                                      master::CreateMultiMetaRspPb &response) {
        ++callCount;
        if (callCount == 1) {
            response.set_meta_is_moving(true);
            return Status::OK();
        }
        EXPECT_TRUE(request.redirect());
        response.set_version(43);
        return Status::OK();
    });
    WorkerOcServiceCrudParam param = MakeCrudParam();
    auto memCpyThreadPool = std::make_shared<ThreadPool>(1);
    auto notifyThreadPool = std::make_shared<ThreadPool>(1);
    WorkerOcServiceMultiPublishImpl multiPublish(param, memCpyThreadPool, notifyThreadPool, requestAuthenticator_,
                                                 localAddress_);
    master::CreateMultiMetaReqPb request;
    request.set_redirect(true);
    request.add_metas()->set_object_key(firstKey);
    request.add_metas()->set_object_key(secondKey);
    master::CreateMultiMetaRspPb response;
    std::unordered_map<std::string, uint64_t> versionsByKey;

    DS_ASSERT_OK(multiPublish.RetryCreateMultiMetaForTest(sourceApi, request, response, versionsByKey));

    EXPECT_EQ(sourceApi->CreateMultiMetaRequests().size(), 2U);
    EXPECT_EQ(sourceApi->CreateMultiMetaRequests()[1].metas_size(), 2);
    EXPECT_TRUE(versionsByKey.empty());
}

TEST_F(WorkerOcServiceImplTest, MultiPublishCreateMultiMetaReDispatchesUnexecutedSubRequestOnNestedRedirect)
{
    ScopedRequestContext requestContext;
    GetRequestContext()->reqTimeoutDuration.Init(K_META_MOVING_RETRY_TIMEOUT_MS);
    const HostPort targetAddress("127.0.0.1", 18483);
    const HostPort pendingAddress("127.0.0.1", 18485);
    const std::string localKey = "scale-out-nested-local-key";
    const std::string pendingKey = "scale-out-nested-pending-key";
    auto sourceApi = std::make_shared<FakeWorkerMasterOCApi>(localAddress_);
    sourceApi->SetCreateMultiMetaHandler([&](master::CreateMultiMetaReqPb &request,
                                              master::CreateMultiMetaRspPb &response) {
        EXPECT_TRUE(request.redirect());
        auto *info = response.add_info();
        info->set_redirect_meta_address(targetAddress.ToString());
        info->add_change_meta_ids(localKey);
        info->add_change_meta_ids(pendingKey);
        return Status::OK();
    });
    // Real master contract: any redirect info in a sub-request means the WHOLE sub-request was not
    // executed (default version 0, no per-key successes). Here the target keeps one key for itself and
    // re-directs the other one.
    auto targetApi = std::make_shared<FakeWorkerMasterOCApi>(localAddress_);
    targetApi->SetCreateMultiMetaHandler([&](master::CreateMultiMetaReqPb &request,
                                              master::CreateMultiMetaRspPb &response) {
        EXPECT_TRUE(request.redirect());
        if (request.metas_size() == 2) {
            auto *info = response.add_info();
            info->set_redirect_meta_address(pendingAddress.ToString());
            info->add_change_meta_ids(pendingKey);
            return Status::OK();
        }
        EXPECT_EQ(request.metas_size(), 1);
        EXPECT_EQ(request.metas(0).object_key(), localKey);
        response.set_version(7);
        return Status::OK();
    });
    auto pendingApi = std::make_shared<FakeWorkerMasterOCApi>(localAddress_);
    pendingApi->SetCreateMultiMetaHandler([&](master::CreateMultiMetaReqPb &request,
                                               master::CreateMultiMetaRspPb &response) {
        EXPECT_TRUE(request.redirect());
        EXPECT_EQ(request.metas_size(), 1);
        EXPECT_EQ(request.metas(0).object_key(), pendingKey);
        response.set_version(8);
        return Status::OK();
    });
    auto apiManager = std::make_shared<FakeWorkerMasterApiManager>(localAddress_, metadataRoute_);
    apiManager->SetApi(targetAddress, targetApi);
    apiManager->SetApi(pendingAddress, pendingApi);
    WorkerOcServiceCrudParam param = MakeCrudParam(apiManager);
    auto memCpyThreadPool = std::make_shared<ThreadPool>(1);
    auto notifyThreadPool = std::make_shared<ThreadPool>(1);
    WorkerOcServiceMultiPublishImpl multiPublish(param, memCpyThreadPool, notifyThreadPool, requestAuthenticator_,
                                                 localAddress_);
    master::CreateMultiMetaReqPb request;
    request.set_redirect(true);
    request.add_metas()->set_object_key(localKey);
    request.add_metas()->set_object_key(pendingKey);
    master::CreateMultiMetaRspPb response;
    std::unordered_map<std::string, uint64_t> versionsByKey;

    DS_ASSERT_OK(multiPublish.RetryCreateMultiMetaForTest(sourceApi, request, response, versionsByKey));

    // The unexecuted sub-request was re-dispatched with redirect=true so the target re-evaluated ownership:
    // the kept key executed locally at the target and the redirected key executed at its new home. Both keys
    // have non-zero results and no leftover redirect info reports an unexecuted key as successful.
    EXPECT_EQ(targetApi->CreateMultiMetaRequests().size(), 2U);
    EXPECT_TRUE(targetApi->CreateMultiMetaRequests()[0].redirect());
    EXPECT_TRUE(targetApi->CreateMultiMetaRequests()[1].redirect());
    EXPECT_EQ(pendingApi->CreateMultiMetaRequests().size(), 1U);
    EXPECT_EQ(versionsByKey.at(localKey), 7U);
    EXPECT_EQ(versionsByKey.at(pendingKey), 8U);
    EXPECT_EQ(response.info_size(), 0);
}

// Reviewer scenario: partition A's sub-request commits first, then partition B exhausts the redirect hop
// budget. A's confirmed version must be kept (exactly one execution, payload preserved) and only B is
// retried; replaying A would answer NX with existing and roll back locally-committed payload data. B's
// retry request must also carry B's own blob sizes: its pending index (0) differs from its original index
// (1), so a request built from the pending index would read A's device layout.
TEST_F(WorkerOcServiceImplTest, MultiPublishCreateMultiMetaPreservesConfirmedKeysWhenHopsExhausted)
{
    ScopedRequestContext requestContext;
    GetRequestContext()->reqTimeoutDuration.Init(K_META_MOVING_RETRY_TIMEOUT_MS);
    const HostPort sourceAddress("127.0.0.1", 18481);
    const HostPort targetAddress("127.0.0.1", 18483);
    const std::string confirmedKey = "scale-in-confirmed-partition-key";
    const std::string pendingKey = "scale-in-hop-exhausted-partition-key";
    placement_.SetOwner(confirmedKey, sourceAddress);
    placement_.SetOwner(pendingKey, sourceAddress);
    AddObject(confirmedKey);
    AddObject(pendingKey);
    std::vector<std::shared_ptr<SafeObjType>> entries;
    for (const auto &key : { confirmedKey, pendingKey }) {
        std::shared_ptr<SafeObjType> entry;
        DS_ASSERT_OK(objectTable_->Get(key, entry));
        entries.emplace_back(std::move(entry));
    }
    auto sourceApi = std::make_shared<FakeWorkerMasterOCApi>(localAddress_);
    sourceApi->SetCreateMultiMetaHandler([&](master::CreateMultiMetaReqPb &request,
                                              master::CreateMultiMetaRspPb &response) {
        EXPECT_TRUE(request.redirect());
        if (request.metas_size() == 2) {
            auto *info = response.add_info();
            info->set_redirect_meta_address(targetAddress.ToString());
            info->add_change_meta_ids(pendingKey);
            return Status::OK();
        }
        EXPECT_EQ(request.metas_size(), 1);
        if (request.metas(0).object_key() == confirmedKey) {
            response.set_version(100);
        } else {
            response.set_version(200);
        }
        return Status::OK();
    });
    auto targetApi = std::make_shared<FakeWorkerMasterOCApi>(localAddress_);
    targetApi->SetCreateMultiMetaHandler([&](master::CreateMultiMetaReqPb &request,
                                              master::CreateMultiMetaRspPb &response) {
        EXPECT_EQ(request.metas_size(), 1);
        EXPECT_EQ(request.metas(0).object_key(), pendingKey);
        auto *info = response.add_info();
        info->set_redirect_meta_address(targetAddress.ToString());
        info->add_change_meta_ids(pendingKey);
        return Status::OK();
    });
    auto apiManager = std::make_shared<FakeWorkerMasterApiManager>(localAddress_, metadataRoute_);
    apiManager->SetApi(sourceAddress, sourceApi);
    apiManager->SetApi(targetAddress, targetApi);
    WorkerOcServiceCrudParam param = MakeCrudParam(apiManager);
    auto memCpyThreadPool = std::make_shared<ThreadPool>(1);
    auto notifyThreadPool = std::make_shared<ThreadPool>(1);
    WorkerOcServiceMultiPublishImpl multiPublish(param, memCpyThreadPool, notifyThreadPool, requestAuthenticator_,
                                                 localAddress_);
    MultiPublishReqPb pubReq;
    auto *confirmedInfo = pubReq.add_object_info();
    confirmedInfo->set_object_key(confirmedKey);
    confirmedInfo->add_blob_sizes(8);
    auto *pendingInfo = pubReq.add_object_info();
    pendingInfo->set_object_key(pendingKey);
    pendingInfo->add_blob_sizes(32);
    const std::vector<std::string> objectKeys{ confirmedKey, pendingKey };
    master::CreateMultiMetaRspPb totalResp;
    std::vector<uint64_t> versions(objectKeys.size(), 0);

    DS_ASSERT_OK(multiPublish.CreateMultiMetaToDistributedMasterNtxForTest(objectKeys, entries, { 0, 1 }, pubReq,
                                                                           totalResp, versions));

    const auto sourceRequests = sourceApi->CreateMultiMetaRequests();
    ASSERT_EQ(sourceRequests.size(), 3U);
    EXPECT_EQ(sourceRequests[0].metas_size(), 2);
    EXPECT_EQ(sourceRequests[1].metas_size(), 1);
    EXPECT_EQ(sourceRequests[1].metas(0).object_key(), confirmedKey);
    ASSERT_EQ(sourceRequests[1].metas(0).device_info().blob_sizes_size(), 1);
    EXPECT_EQ(sourceRequests[1].metas(0).device_info().blob_sizes(0), 8U);
    EXPECT_EQ(sourceRequests[2].metas_size(), 1);
    EXPECT_EQ(sourceRequests[2].metas(0).object_key(), pendingKey);
    ASSERT_EQ(sourceRequests[2].metas(0).device_info().blob_sizes_size(), 1);
    EXPECT_EQ(sourceRequests[2].metas(0).device_info().blob_sizes(0), 32U);
    EXPECT_GE(targetApi->CreateMultiMetaRequests().size(), 2U);
    EXPECT_EQ(versions[0], 100U);
    EXPECT_EQ(versions[1], 200U);
    EXPECT_EQ(totalResp.failed_object_keys_size(), 0);
    EXPECT_EQ(totalResp.existing_object_keys_size(), 0);
}

TEST_F(WorkerOcServiceImplTest, SingleMetaMovingWithoutRedirectInfoRetries)
{
    ScopedRequestContext requestContext;
    GetRequestContext()->reqTimeoutDuration.Init(K_META_MOVING_RETRY_TIMEOUT_MS);
    master::CreateMetaReqPb request;
    master::CreateMetaRspPb response;
    std::shared_ptr<worker::WorkerMasterOCApi> masterApi;
    size_t rpcCalls = 0;
    std::function<Status(master::CreateMetaReqPb &, master::CreateMetaRspPb &)> invoke =
        [&rpcCalls](master::CreateMetaReqPb &, master::CreateMetaRspPb &rsp) {
            ++rpcCalls;
            if (rpcCalls == 1) {
                rsp.set_meta_is_moving(true);
            } else {
                rsp.set_version(K_META_MOVING_SUCCESS_VERSION);
            }
            return Status::OK();
        };

    DS_ASSERT_OK(deleteProc_->RedirectRetryWhenMetaMoving(request, response, masterApi, invoke));

    EXPECT_EQ(rpcCalls, K_EXPECTED_META_MOVING_RPC_CALLS);
    EXPECT_EQ(response.version(), K_META_MOVING_SUCCESS_VERSION);
}

TEST_F(WorkerOcServiceImplTest, BatchMetaMovingWithoutRedirectInfoRetries)
{
    ScopedRequestContext requestContext;
    GetRequestContext()->reqTimeoutDuration.Init(K_META_MOVING_RETRY_TIMEOUT_MS);
    master::DeleteAllCopyMetaReqPb request;
    master::DeleteAllCopyMetaRspPb response;
    size_t rpcCalls = 0;
    std::function<Status(master::DeleteAllCopyMetaReqPb &, master::DeleteAllCopyMetaRspPb &)> invoke =
        [&rpcCalls](master::DeleteAllCopyMetaReqPb &, master::DeleteAllCopyMetaRspPb &rsp) {
            ++rpcCalls;
            rsp.set_meta_is_moving(rpcCalls == 1);
            return Status::OK();
        };

    DS_ASSERT_OK(WorkerOcServiceCrudCommonApi::RedirectRetryWhenMetasMoving(request, response, invoke));

    EXPECT_EQ(rpcCalls, K_EXPECTED_META_MOVING_RPC_CALLS);
    EXPECT_FALSE(response.meta_is_moving());
}

TEST_F(WorkerOcServiceImplTest, MetaMovingLocalDeadlineWithoutRpcNeverObservesPeer)
{
    // The delete-path observer lives inside the single-RPC lambda: with the request budget
    // already exhausted the retry helper returns a local deadline before any RPC is sent, so no
    // peer failure evidence can be recorded for the target.
    ScopedRequestContext requestContext;
    GetRequestContext()->reqTimeoutDuration.Init(0);
    master::DeleteAllCopyMetaReqPb request;
    master::DeleteAllCopyMetaRspPb response;
    size_t rpcCalls = 0;
    std::function<Status(master::DeleteAllCopyMetaReqPb &, master::DeleteAllCopyMetaRspPb &)> invoke =
        [&rpcCalls](master::DeleteAllCopyMetaReqPb &, master::DeleteAllCopyMetaRspPb &rsp) {
            ++rpcCalls;
            rsp.set_meta_is_moving(false);
            return Status::OK();
        };

    const auto rc = WorkerOcServiceCrudCommonApi::RedirectRetryWhenMetasMoving(request, response, invoke);

    EXPECT_EQ(rc.GetCode(), K_RPC_DEADLINE_EXCEEDED);
    EXPECT_EQ(rpcCalls, 0U);
}

TEST_F(WorkerOcServiceImplTest, MetaMovingLocalDeadlineAfterAnsweredRpcsObservesOnlySuccesses)
{
    // Every RPC in the meta-moving loop is fully answered (transport OK), so per-RPC
    // observation records only successes; the trailing local deadline is not peer failure.
    ScopedRequestContext requestContext;
    GetRequestContext()->reqTimeoutDuration.Init(20);
    master::DeleteAllCopyMetaReqPb request;
    master::DeleteAllCopyMetaRspPb response;
    size_t rpcCalls = 0;
    std::function<Status(master::DeleteAllCopyMetaReqPb &, master::DeleteAllCopyMetaRspPb &)> invoke =
        [&rpcCalls](master::DeleteAllCopyMetaReqPb &, master::DeleteAllCopyMetaRspPb &rsp) {
            ++rpcCalls;
            rsp.set_meta_is_moving(true);
            return Status::OK();
        };

    const auto rc = WorkerOcServiceCrudCommonApi::RedirectRetryWhenMetasMoving(request, response, invoke);

    EXPECT_EQ(rc.GetCode(), K_RPC_DEADLINE_EXCEEDED);
    EXPECT_GE(rpcCalls, 1U);
}

TEST_F(WorkerOcServiceImplTest, DeleteEntryZeroRpcBudgetNeverObservesPeer)
{
    const HostPort peer("127.0.0.1", 18499);
    TestDistributedTopology topology(localAddress_, peer);
    DS_ASSERT_OK(topology.InitStatus());
    const std::string key = "delete-entry-zero-budget";
    topology.SetOwner(key, localAddress_);
    auto api = std::make_shared<FakeWorkerMasterOCApi>(localAddress_);
    size_t rpcCalls = 0;
    api->SetDeleteAllCopyMetaHandler([&](master::DeleteAllCopyMetaReqPb &, master::DeleteAllCopyMetaRspPb &) {
        ++rpcCalls;
        return Status::OK();
    });
    auto apiManager = std::make_shared<FakeWorkerMasterApiManager>(localAddress_, *topology.Route());
    apiManager->SetApi(api);
    std::vector<std::pair<HostPort, Status>> observations;
    auto param = MakeCrudParam(apiManager, topology.Route(), topology.EndpointPolicy(),
                               [&observations](const HostPort &target, const std::string &, const Status &status) {
                                   observations.emplace_back(target, status);
                               });
    WorkerOcServiceDeleteImpl deleteImpl(param, nullptr, localAddress_, nullptr);

    ScopedRequestContext context;
    GetRequestContext()->reqTimeoutDuration.Init(0);
    std::unordered_set<std::string> failedKeys;
    const auto rc = deleteImpl.DeleteAllCopyMetaFromMaster({ key }, failedKeys);

    EXPECT_EQ(rc.GetCode(), K_RPC_DEADLINE_EXCEEDED);
    EXPECT_EQ(rpcCalls, 0U);
    EXPECT_TRUE(observations.empty());
    EXPECT_EQ(failedKeys.count(key), 1U);
}

TEST_F(WorkerOcServiceImplTest, DeleteEntryMovingLoopUntilDeadlineObservesOnlySuccesses)
{
    const HostPort peer("127.0.0.1", 18499);
    TestDistributedTopology topology(localAddress_, peer);
    DS_ASSERT_OK(topology.InitStatus());
    const std::string key = "delete-entry-moving-deadline";
    topology.SetOwner(key, localAddress_);
    auto api = std::make_shared<FakeWorkerMasterOCApi>(localAddress_);
    size_t rpcCalls = 0;
    api->SetDeleteAllCopyMetaHandler([&](master::DeleteAllCopyMetaReqPb &, master::DeleteAllCopyMetaRspPb &rsp) {
        ++rpcCalls;
        rsp.set_meta_is_moving(true);
        return Status::OK();
    });
    auto apiManager = std::make_shared<FakeWorkerMasterApiManager>(localAddress_, *topology.Route());
    apiManager->SetApi(api);
    std::vector<std::pair<HostPort, Status>> observations;
    auto param = MakeCrudParam(apiManager, topology.Route(), topology.EndpointPolicy(),
                               [&observations](const HostPort &target, const std::string &, const Status &status) {
                                   observations.emplace_back(target, status);
                               });
    WorkerOcServiceDeleteImpl deleteImpl(param, nullptr, localAddress_, nullptr);

    ScopedRequestContext context;
    GetRequestContext()->reqTimeoutDuration.Init(20);
    std::unordered_set<std::string> failedKeys;
    const auto rc = deleteImpl.DeleteAllCopyMetaFromMaster({ key }, failedKeys);

    EXPECT_EQ(rc.GetCode(), K_RPC_DEADLINE_EXCEEDED);
    ASSERT_GE(rpcCalls, 1U);
    ASSERT_EQ(observations.size(), rpcCalls);
    for (const auto &observation : observations) {
        EXPECT_EQ(observation.first, localAddress_);
        EXPECT_TRUE(observation.second.IsOk());
    }
}

TEST_F(WorkerOcServiceImplTest, DeleteEntryUnavailableAttemptObservesRealTransportFailure)
{
    const HostPort peer("127.0.0.1", 18499);
    TestDistributedTopology topology(localAddress_, peer);
    DS_ASSERT_OK(topology.InitStatus());
    const std::string key = "delete-entry-unavailable";
    topology.SetOwner(key, localAddress_);
    auto api = std::make_shared<FakeWorkerMasterOCApi>(localAddress_);
    size_t rpcCalls = 0;
    api->SetDeleteAllCopyMetaHandler([&](master::DeleteAllCopyMetaReqPb &, master::DeleteAllCopyMetaRspPb &) {
        ++rpcCalls;
        return Status(K_RPC_UNAVAILABLE, "peer unreachable");
    });
    auto apiManager = std::make_shared<FakeWorkerMasterApiManager>(localAddress_, *topology.Route());
    apiManager->SetApi(api);
    std::vector<std::pair<HostPort, Status>> observations;
    auto param = MakeCrudParam(apiManager, topology.Route(), topology.EndpointPolicy(),
                               [&observations](const HostPort &target, const std::string &, const Status &status) {
                                   observations.emplace_back(target, status);
                               });
    WorkerOcServiceDeleteImpl deleteImpl(param, nullptr, localAddress_, nullptr);

    ScopedRequestContext context;
    GetRequestContext()->reqTimeoutDuration.Init(5'000);
    std::unordered_set<std::string> failedKeys;
    const auto rc = deleteImpl.DeleteAllCopyMetaFromMaster({ key }, failedKeys);

    EXPECT_EQ(rc.GetCode(), K_RPC_UNAVAILABLE);
    EXPECT_EQ(rpcCalls, 1U);
    ASSERT_EQ(observations.size(), 1U);
    EXPECT_EQ(observations.front().first, localAddress_);
    EXPECT_EQ(observations.front().second.GetCode(), K_RPC_UNAVAILABLE);
}

TEST_F(WorkerOcServiceImplTest, DeleteEntryInnerBudgetGateRejectsBeforeTransport)
{
    const HostPort peer("127.0.0.1", 18499);
    TestDistributedTopology topology(localAddress_, peer);
    DS_ASSERT_OK(topology.InitStatus());
    const std::string key = "delete-entry-inner-gate";
    topology.SetOwner(key, localAddress_);
    // The real remote API is injected so the production CHECK_AND_SET_TIMEOUT gate runs. No Init
    // is needed: an inner budget rejection never touches the brpc session.
    auto realApi = std::make_shared<worker::WorkerRemoteMasterOCApi>(localAddress_, localAddress_);
    auto apiManager = std::make_shared<FakeWorkerMasterApiManager>(localAddress_, *topology.Route());
    apiManager->SetApi(realApi);
    std::vector<std::pair<HostPort, Status>> observations;
    auto param = MakeCrudParam(apiManager, topology.Route(), topology.EndpointPolicy(),
                               [&observations](const HostPort &target, const std::string &, const Status &status) {
                                   observations.emplace_back(target, status);
                               });
    WorkerOcServiceDeleteImpl deleteImpl(param, nullptr, localAddress_, nullptr);

    // The outer retry budget admits one attempt; the injected delay then burns the remaining time
    // between admission and the inner gate, so the inner CHECK must reject with zero transport.
    ScopedRequestContext context;
    GetRequestContext()->reqTimeoutDuration.Init(3);
    constexpr char injectPoint[] = "rpc_util.retry_on_error_before_func";
    ASSERT_TRUE(inject::Set(injectPoint, "sleep(20)").IsOk());
    Raii clearInject([&] { (void)inject::Clear(injectPoint); });
    std::unordered_set<std::string> failedKeys;
    const auto rc = deleteImpl.DeleteAllCopyMetaFromMaster({ key }, failedKeys);

    EXPECT_EQ(rc.GetCode(), K_RPC_DEADLINE_EXCEEDED);
    // The inner gate's own message proves the rejection happened at the transport boundary rather
    // than in the outer retry helper (which reports a bare "Rpc timeout").
    EXPECT_NE(rc.GetMsg().find("Request timeout"), std::string::npos) << rc.ToString();
    EXPECT_TRUE(observations.empty());
}

TEST_F(WorkerOcServiceImplTest, DeleteEntryPostDeadlineSuccessObservesTransportSuccess)
{
    const int port = GetFreeTcpPort();
    ASSERT_GT(port, 0);
    const HostPort masterAddress("127.0.0.1", port);
    auto masterService = std::make_unique<FakeMasterOCServiceForDeadlineTest>();
    auto masterAdapter = std::make_unique<master::MasterOCServiceBrpcAdapter>(*masterService);
    RpcServer::Builder builder;
    std::unique_ptr<RpcServer> server;
    DS_ASSERT_OK(builder.SetBrpcAddr("127.0.0.1", port).Init(server));
    DS_ASSERT_OK(server->AddBrpcService(masterAdapter.get()));
    DS_ASSERT_OK(server->StartBrpcServer("127.0.0.1", port));
    Raii stopServer([&] {
        server->StopBrpcServer();
        server.reset();
        masterAdapter.reset();
        masterService.reset();
    });

    const HostPort peer("127.0.0.1", 18499);
    TestDistributedTopology topology(localAddress_, peer);
    DS_ASSERT_OK(topology.InitStatus());
    const std::string key = "delete-entry-post-deadline-success";
    topology.SetOwner(key, localAddress_);
    // The unit-test binary never boots a real worker server, so the stub cache must be initialized
    // before the remote API can resolve its generated stub.
    DS_ASSERT_OK(RpcStubCacheMgr::Instance().Init(16, localAddress_));
    // The real remote API goes through the generated stub, which is the only path that can hit a
    // successful transport reply followed by a local post-call ApiDeadline miss.
    auto realApi = std::make_shared<worker::WorkerRemoteMasterOCApi>(masterAddress, localAddress_);
    DS_ASSERT_OK(realApi->Init());
    auto apiManager = std::make_shared<FakeWorkerMasterApiManager>(localAddress_, *topology.Route());
    apiManager->SetApi(realApi);
    std::vector<std::pair<HostPort, Status>> observations;
    auto param = MakeCrudParam(apiManager, topology.Route(), topology.EndpointPolicy(),
                               [&observations](const HostPort &target, const std::string &, const Status &status) {
                                   observations.emplace_back(target, status);
                               });
    WorkerOcServiceDeleteImpl deleteImpl(param, nullptr, localAddress_, nullptr);

    // The request budget admits the RPC, but the per-request ApiDeadline is already gone by the
    // time the reply lands, so the API must still report a deadline to business code.
    ScopedRequestContext context;
    GetRequestContext()->reqTimeoutDuration.Init(100);
    ApiDeadlineGuard deadlineGuard(1);
    std::unordered_set<std::string> failedKeys;
    const auto rc = deleteImpl.DeleteAllCopyMetaFromMaster({ key }, failedKeys);

    EXPECT_EQ(rc.GetCode(), K_RPC_DEADLINE_EXCEEDED);
    ASSERT_GE(masterService->CallCount(), 1U);
    ASSERT_FALSE(observations.empty());
    for (const auto &observation : observations) {
        EXPECT_EQ(observation.first, masterAddress);
        // The transport attempt succeeded even though the API returned a deadline: the observer
        // must see the real attempt result, not the post-deadline mapping.
        EXPECT_TRUE(observation.second.IsOk()) << observation.second.ToString();
    }
}

TEST_F(WorkerOcServiceImplTest, PayloadMetaMovingWithoutRedirectInfoRetries)
{
    ScopedRequestContext requestContext;
    GetRequestContext()->reqTimeoutDuration.Init(K_META_MOVING_RETRY_TIMEOUT_MS);
    master::QueryMetaReqPb request;
    master::QueryMetaRspPb response;
    std::vector<RpcMessage> payloads;
    size_t rpcCalls = 0;
    std::function<Status(master::QueryMetaReqPb &, master::QueryMetaRspPb &, std::vector<RpcMessage> &)> invoke =
        [&rpcCalls](master::QueryMetaReqPb &, master::QueryMetaRspPb &rsp, std::vector<RpcMessage> &) {
            ++rpcCalls;
            rsp.set_meta_is_moving(rpcCalls == 1);
            return Status::OK();
        };

    DS_ASSERT_OK(deleteProc_->RedirectRetryWhenMetasMoving(request, response, payloads, invoke));

    EXPECT_EQ(rpcCalls, K_EXPECTED_META_MOVING_RPC_CALLS);
    EXPECT_FALSE(response.meta_is_moving());
}

TEST_F(WorkerOcServiceImplTest, TestParallelClearData)
{
    std::vector<std::thread> threads;
    int threadCount = 5;
    int batchCount = 100;

    std::vector<std::string> objKeys{ "key1", "key2" };
    for (int i = 0; i < threadCount; i++) {
        threads.emplace_back([this, &objKeys, batchCount] {
            for (int n = 0; n < batchCount; n++) {
                dataClearImpl_->ClearObject(objKeys);
            }
        });
    }
    for (auto &t : threads) {
        t.join();
    }
    for (const auto &id : objKeys) {
        std::shared_ptr<SafeObjType> entry;
        auto rc = objectTable_->Get(id, entry);
        ASSERT_EQ(rc.GetCode(), K_NOT_FOUND);
    }
}

TEST_F(WorkerOcServiceImplTest, SyncDeleteNotificationPreservesNewerObjectVersion)
{
    ScopedRequestContext requestContext;
    GetRequestContext()->reqTimeoutDuration.Init(1'000);
    const std::string objectKey = "sync-delete-version-fence";
    constexpr uint64_t olderDeleteVersion = 100;
    constexpr uint64_t newerObjectVersion = 200;
    AddObject(objectKey, newerObjectVersion);

    DeleteObjectReqPb request;
    DeleteObjectRspPb response;
    request.add_object_keys(objectKey);
    request.add_versions(olderDeleteVersion);
    request.set_is_async(false);

    DS_ASSERT_OK(deleteProc_->DeleteCopyNotification(request, response));
    EXPECT_TRUE(response.failed_object_keys().empty());
    std::shared_ptr<SafeObjType> entry;
    DS_ASSERT_OK(objectTable_->Get(objectKey, entry));
    EXPECT_EQ((*entry)->GetCreateTime(), newerObjectVersion);
}

TEST_F(WorkerOcServiceImplTest, AsyncDeleteNotificationPreservesNewerObjectVersion)
{
    ScopedRequestContext requestContext;
    GetRequestContext()->reqTimeoutDuration.Init(1'000);
    const std::string objectKey = "async-delete-version-fence";
    constexpr uint64_t olderDeleteVersion = 100;
    constexpr uint64_t newerObjectVersion = 200;
    AddObject(objectKey, newerObjectVersion);

    DeleteObjectReqPb request;
    DeleteObjectRspPb response;
    request.add_object_keys(objectKey);
    request.add_versions(olderDeleteVersion);
    request.set_is_async(true);

    DS_ASSERT_OK(deleteProc_->DeleteCopyNotification(request, response));
    EXPECT_TRUE(response.failed_object_keys().empty());
    std::shared_ptr<SafeObjType> entry;
    DS_ASSERT_OK(objectTable_->Get(objectKey, entry));
    EXPECT_EQ((*entry)->GetCreateTime(), newerObjectVersion);

    DeleteObjectReqPb sameVersionRequest;
    DeleteObjectRspPb sameVersionResponse;
    sameVersionRequest.add_object_keys(objectKey);
    sameVersionRequest.add_versions(newerObjectVersion);
    sameVersionRequest.set_is_async(true);
    DS_ASSERT_OK(deleteProc_->DeleteCopyNotification(sameVersionRequest, sameVersionResponse));
    EXPECT_TRUE(sameVersionResponse.failed_object_keys().empty());
    EXPECT_EQ(objectTable_->Get(objectKey, entry).GetCode(), K_NOT_FOUND);
}

TEST_F(WorkerOcServiceImplTest, DeleteNotificationRejectsOversizedBatch)
{
    DeleteObjectReqPb request;
    DeleteObjectRspPb response;
    constexpr size_t oversizedBatch = 10'001;
    for (size_t i = 0; i < oversizedBatch; ++i) {
        request.add_object_keys(std::to_string(i));
        request.add_versions(i);
    }

    EXPECT_EQ(deleteProc_->DeleteCopyNotification(request, response).GetCode(), StatusCode::K_INVALID);
}

TEST_F(WorkerOcServiceImplTest, CleanupLocalStateForRejoinClearsLocalObjects)
{
    InitImplClearDataFlow();
    ASSERT_NE(impl_->gMigrateProc_, nullptr);
    AddObject("rejoin-object-1");
    AddObject("rejoin-object-2");

    DS_ASSERT_OK(impl_->CleanupLocalStateForRejoin(std::chrono::steady_clock::now() + std::chrono::seconds(1)));

    EXPECT_EQ(objectTable_->GetSize(), 0);
    EXPECT_TRUE(impl_->HasPendingRejoinCleanup());
    impl_->ReopenIncomingMigrationAdmissionAfterRejoin();
    EXPECT_FALSE(impl_->HasPendingRejoinCleanup());
    EXPECT_FALSE(impl_->gMigrateProc_->IsIncomingMigrationAdmissionClosed());
}

TEST_F(WorkerOcServiceImplTest, CleanupLocalStateForRejoinRespectsExpiredDeadline)
{
    InitImplClearDataFlow();
    AddObject("rejoin-deadline-object");

    const auto rc = impl_->CleanupLocalStateForRejoin(std::chrono::steady_clock::now() - std::chrono::milliseconds(1));

    EXPECT_EQ(rc.GetCode(), StatusCode::K_RPC_DEADLINE_EXCEEDED);
    EXPECT_EQ(objectTable_->GetSize(), 1);
}

TEST_F(WorkerOcServiceImplTest, CleanupLocalStateForRejoinDoesNotRebuildRefs)
{
    InitImplClearDataFlow();
    AddObject("rejoin-ref-object");
    AddWorkerRef("rejoin-ref-object");
    bool recoverMasterAppRefCalled = false;
    RecoverMasterAppRefEvent::GetInstance().AddSubscriber(
        kRecoverMasterAppRefSubscriber,
        [&recoverMasterAppRefCalled](const std::function<bool(const std::string &)> &, const std::string &) {
            recoverMasterAppRefCalled = true;
            return Status::OK();
        });

    DS_ASSERT_OK(impl_->CleanupLocalStateForRejoin(std::chrono::steady_clock::now() + std::chrono::seconds(1)));

    EXPECT_FALSE(recoverMasterAppRefCalled);
}

TEST_F(WorkerOcServiceImplTest, CleanupLocalStateForRejoinStopsWhenMetadataCleanupFails)
{
    InitImplClearDataFlow();
    AddObject("rejoin-metadata-failure-object");
    bool metadataCleanupCalled = false;
    impl_->RegisterLocalMetadataCleanupForRejoin([&metadataCleanupCalled] {
        metadataCleanupCalled = true;
        return Status(K_RUNTIME_ERROR, "metadata cleanup failed");
    });

    const auto rc = impl_->CleanupLocalStateForRejoin(std::chrono::steady_clock::now() + std::chrono::seconds(1));

    EXPECT_TRUE(metadataCleanupCalled);
    EXPECT_EQ(rc.GetCode(), StatusCode::K_RUNTIME_ERROR);
    EXPECT_EQ(objectTable_->GetSize(), 1);
    EXPECT_TRUE(impl_->HasPendingRejoinCleanup());
}

TEST_F(WorkerOcServiceImplTest, CleanupLocalStateForRejoinWaitsForOrdinaryRpcDrain)
{
    InitImplClearDataFlow();
    AddObject("rejoin-drain-object");
    BthreadReadGuard inFlightRequest(&impl_->reconFlag_);

    const auto rc = impl_->CleanupLocalStateForRejoin(std::chrono::steady_clock::now() + std::chrono::milliseconds(20));

    EXPECT_EQ(rc.GetCode(), StatusCode::K_RPC_DEADLINE_EXCEEDED);
    EXPECT_EQ(objectTable_->GetSize(), 1);
}

TEST_F(WorkerOcServiceImplTest, ReconciliationReturnsNotReadyWhenRejoinCleanupHoldsReconFlag)
{
    SetUnhealthy();
    BthreadWriteGuard cleanup(&impl_->reconFlag_);
    PushMetaToWorkerReqPb req;
    req.set_event_timestamp(1);

    const auto start = std::chrono::steady_clock::now();
    const auto rc = impl_->Reconciliation(req);
    const auto elapsed = std::chrono::duration_cast<std::chrono::milliseconds>(
        std::chrono::steady_clock::now() - start);

    EXPECT_EQ(rc.GetCode(), StatusCode::K_NOT_READY);
    EXPECT_LT(elapsed.count(), K_REJOIN_RECONCILIATION_LOCK_UPPER_BOUND_MS);
}

TEST_F(WorkerOcServiceImplTest, RestartReconciliationLockTimeoutIsRetryableBeforeStateChange)
{
    SetUnhealthy();
    impl_->reconciliationReady_.store(false, std::memory_order_release);
    BthreadWriteGuard busy(&impl_->reconFlag_);
    constexpr const char *expireWait = "WorkerOCServiceImpl.Reconciliation.ExpireLockWait";
    DS_ASSERT_OK(inject::Set(expireWait, "1*call()"));
    Raii clearInject([&] { (void)inject::Clear(expireWait); });

    PushMetaToWorkerReqPb req;
    req.set_event_timestamp(1);
    req.set_is_restart(true);
    req.set_source_address(localAddress_.ToString());
    const auto timestamp = impl_->timestamp_;
    EXPECT_EQ(impl_->Reconciliation(req).GetCode(), K_TRY_AGAIN);
    EXPECT_EQ(impl_->timestamp_, timestamp);
    EXPECT_TRUE(impl_->reconciledSources_.empty());
    EXPECT_EQ(impl_->numRecon_, 0);
    EXPECT_FALSE(impl_->reconciliationReady_.load());
}

class RestartReconciliationReceiver final : public MasterWorkerOCServiceImpl {
public:
    using MasterWorkerOCServiceImpl::MasterWorkerOCServiceImpl;
    ~RestartReconciliationReceiver() override = default;

    MOCK_METHOD(Status, PushMetaToWorker, (const PushMetaToWorkerReqPb &, PushMetaToWorkerRspPb &), (override));
};

TEST_F(WorkerOcServiceImplTest, MasterRetriesRestartReconciliationAndCountsEachSourceOnce)
{
    SetUnhealthy();
    const bool savedReconciliation = FLAGS_enable_reconciliation;
    FLAGS_enable_reconciliation = true;
    Raii restore([savedReconciliation] {
        FLAGS_enable_reconciliation = savedReconciliation;
        SetUnhealthy();
    });
    const auto peer = HostPort(K_LOCAL_TEST_HOST, K_PEER_MASTER_PORT).ToString();
    DS_ASSERT_OK(topologyRuntime_.StartWithLocalMember(localAddress_, cluster::MemberState::ACTIVE, peer));
    impl_->reconciliationReady_.store(false);
    impl_->healthStateUpdatesEnabled_.store(true);
    impl_->clientReconnectPost_.Set();

    constexpr const char *expireWait = "WorkerOCServiceImpl.Reconciliation.ExpireLockWait";
    DS_ASSERT_OK(inject::Set(expireWait, "1*call()"));
    Raii clearInject([&] { (void)inject::Clear(expireWait); });
    BthreadWriteGuard busy(&impl_->reconFlag_);
    RestartReconciliationReceiver receiver(impl_);
    master::OCNotifyWorkerManager manager(nullptr, nullptr);
    manager.AssignLocalWorker(&receiver, localAddress_);
    const auto source = localAddress_.ToString();
    constexpr int64_t generation = 1;
    constexpr int expectedAttempts = 2;
    EXPECT_CALL(receiver, PushMetaToWorker(_, _)).Times(expectedAttempts).WillRepeatedly(
        Invoke([&](const PushMetaToWorkerReqPb &push, PushMetaToWorkerRspPb &) {
            EXPECT_TRUE(push.is_restart());
            EXPECT_EQ(push.source_address(), source);
            EXPECT_EQ(push.event_timestamp(), generation);
            auto rc = impl_->Reconciliation(push);
            if (busy.UnlockIfLocked()) {
                EXPECT_EQ(rc.GetCode(), K_TRY_AGAIN);
                EXPECT_TRUE(impl_->reconciledSources_.empty());
                EXPECT_FALSE(impl_->reconciliationReady_.load());
            }
            return rc;
        }));

    PushMetaToWorkerReqPb req;
    PushMetaToWorkerRspPb rsp;
    req.set_is_restart(true);
    req.set_source_address(source);
    req.set_event_timestamp(generation);
    DS_ASSERT_OK(manager.PushMetaToWorkerWithPeerDeadRetry(source, req, rsp));
    EXPECT_EQ(impl_->timestamp_, generation);
    EXPECT_THAT(impl_->reconciledSources_, ElementsAre(source));
    DS_ASSERT_OK(impl_->Reconciliation(req));
    EXPECT_EQ(impl_->numRecon_, 1);
    EXPECT_FALSE(impl_->reconciliationReady_.load());
    DS_ASSERT_OK(impl_->RefreshStartupHealth());
    EXPECT_FALSE(impl_->startupHealthy_.load());

    req.set_source_address(peer);
    DS_ASSERT_OK(impl_->Reconciliation(req));
    EXPECT_THAT(impl_->reconciledSources_, UnorderedElementsAre(source, peer));
    EXPECT_TRUE(impl_->reconciliationReady_.load());
    DS_ASSERT_OK(impl_->RefreshStartupHealth());
    EXPECT_TRUE(impl_->startupHealthy_.load());
}

TEST_F(WorkerOcServiceImplTest, RestartReconciliationWaitsForRejoinCleanupReconFlag)
{
    SetUnhealthy();
    const bool savedReconciliation = FLAGS_enable_reconciliation;
    FLAGS_enable_reconciliation = true;
    Raii restoreReconciliation([savedReconciliation] { FLAGS_enable_reconciliation = savedReconciliation; });
    BthreadWriteGuard cleanup(&impl_->reconFlag_);
    PushMetaToWorkerReqPb req;
    req.set_event_timestamp(1);
    req.set_is_restart(true);
    constexpr const char *skipRestartWait = "WorkerOCServiceImpl.Reconciliation.SkipWait";
    DS_ASSERT_OK(inject::Set(skipRestartWait, "1*call()"));
    Raii clearInject([&] { (void)inject::Clear(skipRestartWait); });

    auto releaseCleanup = std::async(std::launch::async, [&cleanup] {
        std::this_thread::sleep_for(std::chrono::milliseconds(50));
        cleanup.UnlockIfLocked();
    });
    const auto start = std::chrono::steady_clock::now();
    const auto rc = impl_->Reconciliation(req);
    const auto elapsed = std::chrono::duration_cast<std::chrono::milliseconds>(
        std::chrono::steady_clock::now() - start);
    releaseCleanup.wait();

    EXPECT_NE(rc.GetCode(), StatusCode::K_NOT_READY);
    EXPECT_GE(elapsed.count(), 40);
    EXPECT_LT(elapsed.count(), K_REJOIN_RECONCILIATION_LOCK_UPPER_BOUND_MS);
}

TEST_F(WorkerOcServiceImplTest, HealthRemainsClosedWhileTopologyIsPending)
{
    SetUnhealthy();
    Raii restoreHealth([] { SetUnhealthy(); });

    const auto start = std::chrono::steady_clock::now();
    DS_EXPECT_OK(impl_->WhetherNonRestart());
    const auto elapsed = std::chrono::duration_cast<std::chrono::milliseconds>(
        std::chrono::steady_clock::now() - start);

    EXPECT_FALSE(IsHealthy());
    EXPECT_FALSE(impl_->startupHealthy_.load(std::memory_order_acquire));
    // This path used to poll for up to 60 seconds. Keep the assertion loose enough for loaded CI hosts while proving
    // that startup merely records a pending topology gate instead of sleeping in the service method.
    EXPECT_LT(elapsed.count(), 1'000);

    placement_.SetOwner("topology-readiness-probe", localAddress_);
    DS_ASSERT_OK(topologyRuntime_.StartWithActiveLocalMember(localAddress_));
    DS_EXPECT_OK(impl_->RefreshStartupHealth());
    EXPECT_TRUE(IsHealthy());
    EXPECT_TRUE(impl_->startupHealthy_.load(std::memory_order_acquire));
}

TEST_F(WorkerOcServiceImplTest, ReconciliationAndTopologyJointlyGateHealthPublication)
{
    SetUnhealthy();
    Raii restoreHealth([] { SetUnhealthy(); });
    placement_.SetOwner("topology-readiness-probe", localAddress_);
    DS_ASSERT_OK(topologyRuntime_.StartWithActiveLocalMember(localAddress_));
    impl_->reconciliationReady_.store(true, std::memory_order_release);

    DS_EXPECT_OK(impl_->RefreshStartupHealth());
    EXPECT_FALSE(IsHealthy());
    EXPECT_FALSE(impl_->startupHealthy_.load(std::memory_order_acquire));

    impl_->healthStateUpdatesEnabled_.store(true, std::memory_order_release);
    impl_->reconciliationReady_.store(false, std::memory_order_release);

    DS_EXPECT_OK(impl_->RefreshStartupHealth());
    EXPECT_FALSE(IsHealthy());
    EXPECT_FALSE(impl_->startupHealthy_.load(std::memory_order_acquire));

    impl_->reconciliationReady_.store(true, std::memory_order_release);
    DS_EXPECT_OK(impl_->RefreshStartupHealth());
    EXPECT_TRUE(IsHealthy());
    EXPECT_TRUE(impl_->startupHealthy_.load(std::memory_order_acquire));
}

TEST_F(WorkerOcServiceImplTest, ConcurrentHealthRefreshIsIdempotent)
{
    SetUnhealthy();
    Raii restoreHealth([] { SetUnhealthy(); });
    impl_->healthStateUpdatesEnabled_.store(true, std::memory_order_release);
    placement_.SetOwner("topology-readiness-probe", localAddress_);
    DS_ASSERT_OK(topologyRuntime_.StartWithActiveLocalMember(localAddress_));
    impl_->reconciliationReady_.store(true, std::memory_order_release);

    constexpr size_t notificationCount = 8;
    std::vector<std::future<Status>> notifications;
    notifications.reserve(notificationCount);
    for (size_t index = 0; index < notificationCount; ++index) {
        notifications.emplace_back(
            std::async(std::launch::async, [this] { return impl_->RefreshStartupHealth(); }));
    }
    for (auto &notification : notifications) {
        DS_EXPECT_OK(notification.get());
    }

    EXPECT_TRUE(IsHealthy());
    EXPECT_TRUE(impl_->startupHealthy_.load(std::memory_order_acquire));
}

TEST_F(WorkerOcServiceImplTest, WorkerProbePublicationIsIndependentFromHealth)
{
    SetUnhealthy();
    const auto savedWorkerProbePath = FLAGS_health_check_path;
    const auto testWorkerProbePath = GetTestCaseDataDir() + "/worker-probe";
    Raii restoreHealth([savedWorkerProbePath, testWorkerProbePath] {
        (void)DeleteFile(testWorkerProbePath);
        FLAGS_health_check_path = savedWorkerProbePath;
        SetUnhealthy();
    });
    FLAGS_health_check_path = "/proc/datasystem-worker-probe";
    EXPECT_TRUE(PublishWorkerProbe().IsError());
    EXPECT_FALSE(IsHealthy());

    FLAGS_health_check_path = testWorkerProbePath;
    DS_ASSERT_OK(ResetWorkerProbe());
    DS_ASSERT_OK(PublishWorkerProbe());
    std::string probeContent;
    DS_ASSERT_OK(ReadWholeFile(testWorkerProbePath, probeContent));
    EXPECT_TRUE(probeContent.empty());
    EXPECT_FALSE(IsHealthy());
    DS_ASSERT_OK(SetHealthy());
    EXPECT_TRUE(IsHealthy());
    DS_EXPECT_OK(RemoveWorkerProbe());
    EXPECT_TRUE(IsHealthy());
}

TEST_F(WorkerOcServiceImplTest, WorkerProbeRenewalUsesOnlyMtime)
{
    const auto probePath = GetTestCaseDataDir() + "/liveness-worker-probe";
    Raii cleanup([probePath] { (void)DeleteFile(probePath); });
    DS_ASSERT_OK(AtomicWriteTextFile(probePath, "liveness check failed\n"));
    constexpr time_t staleAgeSeconds = 10;
    const timespec staleTimes[] = { { time(nullptr) - staleAgeSeconds, 0 }, { time(nullptr) - staleAgeSeconds, 0 } };
    ASSERT_EQ(utimensat(AT_FDCWD, probePath.c_str(), staleTimes, 0), 0);
    TestWorkerLivenessCheck livenessCheck(probePath, 5'000);
    Timer timer;
    const Status previousFailure(K_RUNTIME_ERROR, "force probe check");
    EXPECT_TRUE(livenessCheck.CheckLivenessProbeFile(timer, previousFailure).IsError());

    DS_ASSERT_OK(livenessCheck.RenewProbe());
    std::string probeContent;
    DS_ASSERT_OK(ReadWholeFile(probePath, probeContent));
    EXPECT_EQ(probeContent, "liveness check failed\n");
    DS_EXPECT_OK(livenessCheck.CheckLivenessProbeFile(timer, previousFailure));

    DS_ASSERT_OK(livenessCheck.ExpireProbe());
    EXPECT_TRUE(livenessCheck.CheckLivenessProbeFile(timer, previousFailure).IsError());
    DS_ASSERT_OK(livenessCheck.RenewProbe());
    DS_EXPECT_OK(livenessCheck.CheckLivenessProbeFile(timer, previousFailure));

    DS_ASSERT_OK(livenessCheck.RemoveProbe());
    EXPECT_TRUE(livenessCheck.RenewProbe().IsError());
    EXPECT_FALSE(FileExist(probePath));
}

TEST_F(WorkerOcServiceImplTest, RemoveWorkerProbeReportsUnlinkFailureAndRetries)
{
    const auto savedWorkerProbePath = FLAGS_health_check_path;
    const auto testDir = GetTestCaseDataDir() + "/remove-worker-probe";
    const auto testWorkerProbePath = testDir + "/worker";
    DS_ASSERT_OK(CreateDir(testDir, true, 0700));
    Raii restore([savedWorkerProbePath, testDir] {
        (void)chmod(testDir.c_str(), 0700);
        FLAGS_health_check_path = savedWorkerProbePath;
        SetUnhealthy();
    });
    FLAGS_health_check_path = testWorkerProbePath;
    DS_ASSERT_OK(PublishWorkerProbe());
    DS_ASSERT_OK(SetHealthy());
    ASSERT_TRUE(FileExist(testWorkerProbePath));

    ASSERT_EQ(chmod(testDir.c_str(), 0200), 0);
    EXPECT_TRUE(RemoveWorkerProbe().IsError());
    EXPECT_TRUE(IsHealthy());

    ASSERT_EQ(chmod(testDir.c_str(), 0700), 0);
    EXPECT_TRUE(FileExist(testWorkerProbePath));
    DS_EXPECT_OK(RemoveWorkerProbe());
    EXPECT_FALSE(FileExist(testWorkerProbePath));
    DS_EXPECT_OK(RemoveWorkerProbe());
}

TEST_F(WorkerOcServiceImplTest, TopologyWatchIsolationLeavesWorkerProbeUnchanged)
{
    SetUnhealthy();
    const auto savedWorkerProbePath = FLAGS_health_check_path;
    const auto testWorkerProbePath = GetTestCaseDataDir() + "/runtime-worker-probe";
    Raii restore([savedWorkerProbePath, testWorkerProbePath] {
        (void)DeleteFile(testWorkerProbePath);
        FLAGS_health_check_path = savedWorkerProbePath;
        SetTopologyServingAdmission(true);
        SetUnhealthy();
    });
    FLAGS_health_check_path = testWorkerProbePath;
    DS_ASSERT_OK(ResetWorkerProbe());
    DS_ASSERT_OK(PublishWorkerProbe());
    struct stat probeBefore;
    ASSERT_EQ(stat(testWorkerProbePath.c_str(), &probeBefore), 0);

    std::shared_ptr<WorkerOCServiceImpl> watchedImpl;
    ObjectTopologyTestRuntime watchedRuntime;
    DS_ASSERT_OK(watchedRuntime.Init(localAddress_, [&watchedImpl](cluster::TopologyAvailabilityLevel level) {
        if (watchedImpl == nullptr) {
            return;
        }
        const bool allowBusiness = level == cluster::TopologyAvailabilityLevel::NORMAL
                                   || level == cluster::TopologyAvailabilityLevel::CONTROL_DEGRADED;
        watchedImpl->NotifyTopologyAvailability(allowBusiness);
    }));
    WorkerTestPlacementFacade watchedPlacement;
    worker::MetadataRouteResolver watchedRoute(&watchedPlacement);
    auto watchedObjectTable = std::make_shared<object_cache::ObjectTable>();
    auto watchedEvictionManager = std::make_shared<WorkerOcEvictionManager>(
        watchedObjectTable, localAddress_, localAddress_, watchedRoute, nullptr);
    watchedImpl = std::make_shared<WorkerOCServiceImpl>(
        localAddress_, localAddress_, watchedObjectTable, nullptr, watchedEvictionManager, nullptr, nullptr,
        watchedRuntime.Engine(), watchedRoute, watchedRuntime.Engine()->Membership(), &exitRequested_, false, false);
    watchedImpl->healthStateUpdatesEnabled_.store(true, std::memory_order_release);
    watchedImpl->reconciliationReady_.store(true, std::memory_order_release);
    DS_ASSERT_OK(watchedImpl->StartTopologyHealthCoordinator());
    watchedPlacement.SetOwner("topology-readiness-probe", localAddress_);
    DS_ASSERT_OK(watchedRuntime.StartWithActiveLocalMember(localAddress_));

    constexpr auto healthTransitionTimeout = std::chrono::seconds(2);
    ASSERT_TRUE(WaitForCondition([&] { return IsHealthy(); }, healthTransitionTimeout));
    ASSERT_TRUE(watchedImpl->startupHealthy_.load(std::memory_order_acquire));

    // Only the real Coordinator watch drives isolation; no explicit health refresh is made by this test.
    DS_ASSERT_OK(watchedRuntime.TriggerAuthorityConflict(localAddress_));

    EXPECT_TRUE(
        WaitForCondition([&] { return !IsHealthy() && !watchedImpl->startupHealthy_.load(std::memory_order_acquire); },
                         healthTransitionTimeout));
    struct stat probeAfter;
    ASSERT_EQ(stat(testWorkerProbePath.c_str(), &probeAfter), 0);
    EXPECT_EQ(probeAfter.st_ino, probeBefore.st_ino);
    EXPECT_EQ(probeAfter.st_mtime, probeBefore.st_mtime);
}

TEST_F(WorkerOcServiceImplTest, TopologyHealthRecoveryRevalidatesWithoutChangingWorkerProbe)
{
    SetUnhealthy();
    const auto savedWorkerProbePath = FLAGS_health_check_path;
    const auto testWorkerProbePath = GetTestCaseDataDir() + "/recovery-worker-probe";
    Raii restore([savedWorkerProbePath, testWorkerProbePath] {
        (void)DeleteFile(testWorkerProbePath);
        FLAGS_health_check_path = savedWorkerProbePath;
        SetTopologyServingAdmission(true);
        SetUnhealthy();
    });
    FLAGS_health_check_path = testWorkerProbePath;
    DS_ASSERT_OK(ResetWorkerProbe());
    DS_ASSERT_OK(PublishWorkerProbe());
    struct stat probeBefore;
    ASSERT_EQ(stat(testWorkerProbePath.c_str(), &probeBefore), 0);
    impl_->healthStateUpdatesEnabled_.store(true, std::memory_order_release);
    impl_->reconciliationReady_.store(true, std::memory_order_release);
    DS_ASSERT_OK(impl_->StartTopologyHealthCoordinator());

    impl_->NotifyTopologyAvailability(true);
    std::this_thread::sleep_for(std::chrono::milliseconds(50));
    EXPECT_FALSE(IsHealthy());
    EXPECT_TRUE(FileExist(testWorkerProbePath));

    placement_.SetOwner("topology-readiness-probe", localAddress_);
    DS_ASSERT_OK(topologyRuntime_.StartWithActiveLocalMember(localAddress_));
    constexpr auto healthTransitionTimeout = std::chrono::seconds(2);
    ASSERT_TRUE(WaitForCondition([&] { return IsHealthy(); }, healthTransitionTimeout));

    impl_->NotifyTopologyAvailability(false);
    ASSERT_TRUE(WaitForCondition([&] { return !IsHealthy(); }, healthTransitionTimeout));

    impl_->NotifyTopologyAvailability(true);
    EXPECT_TRUE(WaitForCondition([&] { return IsHealthy(); }, healthTransitionTimeout));
    struct stat probeAfter;
    ASSERT_EQ(stat(testWorkerProbePath.c_str(), &probeAfter), 0);
    EXPECT_EQ(probeAfter.st_ino, probeBefore.st_ino);
    EXPECT_EQ(probeAfter.st_mtime, probeBefore.st_mtime);
}

TEST_F(WorkerOcServiceImplTest, ServingNotificationDoesNotClosePublishedHealth)
{
    Raii restore([] {
        SetTopologyServingAdmission(true);
        SetUnhealthy();
    });
    SetTopologyServingAdmission(true);
    DS_ASSERT_OK(SetHealthy());
    ASSERT_TRUE(IsHealthy());
    DS_ASSERT_OK(impl_->StartTopologyHealthCoordinator());

    // A NORMAL callback can race with the startup thread immediately after it publishes health. It requests an
    // asynchronous revalidation, but must not create a transient K_NOT_READY window for an already serving Worker.
    impl_->NotifyTopologyAvailability(true);
    uint64_t expectedGeneration;
    {
        std::lock_guard<std::mutex> lock(impl_->topologyHealthMutex_);
        expectedGeneration = impl_->topologyHealthGeneration_;
    }

    ASSERT_TRUE(WaitForCondition(
        [this, expectedGeneration] {
            std::lock_guard<std::mutex> lock(impl_->topologyHealthMutex_);
            return impl_->topologyHealthProcessedGeneration_ >= expectedGeneration;
        },
        std::chrono::milliseconds(200)));
    EXPECT_TRUE(IsHealthy());
    impl_->StopTopologyHealthCoordinator();

    impl_->NotifyTopologyAvailability(false);
    ASSERT_FALSE(IsHealthy());
    impl_->NotifyTopologyAvailability(true);
    EXPECT_FALSE(IsHealthy());
}

TEST_F(WorkerOcServiceImplTest, GiveUpReconciliationDoesNotBypassTopologyHealthGate)
{
    SetUnhealthy();
    const bool savedReconciliation = FLAGS_enable_reconciliation;
    Raii restore([savedReconciliation] {
        FLAGS_enable_reconciliation = savedReconciliation;
        SetUnhealthy();
    });
    FLAGS_enable_reconciliation = true;
    placement_.SetOwner("topology-readiness-probe", localAddress_);
    DS_ASSERT_OK(topologyRuntime_.StartWithActiveLocalMember(localAddress_));
    ASSERT_TRUE(topologyRuntime_.Engine()->HasEstablishedMemberLease());
    auto restartImpl = std::make_shared<WorkerOCServiceImpl>(
        localAddress_, localAddress_, objectTable_, nullptr, evictionManager_, nullptr, nullptr,
        topologyRuntime_.Engine(), metadataRoute_, topologyRuntime_.Engine()->Membership(), &exitRequested_, true,
        true);
    restartImpl->healthStateUpdatesEnabled_.store(true, std::memory_order_release);
    constexpr int64_t elapsedReconciliationMs = 60'001;
    restartImpl->lastReconTime_ = static_cast<int64_t>(GetSteadyClockTimeStampMs()) - elapsedReconciliationMs;

    DS_EXPECT_OK(restartImpl->GiveUpReconciliation());

    EXPECT_TRUE(restartImpl->reconciliationReady_.load(std::memory_order_acquire));
    EXPECT_FALSE(restartImpl->startupHealthy_.load(std::memory_order_acquire));
    EXPECT_FALSE(IsHealthy());
}

TEST_F(WorkerOcServiceImplTest, RejoinRequiredRejectsClientFacingRpc)
{
    SetTopologyServingAdmission(false);
    Raii restoreAdmission([] { SetTopologyServingAdmission(true); });

    CreateReqPb req;
    req.set_object_key("rejoin-reject-create");
    req.set_data_size(1);
    CreateRspPb rsp;

    EXPECT_EQ(impl_->Create(req, rsp).GetCode(), StatusCode::K_NOT_READY);
}

TEST_F(WorkerOcServiceImplTest, JoiningTopologyAllowsOnlyRequestAdmission)
{
    SetTopologyServingAdmission(false);
    Raii restoreAdmission([] { SetTopologyServingAdmission(true); });
    DS_ASSERT_OK(topologyRuntime_.StartWithJoiningLocalMember(localAddress_));
    ASSERT_TRUE(topologyRuntime_.Engine()->HasEstablishedMemberLease());
    ASSERT_EQ(topologyRuntime_.Engine()->GetAvailability(), cluster::TopologyAvailabilityLevel::NOT_READY);
    ASSERT_TRUE(topologyRuntime_.Engine()->IsLocalJoiningOnlyNotReady());
    impl_->healthStateUpdatesEnabled_.store(true, std::memory_order_release);

    BthreadReadGuard strictGuard;
    EXPECT_EQ(impl_->ValidateWorkerState(strictGuard, K_META_MOVING_RETRY_TIMEOUT_MS).GetCode(), K_NOT_READY);

    BthreadReadGuard requestGuard;
    DS_EXPECT_OK(impl_->ValidateWorkerStateForRequest(requestGuard, K_META_MOVING_RETRY_TIMEOUT_MS));

    exitRequested_.store(true, std::memory_order_release);
    BthreadReadGuard exitingGuard;
    EXPECT_EQ(impl_->ValidateWorkerStateForRequest(exitingGuard, K_META_MOVING_RETRY_TIMEOUT_MS).GetCode(),
              K_NOT_READY);
}

TEST_F(WorkerOcServiceImplTest, CollectDisconnectedClientRefIdsReturnsOnlyMissingClients)
{
    const auto liveClient = ClientKey::Intern("live-client");
    const auto staleClient = ClientKey::Intern("stale-client");
    DS_ASSERT_OK(worker::ClientManager::Instance().AddClient(liveClient, -1));
    Raii cleanup([&liveClient]() { worker::ClientManager::Instance().RemoveClient(liveClient); });

    std::vector<std::string> failIncIds;
    std::vector<std::string> firstIncIds;
    DS_ASSERT_OK(
        impl_->globalRefTable_->GIncreaseRef(liveClient, { "live-object" }, failIncIds, firstIncIds));
    failIncIds.clear();
    firstIncIds.clear();
    DS_ASSERT_OK(
        impl_->globalRefTable_->GIncreaseRef(staleClient, { "stale-object" }, failIncIds, firstIncIds));

    auto disconnectedClients = impl_->CollectDisconnectedClientRefIds();

    EXPECT_THAT(disconnectedClients, UnorderedElementsAre(staleClient));
}

TEST_F(WorkerOcServiceImplTest, CollectMissingSourceMasterRefsReturnsOnlyLiveLocalRefsOwnedBySourceMaster)
{
    const HostPort sourceMaster("127.0.0.1", 18481);
    const HostPort peerMaster("127.0.0.1", 18482);
    placement_.SetOwner("already-on-master", sourceMaster);
    placement_.SetOwner("missing-source-master", sourceMaster);
    placement_.SetOwner("missing-peer-master", peerMaster);

    auto addWorkerRef = [this](const std::string &objectKey, const std::string &clientId) {
        std::vector<std::string> failIncIds;
        std::vector<std::string> firstIncIds;
        DS_ASSERT_OK(
            impl_->globalRefTable_->GIncreaseRef(ClientKey::Intern(clientId), { objectKey }, failIncIds, firstIncIds));
        ASSERT_TRUE(failIncIds.empty());
    };
    addWorkerRef("already-on-master", "client-1");
    addWorkerRef("missing-source-master", "client-2");
    addWorkerRef("missing-peer-master", "client-3");

    std::unordered_map<std::string, std::unordered_set<ClientKey>> localRefTable;
    impl_->globalRefTable_->GetAllRef(localRefTable);
    std::unordered_set<std::string> sourceMasterRefIds{ "already-on-master" };
    EXPECT_THAT(localRefTable, Contains(Key("already-on-master")));
    EXPECT_THAT(localRefTable, Contains(Key("missing-source-master")));
    EXPECT_THAT(localRefTable, Contains(Key("missing-peer-master")));
    auto missingRefs = impl_->CollectMissingSourceMasterRefs(sourceMaster, localRefTable, sourceMasterRefIds);

    EXPECT_THAT(missingRefs, UnorderedElementsAre("missing-source-master"));
}

TEST_F(WorkerOcServiceImplTest, GIncreaseMasterRefWithLockFailsWhenMasterReplyHasOkStatusAndFailedKeys)
{
    const HostPort masterAddress("127.0.0.1", 18482);
    const std::string successObject = "restore-success";
    const std::string failedObject = "restore-failed";
    AddWorkerRef(successObject, "client-1");
    AddWorkerRef(failedObject, "client-2");

    auto api = std::make_shared<FakeWorkerMasterOCApi>(localAddress_);
    master::GIncreaseRspPb response;
    response.mutable_last_rc()->set_error_code(K_OK);
    response.add_failed_object_keys(failedObject);
    api->SetResponse(response);

    auto apiManager = std::make_shared<FakeWorkerMasterApiManager>(localAddress_, metadataRoute_);
    apiManager->SetApi(api);
    WorkerOcServiceCrudParam param = MakeCrudParam(apiManager);
    WorkerOcServiceGlobalReferenceImpl gRefProc(param, globalRefTable_, nullptr, localAddress_);

    std::vector<std::string> failedIds;
    auto rc = gRefProc.GIncreaseMasterRefWithLock(masterAddress, { successObject, failedObject }, failedIds);

    EXPECT_EQ(rc.GetCode(), K_RUNTIME_ERROR);
    EXPECT_THAT(failedIds, UnorderedElementsAre(failedObject));
    EXPECT_THAT(api->RequestedObjectKeys(), UnorderedElementsAre(successObject, failedObject));
}

TEST_F(WorkerOcServiceImplTest, QueryMetaDataFromMasterReportsMetadataRpcFailure)
{
    ScopedRequestContext requestContext;
    GetRequestContext()->reqTimeoutDuration.Init(K_META_MOVING_RETRY_TIMEOUT_MS);
    const HostPort masterAddress("127.0.0.1", 18482);
    auto api = std::make_shared<FakeWorkerMasterOCApi>(masterAddress);
    api->SetQueryMetaStatus(Status(K_RPC_DEADLINE_EXCEEDED, "query meta timeout"));
    auto apiManager = std::make_shared<FakeWorkerMasterApiManager>(localAddress_, metadataRoute_);
    apiManager->SetApi(api);
    std::vector<std::pair<std::string, StatusCode>> observations;
    WorkerOcServiceCrudParam param = MakeCrudParam(
        apiManager, nullptr, nullptr,
        [&observations](const HostPort &target, const std::string &, const Status &status) {
            observations.emplace_back(target.ToString(), status.GetCode());
        });
    WorkerOcServiceGetImpl getImpl(param, nullptr, nullptr, nullptr, localAddress_, nullptr);
    master::QueryMetaRspPb rsp;
    std::vector<RpcMessage> payloads;

    auto rc = getImpl.QueryMetaDataFromMasterImpl(masterAddress, K_META_MOVING_RETRY_TIMEOUT_MS, { "obj" }, rsp,
                                                  payloads, false);

    EXPECT_EQ(rc.GetCode(), K_RPC_DEADLINE_EXCEEDED);
    EXPECT_EQ(api->QueryMetaCallCount(), 1);
    EXPECT_THAT(observations, ElementsAre(Pair(masterAddress.ToString(), K_RPC_DEADLINE_EXCEEDED)));
}

TEST_F(WorkerOcServiceImplTest, SpillReadBatchDrainsBeforePreparingNextLargeRecord)
{
    constexpr size_t mib = 1024 * 1024;
    auto request = std::make_shared<GetRequest>(AccessRecorderKey::DS_POSIX_GET);
    const std::vector<std::pair<std::string, size_t>> records{ { "large-a", 20 * mib }, { "large-b", 20 * mib },
                                                                { "oversize", 32 * mib } };
    for (const auto &[key, size] : records) {
        AddReadableObject(key, 1, size);
        std::shared_ptr<SafeObjType> entry;
        DS_ASSERT_OK(objectTable_->Get(key, entry));
        (*entry)->stateInfo.SetIncompleted(true);
        (*entry)->stateInfo.SetSpillState(true);
        request->GetObjects()[key].offsetInfo = OffsetInfo(0, size);
    }
    constexpr char waitPoint[] = "worker.SpillReadBatch.beforeCompletionWait";
    DS_ASSERT_OK(inject::Set(waitPoint, "call()"));
    Raii clearWait([&] { (void)inject::Clear(waitPoint); });
    std::vector<std::future<void>> completions;
    std::atomic<size_t> pendingBytes{ 0 };
    size_t peakBytes = 0;
    std::string previous;
    BINEXPECT_CALL(&PrepareSpilledObjectRead, (_, _, _, _))
        .WillRepeatedly(Invoke([&](ReadObjectKV &object, std::shared_ptr<WorkerOcEvictionManager>,
                                   PreparedSpillRead &read, bool) {
            EXPECT_EQ(pendingBytes.load(), 0u);
            if (!previous.empty()) {
                std::shared_ptr<SafeObjType> entry;
                RETURN_IF_NOT_OK(objectTable_->Get(previous, entry));
                RETURN_IF_NOT_OK(entry->TryWLock());
                entry->WUnlock();
            }
            read.needsRead = true;
            read.size = object.GetReadSize();
            return Status::OK();
        }));
    BINEXPECT_CALL(&WorkerOcSpill::GetAsync, (_, _, _, _, _))
        .Times(records.size())
        .WillRepeatedly(Invoke([&](const std::string &key, void *, size_t size, size_t,
                                   std::function<void(Status)> onReady) {
            peakBytes = std::max(peakBytes, pendingBytes.fetch_add(size) + size);
            previous = key;
            const auto index = completions.size() + 1;
            completions.emplace_back(std::async(std::launch::async, [&, size, index, onReady] {
                EXPECT_TRUE(WaitForInjectPointExecuteCount(waitPoint, index, std::chrono::seconds(2)));
                pendingBytes -= size;
                onReady(Status(K_IO_ERROR, "controlled spill completion"));
            }));
        }));
    auto param = MakeCrudParam();
    WorkerOcServiceGetImpl getImpl(param, nullptr, nullptr, nullptr, localAddress_, nullptr);
    BINEXPECT_CALL(&WorkerOcSpill::HasAsyncReadBackend, ()).WillRepeatedly(Return(true));
    std::set<ReadKey> misses;
    DS_ASSERT_OK(getImpl.TryGetObjectFromLocal(request, misses));
    EXPECT_EQ(peakBytes, 32 * mib);
    EXPECT_EQ(pendingBytes.load(), 0u);
    EXPECT_EQ(misses.size(), records.size());
}

TEST_F(WorkerOcServiceImplTest, BatchGetSkipsSecondLocalLookupForDefiniteMisses)
{
    constexpr char lookup[] = "worker.SpillReadBatch.lookup";
    constexpr char retry[] = "worker.PreProcessGetObject.begin";
    AddReadableObject("hit");
    DS_ASSERT_OK(evictionManager_->Init(globalRefTable_));
    auto param = MakeCrudParam();
    WorkerOcServiceGetImpl getImpl(param, nullptr, nullptr, nullptr, localAddress_, nullptr);
    BINEXPECT_CALL(&WorkerOcSpill::HasAsyncReadBackend, ()).WillRepeatedly(Return(true));
    for (bool includeHit : { false, true }) {
        DS_ASSERT_OK(inject::Set(lookup, "call()"));
        DS_ASSERT_OK(inject::Set(retry, "call()"));
        Raii clear([&] {
            (void)inject::Clear(lookup);
            (void)inject::Clear(retry);
        });
        auto request = std::make_shared<GetRequest>(AccessRecorderKey::DS_POSIX_GET);
        request->GetObjects().try_emplace("remote-a");
        request->GetObjects().try_emplace("remote-b");
        if (includeHit) {
            request->GetObjects().try_emplace("hit");
        }
        std::set<ReadKey> remote;
        DS_ASSERT_OK(getImpl.TryGetObjectFromLocal(request, remote));
        EXPECT_EQ(inject::GetExecuteCount(lookup), includeHit ? 3u : 2u);
        EXPECT_EQ(inject::GetExecuteCount(retry), 0u);
        EXPECT_EQ(remote.size(), 2u);
        if (includeHit) {
            EXPECT_NE(request->GetObjects().at("hit").params, nullptr);
        }
    }
}

TEST_F(WorkerOcServiceImplTest, PerReaderGetBypassesSpillBatch)
{
    const auto savedDevices = FLAGS_ascend_device_ids;
    const auto savedType = FLAGS_ascend_transfer_type;
    Raii restore([&] {
        FLAGS_ascend_device_ids = savedDevices;
        FLAGS_ascend_transfer_type = savedType;
    });
    FLAGS_ascend_device_ids = "0";
    FLAGS_ascend_transfer_type = "HccsBufferPool";
    auto param = MakeCrudParam();
    WorkerOcServiceGetImpl getImpl(param, nullptr, nullptr, nullptr, localAddress_, nullptr);
    GetReqPb req;
    req.set_client_id("per-reader");
    req.set_physical_device_id(0);
    req.add_object_keys("remote-a");
    req.add_object_keys("remote-b");
    auto request = std::make_shared<GetRequest>(AccessRecorderKey::DS_POSIX_GET);
    DS_ASSERT_OK(request->Init("", req, nullptr, nullptr, nullptr, ClientKey::Intern(req.client_id())));
    ASSERT_TRUE(request->RequiresPerReaderFetch());
    BINEXPECT_CALL(&WorkerOcSpill::HasAsyncReadBackend, ()).Times(0);
    std::set<ReadKey> remote;
    DS_ASSERT_OK(getImpl.TryGetObjectFromLocal(request, remote));
    EXPECT_EQ(remote.size(), request->GetObjects().size());
}

TEST_F(WorkerOcServiceImplWithAllocatorTest, FailedSpillReadHardFreesNewShm)
{
    const std::string key = "failed-new-shm";
    AddObject(key);
    std::shared_ptr<SafeObjType> entry;
    DS_ASSERT_OK(objectTable_->Get(key, entry));
    DS_ASSERT_OK(entry->WLock());
    Raii unlock([&entry] { entry->WUnlock(); });
    (*entry)->stateInfo.SetSpillState(true);
    ReadKey readKey(key);
    ReadObjectKV object(readKey, *entry);
    PreparedSpillRead read;
    DS_ASSERT_OK(PrepareSpilledObjectRead(object, evictionManager_, read, false));
    ASSERT_TRUE(read.needsRead);
    ASSERT_NE(read.allocatedShmUnit, nullptr);
    ASSERT_EQ((*entry)->GetShmUnit(), read.allocatedShmUnit);
    std::weak_ptr<ShmUnit> allocated = read.allocatedShmUnit;
    BINEXPECT_CALL(&ShmUnit::SetHardFreeMemory, ()).Times(1);
    EXPECT_EQ(FinishSpilledObjectRead(object, evictionManager_, read, Status(K_IO_ERROR, "short read")).GetCode(),
              K_IO_ERROR);
    EXPECT_EQ((*entry)->GetShmUnit(), nullptr);
    EXPECT_TRUE((*entry)->stateInfo.IsIncomplete());
    read.allocatedShmUnit.reset();
    EXPECT_TRUE(allocated.expired());
}

TEST_F(WorkerOcServiceImplTest, SpillOomStopsSiblingSizeRetry)
{
    const std::string first = "oom";
    const std::string second = "resized";
    std::map<ReadKey, WorkerOcServiceGetImpl::LockedEntity> locked;
    std::unordered_set<std::string> failed;
    auto &get = *impl_->getProc_;
    DS_ASSERT_OK(get.BatchLockForGet({ ReadKey(first), ReadKey(second) }, locked, failed));
    Raii unlock([&] { get.BatchUnlockForGet(failed, locked); });
    std::vector<master::QueryMetaInfoPb> metas(locked.size());
    std::list<WorkerOcServiceGetImpl::GetObjectInfo> infos;
    std::list<WorkerOcServiceGetImpl::GetObjectInfo> failedInfos;
    BatchGetObjectRemoteRspPb rsp;
    for (auto &[key, entry] : locked) {
        auto &meta = metas[infos.size()];
        meta.mutable_meta()->set_object_key(key.objectKey);
        infos.push_back({ &key, &entry, &meta });
        auto *response = rsp.add_responses();
        response->set_data_size(16);
        response->mutable_error()->set_error_code(key.objectKey == first ? K_OUT_OF_MEMORY
                                                                         : K_OC_REMOTE_GET_NOT_ENOUGH);
    }
    std::vector<RpcMessage> payloads;
    std::vector<std::string> success;
    std::vector<ReadKey> retries;
    bool resize = false;
    Status checkConnectStatus;
    auto rc = get.ProcessBatchResponse(localAddress_.ToString(), checkConnectStatus, infos, nullptr, Status::OK(),
                                       rsp, payloads, success, retries, failed, failedInfos, resize);
    EXPECT_EQ(rc.GetCode(), K_OUT_OF_MEMORY);
    EXPECT_FALSE(resize);
    EXPECT_TRUE(infos.empty());
    EXPECT_TRUE(success.empty());
    EXPECT_TRUE(retries.empty());
    EXPECT_EQ(failed.size(), locked.size());
    EXPECT_EQ(failedInfos.size(), locked.size());
}

TEST_F(WorkerOcServiceImplWithAllocatorTest, SpillOomInlineBatchRegistersOnlyNewCopy)
{
    ScopedRequestContext context;
    GetRequestContext()->reqTimeoutDuration.Init(3000);
    DS_ASSERT_OK(evictionManager_->Init(globalRefTable_));
    auto param = MakeCrudParam();
    WorkerOcServiceGetImpl getImpl(param, nullptr, nullptr, nullptr, localAddress_, nullptr);
    const std::string cold = "inline-spill";
    const std::string fresh = "inline-new";
    const std::string value = "refill";
    AddObject(cold, 1, value.size());
    ReadKey refill(cold);
    refill.spillFailure = { 1, K_OUT_OF_MEMORY };
    std::map<ReadKey, WorkerOcServiceGetImpl::LockedEntity> locked;
    std::unordered_set<std::string> failed;
    std::set<ReadKey> retries;
    DS_ASSERT_OK(getImpl.BatchLockForGet({ refill, ReadKey(fresh) }, locked, failed));
    Raii unlock([&] { getImpl.BatchUnlockForGet(failed, locked); });
    auto &entry = locked.at(refill).safeObj;
    auto *original = entry->Get();
    original->stateInfo.SetSpillState(true);
    auto request = std::make_shared<GetRequest>(AccessRecorderKey::DS_POSIX_GET);
    std::vector<master::QueryMetaInfoPb> metas;
    std::vector<RpcMessage> payloads;
    for (const auto &key : { cold, fresh }) {
        request->GetObjects().try_emplace(key);
        auto &query = metas.emplace_back();
        query.set_requester_location_acked(key == cold);
        query.add_payload_indexs(payloads.size());
        auto *meta = query.mutable_meta();
        meta->set_object_key(key);
        meta->set_version(1);
        meta->set_data_size(value.size());
        meta->mutable_config()->set_data_format(static_cast<uint32_t>(DataFormat::BINARY));
        DS_ASSERT_OK(payloads.emplace_back().CopyString(value));
    }
    std::mutex registrationMutex;
    std::vector<UpdateLocationParam> registered;
    getImpl.asyncUpdateLocationManager_ = std::make_unique<AsyncUpdateLocationManager>();
    DS_ASSERT_OK(getImpl.asyncUpdateLocationManager_->Init([&](UpdateLocationTask &&task) {
        std::lock_guard<std::mutex> guard(registrationMutex);
        registered.insert(registered.end(), task.GetParams().begin(), task.GetParams().end());
    }));
    auto rc = getImpl.GetObjectsFromAnywhereSerially(metas, request, payloads, locked, failed, retries);
    getImpl.asyncUpdateLocationManager_->Stop();
    DS_ASSERT_OK(rc);
    ASSERT_EQ(registered.size(), 1u);
    EXPECT_EQ(registered.front().objectKey, fresh);
    EXPECT_FALSE(registered.front().refillShm.has_value());
    EXPECT_EQ(request->GetNotReadyCount(), 0u);
    EXPECT_EQ(entry->Get(), original);
    EXPECT_TRUE(original->IsSpilled());
    EXPECT_TRUE(original->stateInfo.IsPrimaryCopy());
    ASSERT_TRUE(original->IsShmUnitExistsAndComplete());
    EXPECT_EQ(std::string(static_cast<char *>(original->GetShmUnit()->GetPointer()), value.size()), value);
}

TEST_F(WorkerOcServiceImplWithAllocatorTest, BatchSpillOomSharesBudgetWithDeferredReads)
{
    DS_ASSERT_OK(evictionManager_->Init(globalRefTable_));
    auto param = MakeCrudParam();
    WorkerOcServiceGetImpl getImpl(param, nullptr, nullptr, nullptr, localAddress_, nullptr);
    BINEXPECT_CALL(&WorkerOcSpill::HasAsyncReadBackend, ()).WillRepeatedly(Return(true));
    constexpr char allocate[] = "worker.Allocator.AllocateMemory";
    constexpr char retry[] = "worker.AllocateMemory.afterOOM";
    constexpr char fallback[] = "worker.PreProcessGetObject.begin";
    constexpr char wait[] = "worker.SpillReadAdmission.beforeWait";
    BINEXPECT_CALL(&GetRequest::ReturnToClient, (_)).Times(1).WillOnce(Return(Status::OK()));
    for (int timeoutMs : { 3000, 30 }) {
        SCOPED_TRACE(timeoutMs);
        auto request = std::make_shared<GetRequest>(AccessRecorderKey::DS_POSIX_GET);
        auto &objects = request->GetObjects();
        for (int i = 0; i < 4; ++i) {
            objects.try_emplace(std::to_string(timeoutMs) + "-" + std::to_string(i));
        }
        // Assign roles in traversal order so the short deadline exercises an already available hot result.
        auto iter = objects.begin();
        const auto missingKey = (iter++)->first;
        const auto hotKey = (iter++)->first;
        AddReadableObject(hotKey);
        for (auto cold = iter; cold != objects.end(); ++cold) {
            AddObject(cold->first);
            std::shared_ptr<SafeObjType> entry;
            DS_ASSERT_OK(objectTable_->Get(cold->first, entry));
            (*entry)->stateInfo.SetSpillState(true);
        }
        DS_ASSERT_OK(inject::Set(allocate, "return(K_OUT_OF_MEMORY)"));
        DS_ASSERT_OK(inject::Set(retry, "call()"));
        DS_ASSERT_OK(inject::Set(fallback, "call()"));
        DS_ASSERT_OK(inject::Set(wait, "call()"));
        Raii clear([&] {
            for (const char *point : { allocate, retry, fallback, wait }) {
                (void)inject::Clear(point);
            }
        });
        ScopedRequestContext context;
        GetRequestContext()->reqTimeoutDuration.Init(timeoutMs);
        std::set<ReadKey> remote;
        Timer timer;
        const Status rc = getImpl.TryGetObjectFromLocal(request, remote);
        const auto elapsedMs = timer.ElapsedMilliSecond();
        EXPECT_NE(objects.at(hotKey).params, nullptr);
        EXPECT_GT(inject::GetExecuteCount(allocate), 0u);
        EXPECT_EQ(inject::GetExecuteCount(retry), 0u);
        EXPECT_GT(inject::GetExecuteCount(wait), 0u);
        if (timeoutMs > 200) {
            DS_ASSERT_OK(rc);
            EXPECT_EQ(remote.count(ReadKey(missingKey)), 1u);
            EXPECT_EQ(inject::GetExecuteCount(fallback), 2u);
            EXPECT_LE(inject::GetExecuteCount(wait), 40u);
            EXPECT_LT(elapsedMs, 1000);
            EXPECT_EQ(request->GetNotReadyCount(), remote.size());
            std::map<ReadKey, WorkerOcServiceGetImpl::LockedEntity> locked;
            std::unordered_set<std::string> failed;
            Status lastRc;
            DS_ASSERT_OK(getImpl.BatchLockForGet(remote, locked, failed));
            const auto allocations = inject::GetExecuteCount(allocate);
            getImpl.AttemptGetObjectsLocally(request, locked, failed, lastRc);
            EXPECT_EQ(inject::GetExecuteCount(allocate), allocations);
            EXPECT_EQ(locked.size(), remote.size());
            auto &refilled = locked.at(ReadKey(iter->first)).safeObj;
            (*refilled)->SetShmUnit(std::make_shared<ShmUnit>());
            (*refilled)->stateInfo.SetIncompleted(false);
            getImpl.AttemptGetObjectsLocally(request, locked, failed, lastRc);
            EXPECT_NE(iter->second.params, nullptr);
            EXPECT_EQ(locked.count(ReadKey(iter->first)), 0u);
            getImpl.BatchUnlockForGet(failed, locked);
            ++iter;
            ASSERT_NE(iter, objects.end());
            auto single = std::make_shared<GetRequest>(AccessRecorderKey::DS_POSIX_GET);
            single->GetObjects().try_emplace(iter->first);
            DS_ASSERT_OK(inject::Set(retry, "return(K_OUT_OF_MEMORY)"));
            std::set<ReadKey> singleRemote;
            DS_ASSERT_OK(getImpl.TryGetObjectFromLocal(single, singleRemote));
            ASSERT_EQ(singleRemote.count(ReadKey(iter->first)), 1u);
            EXPECT_EQ(singleRemote.begin()->spillFailure.code, K_OUT_OF_MEMORY);
            DS_EXPECT_OK(single->GetObjects().at(iter->first).rc);
            for (; iter != objects.end(); ++iter) {
                EXPECT_EQ(remote.count(ReadKey(iter->first)), 1u);
                EXPECT_EQ(iter->second.params, nullptr);
                DS_EXPECT_OK(iter->second.rc);
            }
        } else {
            DS_ASSERT_OK(rc);
            EXPECT_EQ(objects.at(missingKey).rc.GetCode(), K_RPC_DEADLINE_EXCEEDED);
            EXPECT_TRUE(remote.empty());
            EXPECT_EQ(inject::GetExecuteCount(fallback), 0u);
            EXPECT_EQ(iter->second.rc.GetCode(), K_RPC_DEADLINE_EXCEEDED);
            EXPECT_LT(elapsedMs, 180);
        }
    }
}

TEST_F(WorkerOcServiceImplWithAllocatorTest, BatchSpillAdmissionRecoversBelowLowWaterAndSkipsOversizedWait)
{
    DS_ASSERT_OK(evictionManager_->Init(globalRefTable_));
    constexpr size_t victimBytes = 4 * 1024 * 1024;
    AddTransferableObject("victim", victimBytes);
    std::shared_ptr<SafeObjType> victim;
    DS_ASSERT_OK(objectTable_->Get("victim", victim));
    (*victim)->stateInfo.SetSpillState(true);
    evictionManager_->Add("victim");
    evictionManager_->EvictionTaskForTest(0);
    ASSERT_NE((*victim)->GetShmUnit(), nullptr);

    const auto *allocator = memory::Allocator::Instance();
    const uint64_t recoverable = allocator->GetMemoryAvailToHighWater() + victimBytes / 2;
    ASSERT_LT(recoverable, allocator->GetMemoryHighWater());
    const uint64_t oversized = allocator->GetTotalMemoryLimit() + 1;
    auto param = MakeCrudParam();
    WorkerOcServiceGetImpl getImpl(param, nullptr, nullptr, nullptr, localAddress_, nullptr);
    BINEXPECT_CALL(&WorkerOcSpill::HasAsyncReadBackend, ()).WillRepeatedly(Return(true));
    constexpr char allocate[] = "worker.Allocator.AllocateMemory";
    constexpr char wait[] = "worker.SpillReadAdmission.beforeWait";
    for (const uint64_t size : { recoverable, oversized }) {
        SCOPED_TRACE(size);
        const std::string key = std::to_string(size);
        AddObject(key, 1, size);
        std::shared_ptr<SafeObjType> entry;
        DS_ASSERT_OK(objectTable_->Get(key, entry));
        (*entry)->stateInfo.SetSpillState(true);
        // Stop the recoverable case at allocation. The oversized case executes the real allocator limit check.
        DS_ASSERT_OK(inject::Set(allocate, size == recoverable ? "return(K_INVALID)" : "call()"));
        DS_ASSERT_OK(inject::Set(wait, "call()"));
        Raii clear([&] {
            (void)inject::Clear(allocate);
            (void)inject::Clear(wait);
        });
        ScopedRequestContext context;
        GetRequestContext()->reqTimeoutDuration.Init(2000);
        auto request = std::make_shared<GetRequest>(AccessRecorderKey::DS_POSIX_GET);
        request->GetObjects().try_emplace(key);
        request->GetObjects().try_emplace("missing");
        std::set<ReadKey> remote;
        DS_ASSERT_OK(getImpl.TryGetObjectFromLocal(request, remote));
        if (size == recoverable) {
            EXPECT_EQ(inject::GetExecuteCount(allocate), 2u);
            EXPECT_GT(inject::GetExecuteCount(wait), 0u);
            EXPECT_EQ(remote.count(ReadKey(key)), 1u);
            DS_ASSERT_OK(victim->RLock());
            EXPECT_EQ((*victim)->GetShmUnit(), nullptr);
            victim->RUnlock();
        } else {
            EXPECT_EQ(inject::GetExecuteCount(allocate), 1u);
            EXPECT_EQ(inject::GetExecuteCount(wait), 0u);
            EXPECT_EQ(remote.count(ReadKey(key)), 1u);
            DS_EXPECT_OK(request->GetObjects().at(key).rc);
        }
    }
}

TEST_F(WorkerOcServiceImplWithAllocatorTest, BatchSpillExtentFailureReclaimsWithoutAdmissionWait)
{
    ScopedRequestContext context;
    GetRequestContext()->reqTimeoutDuration.Init(2000);
    DS_ASSERT_OK(evictionManager_->Init(globalRefTable_));
    constexpr size_t victimBytes = 1024 * 1024;
    AddTransferableObject("victim", victimBytes);
    std::shared_ptr<SafeObjType> victim;
    DS_ASSERT_OK(objectTable_->Get("victim", victim));
    (*victim)->stateInfo.SetSpillState(true);
    evictionManager_->Add("victim");
    evictionManager_->EvictionTaskForTest(1024);
    ASSERT_NE((*victim)->GetShmUnit(), nullptr);
    AddObject("spilled");
    std::shared_ptr<SafeObjType> entry;
    DS_ASSERT_OK(objectTable_->Get("spilled", entry));
    (*entry)->stateInfo.SetSpillState(true);
    constexpr char waitPoint[] = "worker.SpillReadAdmission.beforeWait";
    DS_ASSERT_OK(inject::Set(waitPoint, "call()"));
    Raii clear([&] { (void)inject::Clear(waitPoint); });
    bool sawBatchAllocation = false;
    BINEXPECT_CALL(&PrepareSpilledObjectRead, (_, _, _, _)).WillRepeatedly(Invoke(
        [&](ReadObjectKV &, std::shared_ptr<WorkerOcEvictionManager>, PreparedSpillRead &, bool retryOnOom) {
            if (!retryOnOom) {
                sawBatchAllocation = true;
            }
            return Status(K_OUT_OF_MEMORY, "reason=fresh_extent_unavailable");
        }));
    auto param = MakeCrudParam();
    WorkerOcServiceGetImpl getImpl(param, nullptr, nullptr, nullptr, localAddress_, nullptr);
    BINEXPECT_CALL(&WorkerOcSpill::HasAsyncReadBackend, ()).WillRepeatedly(Return(true));
    auto request = std::make_shared<GetRequest>(AccessRecorderKey::DS_POSIX_GET);
    request->GetObjects().try_emplace("spilled");
    request->GetObjects().try_emplace("missing");
    std::set<ReadKey> remote;
    DS_ASSERT_OK(getImpl.TryGetObjectFromLocal(request, remote));
    EXPECT_TRUE(sawBatchAllocation);
    EXPECT_EQ(remote.count(ReadKey("spilled")), 1u);
    EXPECT_EQ(remote.count(ReadKey("missing")), 1u);
    DS_EXPECT_OK(request->GetObjects().at("spilled").rc);
    EXPECT_EQ(inject::GetExecuteCount(waitPoint), 0u);
    DS_ASSERT_OK(entry->TryWLock());
    entry->WUnlock();
    const auto deadline = std::chrono::steady_clock::now() + std::chrono::seconds(2);
    bool reclaimed = false;
    while (!reclaimed && std::chrono::steady_clock::now() < deadline) {
        if (victim->TryRLock().IsOk()) {
            reclaimed = (*victim)->GetShmUnit() == nullptr;
            victim->RUnlock();
        }
        if (!reclaimed) {
            std::this_thread::sleep_for(std::chrono::milliseconds(1));
        }
    }
    EXPECT_TRUE(reclaimed);
}

TEST_F(WorkerOcServiceImplTest, SpillReadDeadlineDetachesDestinationBeforeLateCompletion)
{
    ScopedRequestContext context;
    auto request = std::make_shared<GetRequest>(AccessRecorderKey::DS_POSIX_GET);
    constexpr size_t recordSize = 32 * 1024 * 1024;
    for (const std::string key : { "large-a", "large-b", "large-c" }) {
        AddReadableObject(key, 1, recordSize);
        std::shared_ptr<SafeObjType> entry;
        DS_ASSERT_OK(objectTable_->Get(key, entry));
        (*entry)->stateInfo.SetIncompleted(true);
        (*entry)->stateInfo.SetSpillState(true);
        request->GetObjects().try_emplace(key);
    }
    BINEXPECT_CALL(&PrepareSpilledObjectRead, (_, _, _, _)).Times(1).WillOnce(Invoke(
        [](ReadObjectKV &, std::shared_ptr<WorkerOcEvictionManager>, PreparedSpillRead &read, bool) {
            read.needsRead = true;
            return Status::OK();
        }));
    std::function<void(Status)> late;
    std::shared_ptr<SafeObjType> entry;
    std::weak_ptr<ShmUnit> original;
    BINEXPECT_CALL(&WorkerOcSpill::GetAsync, (_, _, _, _, _)).Times(1).WillOnce(Invoke(
        [&](const std::string &key, void *, size_t, size_t, std::function<void(Status)> ready) {
            DS_ASSERT_OK(objectTable_->Get(key, entry));
            original = (*entry)->GetShmUnit();
            late = std::move(ready);
            GetRequestContext()->reqTimeoutDuration.Init(25);
        }));
    BINEXPECT_CALL(&GetRequest::ReturnToClient, (_)).Times(1).WillOnce(Return(Status::OK()));
    auto param = MakeCrudParam();
    WorkerOcServiceGetImpl getImpl(param, nullptr, nullptr, nullptr, localAddress_, nullptr);
    BINEXPECT_CALL(&WorkerOcSpill::HasAsyncReadBackend, ()).WillRepeatedly(Return(true));
    GetRequestContext()->reqTimeoutDuration.Init(2000);
    std::set<ReadKey> remote;
    Timer timer;
    DS_ASSERT_OK(getImpl.TryGetObjectFromLocal(request, remote));
    EXPECT_LT(timer.ElapsedMilliSecond(), 1000);
    EXPECT_TRUE(remote.empty());
    for (const auto &object : request->GetObjects()) {
        EXPECT_EQ(object.second.rc.GetCode(), K_RPC_DEADLINE_EXCEEDED);
    }
    ASSERT_TRUE(late);
    EXPECT_FALSE(original.expired());
    DS_ASSERT_OK(entry->TryWLock());
    EXPECT_EQ((*entry)->GetShmUnit(), nullptr);
    auto replacement = std::make_shared<ShmUnit>();
    (*entry)->SetShmUnit(replacement);
    entry->WUnlock();
    request.reset();
    late(Status::OK());
    late = {};
    EXPECT_TRUE(original.expired());
    EXPECT_EQ((*entry)->GetShmUnit(), replacement);
}

TEST_F(WorkerOcServiceImplTest, BatchGetUnlocksLaterCompletionsWhileFirstReadIsPending)
{
    constexpr char waitPoint[] = "worker.SpillReadBatch.beforeCompletionWait";
    DS_ASSERT_OK(inject::Set(waitPoint, "call()"));
    Raii clearWait([&] { (void)inject::Clear(waitPoint); });
    auto request = std::make_shared<GetRequest>(AccessRecorderKey::DS_POSIX_GET);
    std::unordered_map<std::string, std::shared_ptr<SafeObjType>> entries;
    for (const std::string key : { "a", "b", "c" }) {
        AddReadableObject(key);
        DS_ASSERT_OK(objectTable_->Get(key, entries[key]));
        (*entries[key])->stateInfo.SetIncompleted(true);
        (*entries[key])->stateInfo.SetSpillState(true);
        request->GetObjects().try_emplace(key);
    }
    BINEXPECT_CALL(&PrepareSpilledObjectRead, (_, _, _, _)).WillRepeatedly(Invoke(
        [](ReadObjectKV &, std::shared_ptr<WorkerOcEvictionManager>, PreparedSpillRead &read, bool) {
            read.needsRead = true;
            return Status::OK();
        }));
    std::vector<std::shared_ptr<SpillCompletion>> completions;
    std::vector<std::shared_ptr<SafeObjType>> submitted;
    std::future<void> disk;
    BINEXPECT_CALL(&WorkerOcSpill::GetAsync, (_, _, _, _, _)).Times(3).WillRepeatedly(Invoke(
        [&](const std::string &key, void *, size_t, size_t, std::function<void(Status)> ready) {
            auto result = std::make_shared<SpillCompletion>(std::move(ready));
            completions.emplace_back(std::move(result));
            submitted.push_back(entries.at(key));
            if (submitted.size() == entries.size()) {
                disk = std::async(std::launch::async, [&] {
                    EXPECT_TRUE(WaitForInjectPointExecuteCount(waitPoint, 1, std::chrono::seconds(2)));
                    completions[1].reset();
                    completions[2]->CompleteOnce(Status(K_IO_ERROR, "controlled disk completion"));
                    const auto deadline = std::chrono::steady_clock::now() + std::chrono::seconds(2);
                    for (size_t i : { 1u, 2u }) {
                        auto &entry = submitted[i];
                        auto rc = entry->TryWLock();
                        while (rc.IsError() && std::chrono::steady_clock::now() < deadline) {
                            std::this_thread::sleep_for(std::chrono::milliseconds(1));
                            rc = entry->TryWLock();
                        }
                        EXPECT_TRUE(rc.IsOk());
                        if (rc.IsOk()) {
                            entry->WUnlock();
                        }
                    }
                    completions[0]->CompleteOnce(Status(K_IO_ERROR, "controlled disk completion"));
                });
            }
        }));
    auto param = MakeCrudParam();
    WorkerOcServiceGetImpl getImpl(param, nullptr, nullptr, nullptr, localAddress_, nullptr);
    BINEXPECT_CALL(&WorkerOcSpill::HasAsyncReadBackend, ()).WillRepeatedly(Return(true));
    std::set<ReadKey> remote;
    DS_ASSERT_OK(getImpl.TryGetObjectFromLocal(request, remote));
    disk.get();
    EXPECT_EQ(remote.size(), entries.size());
}

TEST_F(WorkerOcServiceImplTest, BatchSpillPoolPressureReleasesCompletedKeyBeforeRetry)
{
    ScopedRequestContext context;
    GetRequestContext()->reqTimeoutDuration.Init(2000);
    DS_ASSERT_OK(evictionManager_->Init(globalRefTable_));
    auto param = MakeCrudParam();
    WorkerOcServiceGetImpl getImpl(param, nullptr, nullptr, nullptr, localAddress_, nullptr);
    auto request = std::make_shared<GetRequest>(AccessRecorderKey::DS_POSIX_GET);
    for (const std::string key : { "first", "second" }) {
        AddReadableObject(key);
        std::shared_ptr<SafeObjType> entry;
        DS_ASSERT_OK(objectTable_->Get(key, entry));
        (*entry)->stateInfo.SetIncompleted(true);
        (*entry)->stateInfo.SetSpillState(true);
        request->GetObjects().try_emplace(key);
    }
    BINEXPECT_CALL(&WorkerOcSpill::HasAsyncReadBackend, ()).WillRepeatedly(Return(true));
    BINEXPECT_CALL(&GetRequest::ReturnToClient, (_)).WillOnce(Return(Status::OK()));
    BINEXPECT_CALL(&PrepareSpilledObjectRead, (_, _, _, _)).WillRepeatedly(Invoke(
        [](ReadObjectKV &, std::shared_ptr<WorkerOcEvictionManager>, PreparedSpillRead &read, bool) {
            read.needsRead = true;
            return Status::OK();
        }));
    SpillReadBufferPool pool;
    std::shared_ptr<uint8_t> held;
    std::function<void(Status)> first;
    std::string firstKey;
    int attempts = 0;
    BINEXPECT_CALL(&WorkerOcSpill::GetAsync, (_, _, _, _, _)).Times(3).WillRepeatedly(Invoke(
        [&](const std::string &key, void *, size_t, size_t, std::function<void(Status)> ready) {
            constexpr size_t block = 4096;
            std::shared_ptr<uint8_t> buffer;
            auto rc = pool.Allocate(block, block, block, buffer, SpillReadAdmission::TRY);
            ++attempts;
            if (attempts == 1) {
                DS_ASSERT_OK(rc);
                firstKey = key;
                held = std::move(buffer);
                first = std::move(ready);
            } else if (held) {
                EXPECT_EQ(rc.GetCode(), K_TRY_AGAIN);
                ready(rc);
                first(Status::OK());
                held.reset();
            } else {
                EXPECT_NE(key, firstKey);
                auto access = std::async(std::launch::async, [&] {
                    std::shared_ptr<SafeObjType> entry;
                    RETURN_IF_NOT_OK(objectTable_->Get(firstKey, entry));
                    RETURN_IF_NOT_OK(entry->TryRLock());
                    Raii unlock([&] { entry->RUnlock(); });
                    EXPECT_TRUE((*entry)->IsShmUnitExistsAndComplete());
                    return Status::OK();
                });
                DS_EXPECT_OK(access.get());
                ready(rc);
            }
        }));
    std::set<ReadKey> remote;
    DS_ASSERT_OK(getImpl.TryGetObjectFromLocal(request, remote));
    EXPECT_TRUE(remote.empty());
    EXPECT_EQ(request->GetReadyCount(), request->GetObjects().size());
    EXPECT_EQ(pool.Used(), 0u);
}

class SpillBatchAdmissionTest : public WorkerOcServiceImplWithAllocatorTest {
protected:
    void SetUp() override
    {
        WorkerOcServiceImplWithAllocatorTest::SetUp();
        DS_ASSERT_OK(evictionManager_->Init(globalRefTable_));
        BINEXPECT_CALL(&WorkerOcSpill::HasAsyncReadBackend, ()).WillRepeatedly(Return(true));
        BINEXPECT_CALL(&WorkerOcSpill::GetAsyncRequestCapacity, ()).WillRepeatedly(Return(capacity));
        BINEXPECT_CALL(&GetRequest::ReturnToClient, (_)).WillRepeatedly(Return(Status::OK()));
    }

    void AddColdKey(const std::string &key)
    {
        AddReadableObject(key);
        std::shared_ptr<SafeObjType> entry;
        DS_ASSERT_OK(objectTable_->Get(key, entry));
        (*entry)->stateInfo.SetIncompleted(true);
        (*entry)->stateInfo.SetSpillState(true);
    }

    std::shared_ptr<GetRequest> Request(const std::string &first, const std::string &second)
    {
        auto request = std::make_shared<GetRequest>(AccessRecorderKey::DS_POSIX_GET);
        request->GetObjects().try_emplace(first);
        request->GetObjects().try_emplace(second);
        return request;
    }

    void MockColdMiss()
    {
        BINEXPECT_CALL(&PrepareSpilledObjectRead, (_, _, _, _)).WillOnce(Invoke(
            [](ReadObjectKV &, std::shared_ptr<WorkerOcEvictionManager>, PreparedSpillRead &read, bool) {
                read.needsRead = true;
                return Status::OK();
            }));
        BINEXPECT_CALL(&WorkerOcSpill::GetAsync, (_, _, _, _, _)).WillOnce(Invoke(
            [](const std::string &, void *, size_t, size_t, std::function<void(Status)> ready) {
                ready(Status(K_IO_ERROR, "controlled cold miss"));
            }));
    }

    std::future<Status> RunGet(std::shared_ptr<GetRequest> request, int64_t timeoutMs = 3000)
    {
        return std::async(std::launch::async, [this, timeoutMs, request = std::move(request)]() mutable {
            ScopedRequestContext context;
            GetRequestContext()->reqTimeoutDuration.Init(timeoutMs);
            std::set<ReadKey> remote;
            return impl_->getProc_->TryGetObjectFromLocal(request, remote);
        });
    }

    bool WaitForQueue()
    {
        auto &get = *impl_->getProc_;
        return WaitForCondition([&] {
            std::lock_guard<bthread::Mutex> lock(get.spillBatchMutex_);
            return !get.spillBatchWaiters_.empty();
        }, std::chrono::seconds(1));
    }

    void ReleaseCapacity()
    {
        auto &get = *impl_->getProc_;
        std::lock_guard<bthread::Mutex> lock(get.spillBatchMutex_);
        get.activeSpillSlots_ -= capacity;
        get.WakeNextSpillBatchLocked();
    }

    static constexpr size_t capacity = 2;
};

TEST_F(SpillBatchAdmissionTest, SlowPrimaryFallbackDoesNotBlockIndependentRefill)
{
    AddColdKey("cold");
    AddColdKey("independent");
    AddReadableObject("expired");
    std::shared_ptr<SafeObjType> expired;
    DS_ASSERT_OK(objectTable_->Get("expired", expired));
    (*expired)->stateInfo.SetCacheInvalid(true);
    std::promise<void> entered;
    std::promise<void> release;
    auto gate = release.get_future();
    std::promise<void> submitted;
    BINEXPECT_CALL(&WorkerOcServiceGetImpl::TryGetObjectsFromPrimaryWorker, (_, _, _, _)).WillOnce(Invoke(
        [&](const std::string &, uint64_t, ReadObjectKV &object, std::set<ReadKey> &remote) {
            entered.set_value();
            gate.wait();
            remote.emplace(object.ConstructReadKey());
            return Status(K_RUNTIME_ERROR, "controlled primary failure");
        }));
    BINEXPECT_CALL(&PrepareSpilledObjectRead, (_, _, _, _)).Times(2).WillRepeatedly(Invoke(
        [](ReadObjectKV &, std::shared_ptr<WorkerOcEvictionManager>, PreparedSpillRead &read, bool) {
            read.needsRead = true;
            return Status::OK();
        }));
    BINEXPECT_CALL(&WorkerOcSpill::GetAsync, (_, _, _, _, _)).Times(2).WillRepeatedly(Invoke(
        [&](const std::string &key, void *, size_t, size_t, std::function<void(Status)> ready) {
            if (key == "independent") {
                submitted.set_value();
            }
            ready(Status::OK());
        }));

    auto first = RunGet(Request("cold", "expired"));
    EXPECT_EQ(entered.get_future().wait_for(std::chrono::seconds(1)), std::future_status::ready);
    auto other = RunGet(Request("independent", "missing"));
    EXPECT_EQ(submitted.get_future().wait_for(std::chrono::seconds(1)), std::future_status::ready);
    release.set_value();
    DS_EXPECT_OK(first.get());
    DS_EXPECT_OK(other.get());
    EXPECT_EQ(impl_->getProc_->activeSpillSlots_, 0u);
}

TEST_F(SpillBatchAdmissionTest, ContendedColdKeyMustAcquireSlotBeforeSynchronousRead)
{
    AddColdKey("cold");
    std::shared_ptr<SafeObjType> entry;
    DS_ASSERT_OK(objectTable_->Get("cold", entry));
    constexpr char beforeLock[] = "worker.PreProcessGetObject.afterTableGetBeforeWLock";
    DS_ASSERT_OK(inject::Set(beforeLock, "call()"));
    Raii clear([&] { (void)inject::Clear(beforeLock); });
    auto &get = *impl_->getProc_;
    get.activeSpillSlots_ = capacity;
    std::atomic<int> attempts{ 0 };
    BINEXPECT_CALL(&PrepareSpilledObjectRead, (_, _, _, _)).WillOnce(Invoke(
        [&](ReadObjectKV &, std::shared_ptr<WorkerOcEvictionManager>, PreparedSpillRead &, bool retry) {
            ++attempts;
            EXPECT_FALSE(retry);
            std::lock_guard<bthread::Mutex> lock(get.spillBatchMutex_);
            EXPECT_EQ(get.activeSpillSlots_, 1u);
            return Status(K_IO_ERROR, "controlled synchronous failure");
        }));
    DS_ASSERT_OK(entry->RLock());
    auto pending = RunGet(Request("cold", "missing"));
    EXPECT_TRUE(WaitForInjectPointExecuteCount(beforeLock, 1, std::chrono::seconds(1)));
    entry->RUnlock();
    EXPECT_TRUE(WaitForQueue());
    EXPECT_EQ(attempts.load(), 0);
    if (entry->TryWLock().IsOk()) {
        entry->WUnlock();
    } else {
        ADD_FAILURE() << "Waiting for admission held the object lock";
    }
    ReleaseCapacity();
    DS_EXPECT_OK(pending.get());
    EXPECT_EQ(attempts.load(), 1);
    EXPECT_EQ(get.activeSpillSlots_, 0u);
}

TEST_F(SpillBatchAdmissionTest, QueuedBatchReleasesAndRechecksMemoryHits)
{
    auto request = Request("first", "second");
    auto it = request->GetObjects().begin();
    const auto hotKey = (it++)->first;
    const std::string value = "replacement";
    AddTransferableObject(hotKey, value.size());
    auto replacement = std::make_shared<ShmUnit>();
    DS_ASSERT_OK(replacement->AllocateMemory("", value.size(), false));
    std::copy(value.begin(), value.end(), static_cast<char *>(replacement->GetPointer()));
    AddColdKey(it->first);
    std::shared_ptr<SafeObjType> hot;
    DS_ASSERT_OK(objectTable_->Get(hotKey, hot));
    std::weak_ptr<ShmUnit> old = (*hot)->GetShmUnit();
    const auto before = CacheHitInfo::Instance().GetHitInfo();
    auto &get = *impl_->getProc_;
    get.activeSpillSlots_ = capacity;
    MockColdMiss();

    auto pending = RunGet(request);
    ASSERT_TRUE(WaitForQueue());
    DS_ASSERT_OK(hot->WLock());
    EXPECT_EQ(CacheHitInfo::Instance().GetHitInfo(), before);
    DS_EXPECT_OK((*hot)->FreeResources());
    EXPECT_TRUE(old.expired());
    (*hot)->SetShmUnit(replacement);
    (*hot)->SetCreateTime(2);
    hot->WUnlock();
    ReleaseCapacity();
    DS_ASSERT_OK(pending.get());
    const auto &params = request->GetObjects().at(hotKey).params;
    ASSERT_NE(params, nullptr);
    EXPECT_EQ(params->version, 2u);
    ASSERT_EQ(params->shmUnit, replacement);
    ASSERT_EQ(params->dataSize, value.size());
    EXPECT_EQ(std::string(static_cast<char *>(params->shmUnit->GetPointer()), params->dataSize), value);
    EXPECT_EQ(CacheHitInfo::Instance().GetHitInfo(), ExpectedHitInfoWithMemDelta(before, 1));
    EXPECT_EQ(get.activeSpillSlots_, 0u);
}

TEST_F(SpillBatchAdmissionTest, QueuedMemoryHitRecheckHonorsReadLockDeadline)
{
    auto request = Request("first", "second");
    auto it = request->GetObjects().begin();
    const auto &hotKey = (it++)->first;
    AddTransferableObject(hotKey, 128);
    AddColdKey(it->first);
    MockColdMiss();
    constexpr char recheck[] = "worker.PreProcessGetObject.begin";
    DS_ASSERT_OK(inject::Set(recheck, "call()"));
    Raii clear([&] { (void)inject::Clear(recheck); });
    std::shared_ptr<SafeObjType> hot;
    DS_ASSERT_OK(objectTable_->Get(hotKey, hot));
    const auto before = CacheHitInfo::Instance().GetHitInfo();
    auto &get = *impl_->getProc_;
    get.activeSpillSlots_ = capacity;
    auto pending = RunGet(request, 400);
    ASSERT_TRUE(WaitForQueue());
    DS_ASSERT_OK(hot->WLock());
    ReleaseCapacity();
    EXPECT_TRUE(WaitForInjectPointExecuteCount(recheck, 1, std::chrono::seconds(1)));
    const auto state = pending.wait_for(std::chrono::seconds(1));
    hot->WUnlock();
    EXPECT_EQ(state, std::future_status::ready);
    DS_ASSERT_OK(pending.get());
    EXPECT_EQ(request->GetObjects().at(hotKey).rc.GetCode(), K_RPC_DEADLINE_EXCEEDED);
    EXPECT_EQ(request->GetObjects().at(hotKey).params, nullptr);
    EXPECT_EQ(CacheHitInfo::Instance().GetHitInfo(), before);
    EXPECT_TRUE(get.spillBatchWaiters_.empty());
    EXPECT_EQ(get.activeSpillSlots_, 0u);
    DS_ASSERT_OK(hot->TryWLock());
    hot->WUnlock();
}

TEST_F(SpillBatchAdmissionTest, DeferredColdReadHonorsWriteLockDeadline)
{
    auto request = Request("cold", "missing");
    AddColdKey("cold");
    std::shared_ptr<SafeObjType> cold;
    DS_ASSERT_OK(objectTable_->Get("cold", cold));
    constexpr char beforeLock[] = "worker.PreProcessGetObject.afterTableGetBeforeWLock";
    DS_ASSERT_OK(inject::Set(beforeLock, "call()"));
    Raii clear([&] { (void)inject::Clear(beforeLock); });
    BINEXPECT_CALL(&PrepareSpilledObjectRead, (_, _, _, _)).Times(0);
    const auto before = CacheHitInfo::Instance().GetHitInfo();
    DS_ASSERT_OK(cold->RLock());
    auto pending = RunGet(request, 400);
    EXPECT_TRUE(WaitForInjectPointExecuteCount(beforeLock, 1, std::chrono::seconds(1)));
    const auto state = pending.wait_for(std::chrono::seconds(1));
    cold->RUnlock();
    EXPECT_EQ(state, std::future_status::ready);
    DS_ASSERT_OK(pending.get());
    EXPECT_EQ(request->GetObjects().at("cold").rc.GetCode(), K_RPC_DEADLINE_EXCEEDED);
    EXPECT_EQ(request->GetObjects().at("cold").params, nullptr);
    EXPECT_EQ(CacheHitInfo::Instance().GetHitInfo(), before);
    EXPECT_EQ(impl_->getProc_->activeSpillSlots_, 0u);
    DS_ASSERT_OK(cold->TryWLock());
    cold->WUnlock();
}

TEST_F(SpillBatchAdmissionTest, ContentionAfterAdmissionReleasesSlotBeforeLockTimeout)
{
    auto request = Request("cold", "missing");
    AddColdKey("cold");
    std::shared_ptr<SafeObjType> cold;
    DS_ASSERT_OK(objectTable_->Get("cold", cold));
    constexpr char beforeLock[] = "worker.PreProcessGetObject.afterTableGetBeforeWLock";
    DS_ASSERT_OK(inject::Set(beforeLock, "call()"));
    Raii clear([&] { (void)inject::Clear(beforeLock); });
    BINEXPECT_CALL(&PrepareSpilledObjectRead, (_, _, _, _)).Times(0);
    auto &get = *impl_->getProc_;
    get.activeSpillSlots_ = capacity;
    DS_ASSERT_OK(cold->RLock());
    auto pending = RunGet(request, 400);
    EXPECT_TRUE(WaitForInjectPointExecuteCount(beforeLock, 1, std::chrono::seconds(1)));
    cold->RUnlock();
    ASSERT_TRUE(WaitForQueue());
    DS_ASSERT_OK(cold->RLock());
    ReleaseCapacity();
    EXPECT_TRUE(WaitForCondition([&] {
        std::lock_guard<bthread::Mutex> lock(get.spillBatchMutex_);
        return get.spillBatchWaiters_.empty() && get.activeSpillSlots_ == 0;
    }, std::chrono::seconds(1)));
    EXPECT_EQ(pending.wait_for(std::chrono::milliseconds(10)), std::future_status::timeout);
    const auto state = pending.wait_for(std::chrono::seconds(1));
    cold->RUnlock();
    EXPECT_EQ(state, std::future_status::ready);
    DS_ASSERT_OK(pending.get());
    EXPECT_EQ(request->GetObjects().at("cold").rc.GetCode(), K_RPC_DEADLINE_EXCEEDED);
    EXPECT_EQ(request->GetObjects().at("cold").params, nullptr);
    DS_ASSERT_OK(cold->TryWLock());
    cold->WUnlock();
}

TEST_F(WorkerOcServiceImplTest, SpillBatchAdmissionHonorsDeadlineWithoutHoldingObjectLock)
{
    ScopedRequestContext context;
    auto param = MakeCrudParam();
    WorkerOcServiceGetImpl getImpl(param, nullptr, nullptr, nullptr, localAddress_, nullptr);
    constexpr size_t capacity = 2;
    BINEXPECT_CALL(&WorkerOcSpill::HasAsyncReadBackend, ()).WillRepeatedly(Return(true));
    BINEXPECT_CALL(&WorkerOcSpill::GetAsyncRequestCapacity, ()).WillRepeatedly(Return(capacity));
    BINEXPECT_CALL(&GetRequest::ReturnToClient, (_)).WillOnce(Return(Status::OK()));
    BINEXPECT_CALL(&PrepareSpilledObjectRead, (_, _, _, _)).Times(0);
    getImpl.activeSpillSlots_ = capacity;
    const std::string key = "waiting-spill";
    AddReadableObject(key);
    std::shared_ptr<SafeObjType> entry;
    DS_ASSERT_OK(objectTable_->Get(key, entry));
    (*entry)->stateInfo.SetIncompleted(true);
    (*entry)->stateInfo.SetSpillState(true);
    auto request = std::make_shared<GetRequest>(AccessRecorderKey::DS_POSIX_GET);
    request->GetObjects().try_emplace(key);
    request->GetObjects().try_emplace("missing");
    GetRequestContext()->reqTimeoutDuration.Init(50);
    std::set<ReadKey> remote;
    DS_ASSERT_OK(getImpl.TryGetObjectFromLocal(request, remote));
    EXPECT_TRUE(remote.empty());
    EXPECT_EQ(request->GetObjects().at(key).rc.GetCode(), K_RPC_DEADLINE_EXCEEDED);
    EXPECT_EQ(getImpl.activeSpillSlots_, capacity);
    DS_ASSERT_OK(entry->TryWLock());
    entry->WUnlock();
}

TEST_F(WorkerOcServiceImplTest, TimedOutSpillBatchWakesSmallerSuccessor)
{
    auto param = MakeCrudParam();
    WorkerOcServiceGetImpl getImpl(param, nullptr, nullptr, nullptr, localAddress_, nullptr);
    constexpr size_t capacity = 3;
    getImpl.activeSpillSlots_ = 1;
    BINEXPECT_CALL(&WorkerOcSpill::HasAsyncReadBackend, ()).WillRepeatedly(Return(true));
    BINEXPECT_CALL(&WorkerOcSpill::GetAsyncRequestCapacity, ()).WillRepeatedly(Return(capacity));
    BINEXPECT_CALL(&GetRequest::ReturnToClient, (_)).WillOnce(Return(Status::OK()));
    BINEXPECT_CALL(&PrepareSpilledObjectRead, (_, _, _, _)).Times(1).WillOnce(Invoke(
        [](ReadObjectKV &, std::shared_ptr<WorkerOcEvictionManager>, PreparedSpillRead &read, bool) {
            read.needsRead = true;
            return Status::OK();
        }));
    BINEXPECT_CALL(&WorkerOcSpill::GetAsync, (_, _, _, _, _)).Times(1).WillOnce(Invoke(
        [](const std::string &key, void *, size_t, size_t, std::function<void(Status)> ready) {
            EXPECT_EQ(key, "second");
            ready(Status(K_IO_ERROR, "controlled completion"));
        }));
    for (const std::string key : { "first", "second" }) {
        AddReadableObject(key);
        std::shared_ptr<SafeObjType> entry;
        DS_ASSERT_OK(objectTable_->Get(key, entry));
        (*entry)->stateInfo.SetIncompleted(true);
        (*entry)->stateInfo.SetSpillState(true);
    }
    auto get = [&](const std::string &key, int timeoutMs, size_t count) {
        ScopedRequestContext context;
        GetRequestContext()->reqTimeoutDuration.Init(timeoutMs);
        auto request = std::make_shared<GetRequest>(AccessRecorderKey::DS_POSIX_GET);
        request->GetObjects().try_emplace(key);
        for (size_t i = 1; i < count; ++i) {
            request->GetObjects().try_emplace("missing" + std::to_string(i));
        }
        std::set<ReadKey> remote;
        DS_EXPECT_OK(getImpl.TryGetObjectFromLocal(request, remote));
        return request->GetObjects().at(key).rc.GetCode();
    };
    auto first = std::async(std::launch::async, get, "first", 500, capacity);
    ASSERT_TRUE(WaitForCondition([&] {
        std::lock_guard<bthread::Mutex> lock(getImpl.spillBatchMutex_);
        return !getImpl.spillBatchWaiters_.empty();
    }, std::chrono::seconds(2)));
    auto second = std::async(std::launch::async, get, "second", 2000, capacity - 1);
    ASSERT_TRUE(WaitForCondition([&] {
        std::lock_guard<bthread::Mutex> lock(getImpl.spillBatchMutex_);
        return getImpl.spillBatchWaiters_.head() != getImpl.spillBatchWaiters_.tail();
    }, std::chrono::seconds(1)));
    EXPECT_EQ(first.get(), K_RPC_DEADLINE_EXCEEDED);
    EXPECT_EQ(second.get(), K_OK);
    EXPECT_TRUE(getImpl.spillBatchWaiters_.empty());
    EXPECT_EQ(getImpl.activeSpillSlots_, 1u);
}

TEST_F(WorkerOcServiceImplTest, BatchSpillCapacityRetryStopsAtDeadline)
{
    ScopedRequestContext context;
    GetRequestContext()->reqTimeoutDuration.Init(50);
    auto request = std::make_shared<GetRequest>(AccessRecorderKey::DS_POSIX_GET);
    const std::string key = "saturated";
    AddReadableObject(key);
    std::shared_ptr<SafeObjType> entry;
    DS_ASSERT_OK(objectTable_->Get(key, entry));
    (*entry)->stateInfo.SetIncompleted(true);
    (*entry)->stateInfo.SetSpillState(true);
    request->GetObjects().try_emplace(key);
    request->GetObjects().try_emplace("missing");
    BINEXPECT_CALL(&WorkerOcSpill::HasAsyncReadBackend, ()).WillRepeatedly(Return(true));
    BINEXPECT_CALL(&WorkerOcSpill::GetAsyncRequestCapacity, ()).WillRepeatedly(Return(2u));
    BINEXPECT_CALL(&GetRequest::ReturnToClient, (_)).WillOnce(Return(Status::OK()));
    BINEXPECT_CALL(&PrepareSpilledObjectRead, (_, _, _, _)).WillRepeatedly(Invoke(
        [](ReadObjectKV &, std::shared_ptr<WorkerOcEvictionManager>, PreparedSpillRead &read, bool) {
            read.needsRead = true;
            return Status::OK();
        }));
    BINEXPECT_CALL(&WorkerOcSpill::GetAsync, (_, _, _, _, _)).Times(AtLeast(1)).WillRepeatedly(Invoke(
        [](const std::string &, void *, size_t, size_t, std::function<void(Status)> ready) {
            ready(Status(K_TRY_AGAIN, "engine full"));
        }));
    auto param = MakeCrudParam();
    WorkerOcServiceGetImpl getImpl(param, nullptr, nullptr, nullptr, localAddress_, nullptr);
    std::set<ReadKey> remote;
    DS_ASSERT_OK(getImpl.TryGetObjectFromLocal(request, remote));
    EXPECT_EQ(getImpl.activeSpillSlots_, 0u);
    EXPECT_TRUE(remote.empty());
    EXPECT_EQ(request->GetObjects().at(key).rc.GetCode(), K_RPC_DEADLINE_EXCEEDED);
    DS_ASSERT_OK(entry->TryWLock());
    EXPECT_TRUE((*entry)->stateInfo.IsIncomplete());
    entry->WUnlock();
}

TEST_F(WorkerOcServiceImplTest, GetLocationCleanupUsesNormalCause)
{
    const std::string objectKey = "object";
    placement_.SetOwner(objectKey, localAddress_);
    auto api = std::make_shared<FakeWorkerMasterOCApi>(localAddress_);
    auto apiManager = std::make_shared<FakeWorkerMasterApiManager>(localAddress_, metadataRoute_);
    apiManager->SetApi(api);
    WorkerOcServiceCrudParam param = MakeCrudParam(apiManager);
    WorkerOcServiceGetImpl getImpl(param, nullptr, nullptr, nullptr, localAddress_, nullptr);

    DS_ASSERT_OK(getImpl.RemoveLocation(objectKey, UINT64_MAX));

    auto requests = api->RemoveMetaRequests();
    ASSERT_EQ(requests.size(), 1U);
    EXPECT_EQ(requests.front().cause(), master::RemoveMetaReqPb::NORMAL);
}

TEST_F(WorkerOcServiceImplTest, DeviceBatchRemoteGetReservesCleanupBudgetBeforeRetry)
{
    constexpr uint64_t queryMetaVersion = 61;
    constexpr int64_t retryCleanupWindowMs = 50;
    constexpr int64_t initialTimeoutMs = 1'000;
    constexpr int secondQueryMetaCall = 2;
    constexpr char remainingTimeInject[] = "worker.device_remote_get.remaining_time_ms";
    const std::string finalRetryKey = "device-a-final-retry";
    const std::string secondAttemptFailureKey = "device-z-second-failure";
    const std::string firstAttemptFailureKey = "device-zz-first-failure";
    std::vector<std::string> remoteObjectKeys{ finalRetryKey, secondAttemptFailureKey, firstAttemptFailureKey };
    for (const auto &key : remoteObjectKeys) {
        placement_.SetOwner(key, localAddress_);
    }
    auto api = std::make_shared<FakeWorkerMasterOCApi>(localAddress_);
    api->SetQueryMetaHandler([&](int callCount, master::QueryMetaRspPb &rsp) {
        AddDeviceRemoteGetMeta(rsp, finalRetryKey, queryMetaVersion, localAddress_, DataFormat::BINARY, "");
        if (callCount <= secondQueryMetaCall) {
            const std::string address = callCount == secondQueryMetaCall ? localAddress_.ToString() : "";
            AddDeviceRemoteGetMeta(rsp, secondAttemptFailureKey, queryMetaVersion, localAddress_, DataFormat::BINARY,
                                   address);
        }
        if (callCount == 1) {
            AddDeviceRemoteGetMeta(rsp, firstAttemptFailureKey, queryMetaVersion, localAddress_, DataFormat::BINARY,
                                   localAddress_.ToString());
        }
        return Status::OK();
    });
    api->SetRemoveMetaHandler([](master::RemoveMetaReqPb &request, master::RemoveMetaRspPb &response) {
        *response.mutable_success_ids() = { request.ids().begin(), request.ids().end() };
        return Status::OK();
    });
    auto apiManager = std::make_shared<FakeWorkerMasterApiManager>(localAddress_, metadataRoute_);
    apiManager->SetApi(api);
    WorkerOcServiceCrudParam param = MakeCrudParam(apiManager);
    impl_->getProc_ = std::make_shared<WorkerOcServiceGetImpl>(param, nullptr, nullptr, nullptr, localAddress_,
                                                               nullptr);
    WorkerDeviceOcManager deviceManager(impl_.get());
    GetDeviceObjectReqPb req;
    auto request = std::make_shared<GetDeviceObjectRequest>(remoteObjectKeys, nullptr,
                                                            ClientKey::Intern("device-client"), 0, req);
    ScopedRequestContext requestContext;
    GetRequestContext()->reqTimeoutDuration.Init(initialTimeoutMs);
    DS_ASSERT_OK(inject::Set(remainingTimeInject,
                             FormatString("1*call(%ld)->1*call(%ld)->1*call(0)", initialTimeoutMs,
                                          retryCleanupWindowMs)));
    Raii clearRemainingTimeInject([&]() { (void)inject::Clear(remainingTimeInject); });

    DS_ASSERT_OK(deviceManager.TryGetDeviceObjectFromRemote(0, request, remoteObjectKeys));

    EXPECT_EQ(api->QueryMetaCallCount(), secondQueryMetaCall);
    ExpectRollbackCleanup(api->RemoveMetaRequests(), remoteObjectKeys, queryMetaVersion);
}

TEST_F(WorkerOcServiceImplTest, RollbackUnackEmptySingleResponseStopsCleanupRetry)
{
    constexpr uint64_t rollbackVersion = 7;
    const std::string objectKey = "rollback-unack-unsupported-single";
    ScopedRequestContext requestContext;
    GetRequestContext()->reqTimeoutDuration.Init(K_META_MOVING_RETRY_TIMEOUT_MS);
    placement_.SetOwner(objectKey, localAddress_);
    auto api = std::make_shared<FakeWorkerMasterOCApi>(localAddress_);
    auto apiManager = std::make_shared<FakeWorkerMasterApiManager>(localAddress_, metadataRoute_);
    apiManager->SetApi(api);
    WorkerOcServiceCrudParam param = MakeCrudParam(apiManager);
    WorkerOcServiceGetImpl getImpl(param, nullptr, nullptr, nullptr, localAddress_, nullptr);

    getImpl.DeleteObjectsMetaUnacked({ { objectKey, rollbackVersion } });

    auto requests = api->RemoveMetaRequests();
    ASSERT_EQ(requests.size(), 1U);
    EXPECT_EQ(requests.front().cause(), master::RemoveMetaReqPb::ROLLBACK_UNACK);
    EXPECT_THAT(requests.front().ids(), ElementsAre(objectKey));
}

TEST_F(WorkerOcServiceImplTest, RollbackUnackEmptyBatchResponseStopsCleanupRetry)
{
    constexpr uint64_t rollbackVersion = 8;
    const std::string firstKey = "rollback-unack-unsupported-batch-first";
    const std::string secondKey = "rollback-unack-unsupported-batch-second";
    ScopedRequestContext requestContext;
    GetRequestContext()->reqTimeoutDuration.Init(K_META_MOVING_RETRY_TIMEOUT_MS);
    placement_.SetOwner(firstKey, localAddress_);
    placement_.SetOwner(secondKey, localAddress_);
    auto api = std::make_shared<FakeWorkerMasterOCApi>(localAddress_);
    auto apiManager = std::make_shared<FakeWorkerMasterApiManager>(localAddress_, metadataRoute_);
    apiManager->SetApi(api);
    WorkerOcServiceCrudParam param = MakeCrudParam(apiManager);
    WorkerOcServiceGetImpl getImpl(param, nullptr, nullptr, nullptr, localAddress_, nullptr);

    getImpl.DeleteObjectsMetaUnacked({ { firstKey, rollbackVersion }, { secondKey, rollbackVersion } });

    auto requests = api->RemoveMetaRequests();
    ASSERT_EQ(requests.size(), 1U);
    EXPECT_THAT(requests.front().ids(), UnorderedElementsAre(firstKey, secondKey));
}

TEST_F(WorkerOcServiceImplTest, RollbackUnackRetriesBatchRpcNotSupportedFailure)
{
    constexpr uint64_t rollbackVersion = 16;
    const std::string firstKey = "rollback-unack-rpc-not-supported-batch-first";
    const std::string secondKey = "rollback-unack-rpc-not-supported-batch-second";
    ScopedRequestContext requestContext;
    GetRequestContext()->reqTimeoutDuration.Init(K_META_MOVING_RETRY_TIMEOUT_MS);
    placement_.SetOwner(firstKey, localAddress_);
    placement_.SetOwner(secondKey, localAddress_);
    auto api = std::make_shared<FakeWorkerMasterOCApi>(localAddress_);
    size_t calls = 0;
    api->SetRemoveMetaHandler([&](master::RemoveMetaReqPb &request, master::RemoveMetaRspPb &response) {
        if (++calls == 1) {
            return Status(K_NOT_SUPPORTED, "remote batch remove operation is unavailable");
        }
        *response.mutable_success_ids() = { request.ids().begin(), request.ids().end() };
        return Status::OK();
    });
    auto apiManager = std::make_shared<FakeWorkerMasterApiManager>(localAddress_, metadataRoute_);
    apiManager->SetApi(api);
    auto param = MakeCrudParam(apiManager);
    WorkerOcServiceGetImpl getImpl(param, nullptr, nullptr, nullptr, localAddress_, nullptr);

    getImpl.DeleteObjectsMetaUnacked({ { firstKey, rollbackVersion }, { secondKey, rollbackVersion } });

    EXPECT_EQ(api->RemoveMetaRequests().size(), 2U);
}

TEST_F(WorkerOcServiceImplTest, DeleteObjectsMetaUnackedUsesRollbackCause)
{
    constexpr uint64_t rollbackVersion = 9;
    const std::string objectKey = "delete-unacked-rollback-cause";
    ScopedRequestContext requestContext;
    GetRequestContext()->reqTimeoutDuration.Init(K_META_MOVING_RETRY_TIMEOUT_MS);
    placement_.SetOwner(objectKey, localAddress_);
    auto api = std::make_shared<FakeWorkerMasterOCApi>(localAddress_);
    api->SetRemoveMetaHandler([](master::RemoveMetaReqPb &request, master::RemoveMetaRspPb &response) {
        *response.mutable_success_ids() = { request.ids().begin(), request.ids().end() };
        return Status::OK();
    });
    auto apiManager = std::make_shared<FakeWorkerMasterApiManager>(localAddress_, metadataRoute_);
    apiManager->SetApi(api);
    WorkerOcServiceCrudParam param = MakeCrudParam(apiManager);
    WorkerOcServiceGetImpl getImpl(param, nullptr, nullptr, nullptr, localAddress_, nullptr);

    getImpl.DeleteObjectsMetaUnacked({ { objectKey, rollbackVersion } });

    auto requests = api->RemoveMetaRequests();
    ASSERT_EQ(requests.size(), 1U);
    EXPECT_EQ(requests.front().cause(), master::RemoveMetaReqPb::ROLLBACK_UNACK);
    ASSERT_EQ(requests.front().id_with_version_size(), 1);
    EXPECT_EQ(requests.front().id_with_version(0).version(), rollbackVersion);
}

TEST_F(WorkerOcServiceImplTest, RollbackUnackEmptyRedirectResponseStopsCleanupRetry)
{
    constexpr uint64_t rollbackVersion = 10;
    const HostPort redirectMaster("127.0.0.1", 18482);
    const std::string objectKey = "redirected-rollback-unack";
    TestDistributedTopology topology(localAddress_, redirectMaster);
    DS_ASSERT_OK(topology.InitStatus());
    auto redirectApi = std::make_shared<FakeWorkerMasterOCApi>(redirectMaster);
    auto apiManager = std::make_shared<FakeWorkerMasterApiManager>(localAddress_, *topology.Route());
    apiManager->SetApi(redirectMaster, redirectApi);
    WorkerOcServiceCrudParam param = MakeCrudParam(apiManager, topology.Route(), topology.EndpointPolicy());
    TestWorkerOcServiceCrudCommonApi common(param);
    master::RemoveMetaRspPb response;
    auto *redirect = response.add_info();
    redirect->set_redirect_meta_address(redirectMaster.ToString());
    redirect->add_change_meta_ids(objectKey);
    std::vector<std::string> failedIds;
    std::vector<std::string> needMigrateIds;
    std::vector<std::string> needWaitIds;
    std::vector<std::string> needL2CacheIds;

    DS_ASSERT_OK(common.RemoveMetadataFromRedirectMaster(
        response, master::RemoveMetaReqPb::ROLLBACK_UNACK, localAddress_.ToString(),
        { { objectKey, rollbackVersion } }, failedIds, needMigrateIds, needWaitIds, needL2CacheIds, ""));

    EXPECT_TRUE(failedIds.empty());
    auto requests = redirectApi->RemoveMetaRequests();
    ASSERT_EQ(requests.size(), 1U);
    EXPECT_EQ(requests.front().cause(), master::RemoveMetaReqPb::ROLLBACK_UNACK);
}

TEST_F(WorkerOcServiceImplTest, RollbackUnackRedirectRpcNotSupportedRemainsRetryable)
{
    constexpr uint64_t rollbackVersion = 17;
    const HostPort redirectMaster("127.0.0.1", 18482);
    const std::string objectKey = "redirected-rollback-unack-rpc-not-supported";
    TestDistributedTopology topology(localAddress_, redirectMaster);
    DS_ASSERT_OK(topology.InitStatus());
    auto redirectApi = std::make_shared<FakeWorkerMasterOCApi>(redirectMaster);
    redirectApi->SetRemoveMetaHandler([](master::RemoveMetaReqPb &, master::RemoveMetaRspPb &) {
        return Status(K_NOT_SUPPORTED, "remote redirect remove operation is unavailable");
    });
    auto apiManager = std::make_shared<FakeWorkerMasterApiManager>(localAddress_, *topology.Route());
    apiManager->SetApi(redirectMaster, redirectApi);
    WorkerOcServiceCrudParam param = MakeCrudParam(apiManager, topology.Route(), topology.EndpointPolicy());
    TestWorkerOcServiceCrudCommonApi common(param);
    master::RemoveMetaRspPb response;
    auto *redirect = response.add_info();
    redirect->set_redirect_meta_address(redirectMaster.ToString());
    redirect->add_change_meta_ids(objectKey);
    std::vector<std::string> failedIds;
    std::vector<std::string> needMigrateIds;
    std::vector<std::string> needWaitIds;
    std::vector<std::string> needL2CacheIds;

    DS_ASSERT_OK(common.RemoveMetadataFromRedirectMaster(
        response, master::RemoveMetaReqPb::ROLLBACK_UNACK, localAddress_.ToString(),
        { { objectKey, rollbackVersion } }, failedIds, needMigrateIds, needWaitIds, needL2CacheIds, ""));

    EXPECT_THAT(failedIds, ElementsAre(objectKey));
}

TEST_F(WorkerOcServiceImplTest, RollbackUnackRetriesTransportFailure)
{
    constexpr uint64_t rollbackVersion = 11;
    const std::string objectKey = "rollback-unack-transport-retry";
    ScopedRequestContext requestContext;
    GetRequestContext()->reqTimeoutDuration.Init(K_META_MOVING_RETRY_TIMEOUT_MS);
    placement_.SetOwner(objectKey, localAddress_);
    auto api = std::make_shared<FakeWorkerMasterOCApi>(localAddress_);
    size_t calls = 0;
    api->SetRemoveMetaHandler([&](master::RemoveMetaReqPb &request, master::RemoveMetaRspPb &response) {
        if (++calls == 1) {
            return Status(K_RPC_UNAVAILABLE, "transient rollback failure");
        }
        *response.mutable_success_ids() = { request.ids().begin(), request.ids().end() };
        return Status::OK();
    });
    auto apiManager = std::make_shared<FakeWorkerMasterApiManager>(localAddress_, metadataRoute_);
    apiManager->SetApi(api);
    auto param = MakeCrudParam(apiManager);
    WorkerOcServiceGetImpl getImpl(param, nullptr, nullptr, nullptr, localAddress_, nullptr);

    getImpl.DeleteObjectsMetaUnacked({ { objectKey, rollbackVersion } });

    EXPECT_EQ(api->RemoveMetaRequests().size(), 2U);
}

TEST_F(WorkerOcServiceImplTest, RollbackUnackRetriesRpcNotSupportedFailure)
{
    constexpr uint64_t rollbackVersion = 15;
    const std::string objectKey = "rollback-unack-rpc-not-supported";
    ScopedRequestContext requestContext;
    GetRequestContext()->reqTimeoutDuration.Init(K_META_MOVING_RETRY_TIMEOUT_MS);
    placement_.SetOwner(objectKey, localAddress_);
    auto api = std::make_shared<FakeWorkerMasterOCApi>(localAddress_);
    size_t calls = 0;
    api->SetRemoveMetaHandler([&](master::RemoveMetaReqPb &request, master::RemoveMetaRspPb &response) {
        if (++calls == 1) {
            return Status(K_NOT_SUPPORTED, "remote remove operation is unavailable");
        }
        *response.mutable_success_ids() = { request.ids().begin(), request.ids().end() };
        return Status::OK();
    });
    auto apiManager = std::make_shared<FakeWorkerMasterApiManager>(localAddress_, metadataRoute_);
    apiManager->SetApi(api);
    auto param = MakeCrudParam(apiManager);
    WorkerOcServiceGetImpl getImpl(param, nullptr, nullptr, nullptr, localAddress_, nullptr);

    getImpl.DeleteObjectsMetaUnacked({ { objectKey, rollbackVersion } });

    EXPECT_EQ(api->RemoveMetaRequests().size(), 2U);
}

TEST_F(WorkerOcServiceImplTest, RollbackUnackRetriesExplicitFailure)
{
    constexpr uint64_t rollbackVersion = 12;
    const std::string firstKey = "rollback-unack-explicit-failure";
    const std::string secondKey = "rollback-unack-missing-result";
    ScopedRequestContext requestContext;
    GetRequestContext()->reqTimeoutDuration.Init(K_META_MOVING_RETRY_TIMEOUT_MS);
    placement_.SetOwner(firstKey, localAddress_);
    placement_.SetOwner(secondKey, localAddress_);
    auto api = std::make_shared<FakeWorkerMasterOCApi>(localAddress_);
    size_t calls = 0;
    api->SetRemoveMetaHandler([&](master::RemoveMetaReqPb &request, master::RemoveMetaRspPb &response) {
        if (++calls == 1) {
            response.add_failed_ids(firstKey);
            response.add_success_ids(secondKey);
        } else {
            *response.mutable_success_ids() = { request.ids().begin(), request.ids().end() };
        }
        return Status::OK();
    });
    auto apiManager = std::make_shared<FakeWorkerMasterApiManager>(localAddress_, metadataRoute_);
    apiManager->SetApi(api);
    auto param = MakeCrudParam(apiManager);
    WorkerOcServiceGetImpl getImpl(param, nullptr, nullptr, nullptr, localAddress_, nullptr);

    getImpl.DeleteObjectsMetaUnacked({ { firstKey, rollbackVersion }, { secondKey, rollbackVersion } });

    auto requests = api->RemoveMetaRequests();
    ASSERT_EQ(requests.size(), 2U);
    EXPECT_THAT(requests.back().ids(), ElementsAre(firstKey));
}

TEST_F(WorkerOcServiceImplTest, RollbackUnackRetriesMissingPartialResult)
{
    constexpr uint64_t rollbackVersion = 13;
    const std::string acknowledgedKey = "rollback-unack-acknowledged-result";
    const std::string missingKey = "rollback-unack-missing-result";
    ScopedRequestContext requestContext;
    GetRequestContext()->reqTimeoutDuration.Init(K_META_MOVING_RETRY_TIMEOUT_MS);
    placement_.SetOwner(acknowledgedKey, localAddress_);
    placement_.SetOwner(missingKey, localAddress_);
    auto api = std::make_shared<FakeWorkerMasterOCApi>(localAddress_);
    size_t calls = 0;
    api->SetRemoveMetaHandler([&](master::RemoveMetaReqPb &request, master::RemoveMetaRspPb &response) {
        if (++calls == 1) {
            response.add_success_ids(acknowledgedKey);
        } else {
            *response.mutable_success_ids() = { request.ids().begin(), request.ids().end() };
        }
        return Status::OK();
    });
    auto apiManager = std::make_shared<FakeWorkerMasterApiManager>(localAddress_, metadataRoute_);
    apiManager->SetApi(api);
    auto param = MakeCrudParam(apiManager);
    WorkerOcServiceGetImpl getImpl(param, nullptr, nullptr, nullptr, localAddress_, nullptr);

    getImpl.DeleteObjectsMetaUnacked(
        { { acknowledgedKey, rollbackVersion }, { missingKey, rollbackVersion } });

    auto requests = api->RemoveMetaRequests();
    ASSERT_EQ(requests.size(), 2U);
    EXPECT_THAT(requests.back().ids(), ElementsAre(missingKey));
}

TEST_F(WorkerOcServiceImplTest, RollbackUnackRetriesMetaMovingResponse)
{
    constexpr uint64_t rollbackVersion = 14;
    const std::string objectKey = "rollback-unack-meta-moving";
    ScopedRequestContext requestContext;
    GetRequestContext()->reqTimeoutDuration.Init(K_META_MOVING_RETRY_TIMEOUT_MS);
    placement_.SetOwner(objectKey, localAddress_);
    auto api = std::make_shared<FakeWorkerMasterOCApi>(localAddress_);
    size_t calls = 0;
    api->SetRemoveMetaHandler([&](master::RemoveMetaReqPb &request, master::RemoveMetaRspPb &response) {
        if (++calls == 1) {
            response.set_meta_is_moving(true);
        } else {
            *response.mutable_success_ids() = { request.ids().begin(), request.ids().end() };
        }
        return Status::OK();
    });
    auto apiManager = std::make_shared<FakeWorkerMasterApiManager>(localAddress_, metadataRoute_);
    apiManager->SetApi(api);
    auto param = MakeCrudParam(apiManager);
    WorkerOcServiceGetImpl getImpl(param, nullptr, nullptr, nullptr, localAddress_, nullptr);

    getImpl.DeleteObjectsMetaUnacked({ { objectKey, rollbackVersion } });

    EXPECT_EQ(api->RemoveMetaRequests().size(), 2U);
}

TEST_F(WorkerOcServiceImplTest, QueryMetaDataFromMasterReportsMetadataRpcSuccess)
{
    ScopedRequestContext requestContext;
    GetRequestContext()->reqTimeoutDuration.Init(K_META_MOVING_RETRY_TIMEOUT_MS);
    const HostPort masterAddress("127.0.0.1", 18482);
    auto api = std::make_shared<FakeWorkerMasterOCApi>(masterAddress);
    auto apiManager = std::make_shared<FakeWorkerMasterApiManager>(localAddress_, metadataRoute_);
    apiManager->SetApi(api);
    std::vector<std::pair<std::string, StatusCode>> observations;
    WorkerOcServiceCrudParam param = MakeCrudParam(
        apiManager, nullptr, nullptr,
        [&observations](const HostPort &target, const std::string &, const Status &status) {
            observations.emplace_back(target.ToString(), status.GetCode());
        });
    WorkerOcServiceGetImpl getImpl(param, nullptr, nullptr, nullptr, localAddress_, nullptr);
    master::QueryMetaRspPb rsp;
    std::vector<RpcMessage> payloads;

    DS_ASSERT_OK(getImpl.QueryMetaDataFromMasterImpl(masterAddress, K_META_MOVING_RETRY_TIMEOUT_MS, { "obj" }, rsp,
                                                     payloads, false));

    EXPECT_EQ(api->QueryMetaCallCount(), 1);
    EXPECT_THAT(observations, ElementsAre(Pair(masterAddress.ToString(), K_OK)));
}

TEST_F(WorkerOcServiceImplTest, QueryMetaDataFromMasterDoesNotReportLocalRetryBudgetTimeoutAsPeerFailure)
{
    ScopedRequestContext requestContext;
    const HostPort masterAddress("127.0.0.1", 18482);
    auto api = std::make_shared<FakeWorkerMasterOCApi>(masterAddress);
    api->SetQueryMetaHandler([](int, master::QueryMetaRspPb &response) {
        response.set_meta_is_moving(true);
        GetRequestContext()->reqTimeoutDuration.Init(0);
        return Status::OK();
    });
    auto apiManager = std::make_shared<FakeWorkerMasterApiManager>(localAddress_, metadataRoute_);
    apiManager->SetApi(api);
    std::vector<std::pair<std::string, StatusCode>> observations;
    WorkerOcServiceCrudParam param = MakeCrudParam(
        apiManager, nullptr, nullptr,
        [&observations](const HostPort &target, const std::string &, const Status &status) {
            observations.emplace_back(target.ToString(), status.GetCode());
        });
    WorkerOcServiceGetImpl getImpl(param, nullptr, nullptr, nullptr, localAddress_, nullptr);
    master::QueryMetaRspPb rsp;
    std::vector<RpcMessage> payloads;

    GetRequestContext()->reqTimeoutDuration.Init(1000);
    auto rc = getImpl.QueryMetaDataFromMasterImpl(masterAddress, K_META_MOVING_RETRY_TIMEOUT_MS, { "obj" }, rsp,
                                                  payloads, false);

    EXPECT_EQ(rc.GetCode(), K_RPC_DEADLINE_EXCEEDED);
    EXPECT_EQ(api->QueryMetaCallCount(), 1);
    EXPECT_THAT(observations, ElementsAre(Pair(masterAddress.ToString(), K_OK)));
}

TEST_F(WorkerOcServiceImplTest, QueryMetaPreservesSkipAddLocationThroughFanoutAndRedirect)
{
    ScopedRequestContext requestContext;
    const HostPort masterAddress("127.0.0.1", 18482);
    const HostPort redirectAddress("127.0.0.1", 18483);
    auto api = std::make_shared<FakeWorkerMasterOCApi>(masterAddress);
    auto apiManager = std::make_shared<FakeWorkerMasterApiManager>(localAddress_, metadataRoute_);
    apiManager->SetApi(api);
    api->SetQueryMetaHandler([&redirectAddress](int, master::QueryMetaRspPb &response) {
        auto *redirect = response.add_info();
        redirect->set_redirect_meta_address(redirectAddress.ToString());
        redirect->add_change_meta_ids("obj");
        return Status::OK();
    });
    WorkerOcServiceCrudParam param = MakeCrudParam(apiManager);
    WorkerOcServiceGetImpl getImpl(param, nullptr, nullptr, nullptr, localAddress_, nullptr);
    std::unordered_map<HostPort, std::vector<std::string>> groups{ { masterAddress, { "obj" } } };
    for (const bool skipAddLocation : { false, true }) {
        GetRequestContext()->reqTimeoutDuration.Init(K_META_MOVING_RETRY_TIMEOUT_MS);
        std::vector<WorkerOcServiceGetImpl::BatchQueryMetaResult> results(groups.size());
        const auto previousCount = api->QueryMetaRequests().size();
        DS_ASSERT_OK(getImpl.DispatchQueryMetadataGroups(groups, 0, results, skipAddLocation));
        const auto requests = api->QueryMetaRequests();
        constexpr size_t callsPerQuery = 2;
        ASSERT_EQ(requests.size(), previousCount + callsPerQuery);
        EXPECT_TRUE(requests[previousCount].redirect());
        EXPECT_FALSE(requests[previousCount + 1].redirect());
        EXPECT_EQ(requests[previousCount].skip_add_location(), skipAddLocation);
        EXPECT_EQ(requests[previousCount + 1].skip_add_location(), skipAddLocation);
    }
}

TEST_F(WorkerOcServiceImplTest, RedirectGetObjectLocationsMapsMetadataRpcFailure)
{
    const HostPort redirectAddress("127.0.0.1", 18482);
    auto api = std::make_shared<FakeWorkerMasterOCApi>(redirectAddress);
    api->SetGetObjectLocationsStatus(Status(K_RPC_UNAVAILABLE, "redirect unavailable"));
    auto apiManager = std::make_shared<FakeWorkerMasterApiManager>(localAddress_, metadataRoute_);
    apiManager->SetApi(api);
    std::vector<std::pair<std::string, StatusCode>> observations;
    WorkerOcServiceCrudParam param = MakeCrudParam(
        apiManager, nullptr, nullptr,
        [&observations](const HostPort &target, const std::string &, const Status &status) {
            observations.emplace_back(target.ToString(), status.GetCode());
        });
    WorkerOcServiceGetImpl getImpl(param, nullptr, nullptr, nullptr, localAddress_, nullptr);
    google::protobuf::RepeatedPtrField<RedirectMetaInfo> infos;
    auto *info = infos.Add();
    info->set_redirect_meta_address(redirectAddress.ToString());
    info->add_change_meta_ids("obj");
    std::unordered_map<std::string, master::ObjectLocationInfoPb> result;
    Status lastRc;

    DS_ASSERT_OK(getImpl.QueryObjectLocationsFromRedirectMaster(infos, result, lastRc));

    EXPECT_EQ(lastRc.GetCode(), K_METADATA_OWNER_UNAVAILABLE);
    EXPECT_EQ(api->GetObjectLocationsCallCount(), 1);
    EXPECT_THAT(observations, ElementsAre(Pair(redirectAddress.ToString(), K_RPC_UNAVAILABLE)));
}

TEST_F(WorkerOcServiceImplTest, GetMapOfObjectKeysDoesNotReportLocalRetryBudgetTimeoutAsPeerFailure)
{
    ScopedRequestContext requestContext;
    GetRequestContext()->reqTimeoutDuration.Init(1);
    const HostPort masterAddress("127.0.0.1", 18482);
    const std::string objectKey = "obj";
    TestDistributedTopology topology(localAddress_, masterAddress);
    DS_ASSERT_OK(topology.InitStatus());
    topology.SetOwner(objectKey, masterAddress);
    auto api = std::make_shared<FakeWorkerMasterOCApi>(masterAddress);
    master::GetObjectLocationsRspPb movingRsp;
    movingRsp.set_meta_is_moving(true);
    api->SetGetObjectLocationsResponse(movingRsp);
    auto apiManager = std::make_shared<FakeWorkerMasterApiManager>(localAddress_, *topology.Route());
    apiManager->SetApi(api);
    std::vector<std::pair<std::string, StatusCode>> observations;
    WorkerOcServiceCrudParam param = MakeCrudParam(
        apiManager, topology.Route(), topology.EndpointPolicy(),
        [&observations](const HostPort &target, const std::string &, const Status &status) {
            observations.emplace_back(target.ToString(), status.GetCode());
        });
    WorkerOcServiceGetImpl getImpl(param, nullptr, nullptr, nullptr, localAddress_, nullptr);
    std::unordered_map<std::string, master::ObjectLocationInfoPb> result;
    Status lastRc;

    auto rc = getImpl.GetMapOfObjectKeys({ objectKey }, result, lastRc);

    EXPECT_EQ(rc.GetCode(), K_RPC_DEADLINE_EXCEEDED);
    EXPECT_EQ(lastRc.GetCode(), K_RPC_DEADLINE_EXCEEDED);
    EXPECT_EQ(api->GetObjectLocationsCallCount(), 1);
    EXPECT_THAT(observations, ElementsAre(Pair(masterAddress.ToString(), K_OK)));
}

TEST_F(WorkerOcServiceImplTest, GetMapOfObjectKeysMapsOwnerPeerDeadToMetadataOwnerUnavailable)
{
    ScopedRequestContext requestContext;
    GetRequestContext()->reqTimeoutDuration.Init(K_META_MOVING_RETRY_TIMEOUT_MS);
    const HostPort masterAddress("127.0.0.1", 18482);
    const std::string objectKey = "metadata-owner-peer-dead-key";
    TestDistributedTopology topology(localAddress_, masterAddress);
    DS_ASSERT_OK(topology.InitStatus());
    topology.SetOwner(objectKey, masterAddress);
    auto api = std::make_shared<FakeWorkerMasterOCApi>(masterAddress);
    api->SetGetObjectLocationsStatus(Status(K_RPC_PEER_DEAD, "metadata owner refused"));
    auto apiManager = std::make_shared<FakeWorkerMasterApiManager>(localAddress_, *topology.Route());
    apiManager->SetApi(api);
    std::vector<std::pair<std::string, StatusCode>> observations;
    WorkerOcServiceCrudParam param = MakeCrudParam(
        apiManager, topology.Route(), topology.EndpointPolicy(),
        [&observations](const HostPort &target, const std::string &, const Status &status) {
            observations.emplace_back(target.ToString(), status.GetCode());
        });
    WorkerOcServiceGetImpl getImpl(param, nullptr, nullptr, nullptr, localAddress_, nullptr);
    std::unordered_map<std::string, master::ObjectLocationInfoPb> result;
    Status lastRc;

    auto rc = getImpl.GetMapOfObjectKeys({ objectKey }, result, lastRc);

    EXPECT_EQ(rc.GetCode(), K_METADATA_OWNER_UNAVAILABLE);
    EXPECT_EQ(lastRc.GetCode(), K_METADATA_OWNER_UNAVAILABLE);
    EXPECT_TRUE(result.empty());
    EXPECT_EQ(api->GetObjectLocationsCallCount(), 1);
    EXPECT_THAT(observations, ElementsAre(Pair(masterAddress.ToString(), K_RPC_PEER_DEAD)));
}

TEST_F(WorkerOcServiceImplTest, GetMapOfObjectKeysKeepsNonConnectionOwnerError)
{
    ScopedRequestContext requestContext;
    GetRequestContext()->reqTimeoutDuration.Init(K_META_MOVING_RETRY_TIMEOUT_MS);
    const HostPort masterAddress("127.0.0.1", 18482);
    const std::string objectKey = "metadata-owner-runtime-error-key";
    TestDistributedTopology topology(localAddress_, masterAddress);
    DS_ASSERT_OK(topology.InitStatus());
    topology.SetOwner(objectKey, masterAddress);
    auto api = std::make_shared<FakeWorkerMasterOCApi>(masterAddress);
    api->SetGetObjectLocationsStatus(Status(K_RUNTIME_ERROR, "metadata owner internal error"));
    auto apiManager = std::make_shared<FakeWorkerMasterApiManager>(localAddress_, *topology.Route());
    apiManager->SetApi(api);
    std::vector<std::pair<std::string, StatusCode>> observations;
    WorkerOcServiceCrudParam param = MakeCrudParam(
        apiManager, topology.Route(), topology.EndpointPolicy(),
        [&observations](const HostPort &target, const std::string &, const Status &status) {
            observations.emplace_back(target.ToString(), status.GetCode());
        });
    WorkerOcServiceGetImpl getImpl(param, nullptr, nullptr, nullptr, localAddress_, nullptr);
    std::unordered_map<std::string, master::ObjectLocationInfoPb> result;
    Status lastRc;

    auto rc = getImpl.GetMapOfObjectKeys({ objectKey }, result, lastRc);

    EXPECT_EQ(rc.GetCode(), K_RUNTIME_ERROR);
    EXPECT_EQ(lastRc.GetCode(), K_RUNTIME_ERROR);
    EXPECT_THAT(rc.GetMsg(), Not(HasSubstr("Metadata owner RPC failure")));
    EXPECT_TRUE(result.empty());
    EXPECT_EQ(api->GetObjectLocationsCallCount(), 1);
    EXPECT_THAT(observations, ElementsAre(Pair(masterAddress.ToString(), K_RUNTIME_ERROR)));
}

TEST_F(WorkerOcServiceImplTest, BatchExistsValidatesIndicesBeforePublishingResults)
{
    master::BatchExistsReqPb req;
    req.add_object_keys("present");
    req.add_object_keys("missing");
    req.add_object_keys("present");
    master::BatchExistsRspPb rsp;
    rsp.add_not_exist_indices(1);
    std::unordered_set<std::string> exists;
    DS_ASSERT_OK(WorkerOcServiceGetImpl::CollectBatchExistsResults(req, rsp, exists));
    EXPECT_THAT(exists, ElementsAre("present"));

    const std::vector<std::vector<uint32_t>> invalidIndices{ { 3 }, { 1, 1 }, { 2, 1 } };
    for (const auto &indices : invalidIndices) {
        rsp.Clear();
        rsp.mutable_not_exist_indices()->Add(indices.begin(), indices.end());
        exists.clear();
        EXPECT_EQ(WorkerOcServiceGetImpl::CollectBatchExistsResults(req, rsp, exists).GetCode(), K_INVALID);
        EXPECT_TRUE(exists.empty());
    }
    rsp.Clear();
    rsp.set_meta_is_moving(true);
    EXPECT_EQ(WorkerOcServiceGetImpl::CollectBatchExistsResults(req, rsp, exists).GetCode(), K_TRY_AGAIN);
    EXPECT_TRUE(exists.empty());
}

TEST_F(WorkerOcServiceImplTest, BatchExistsGroupsBusinessKeysByOwner)
{
    ScopedRequestContext requestContext;
    GetRequestContext()->reqTimeoutDuration.Init(K_META_MOVING_RETRY_TIMEOUT_MS);
    const HostPort otherAddress("127.0.0.1", 18482);
    const std::vector<std::string> keys{ "a-present", "b-missing", "a-missing", "b-present", "a-present" };
    for (const auto &key : keys) {
        placement_.SetOwner(key, key.front() == 'a' ? localAddress_ : otherAddress);
    }
    auto firstApi = std::make_shared<FakeWorkerMasterOCApi>(localAddress_);
    auto secondApi = std::make_shared<FakeWorkerMasterOCApi>(otherAddress);
    int firstCalls = 0;
    int secondCalls = 0;
    firstApi->batchExistsHandler_ = [&firstCalls](master::BatchExistsReqPb &req, master::BatchExistsRspPb &rsp) {
        ++firstCalls;
        EXPECT_TRUE(req.redirect());
        EXPECT_THAT(req.object_keys(), ElementsAre("a-present", "a-missing", "a-present"));
        rsp.add_not_exist_indices(1);
        return Status::OK();
    };
    secondApi->batchExistsHandler_ = [&secondCalls](master::BatchExistsReqPb &req, master::BatchExistsRspPb &rsp) {
        ++secondCalls;
        EXPECT_TRUE(req.redirect());
        EXPECT_THAT(req.object_keys(), ElementsAre("b-missing", "b-present"));
        rsp.add_not_exist_indices(0);
        return Status::OK();
    };
    auto apiManager = std::make_shared<FakeWorkerMasterApiManager>(localAddress_, metadataRoute_);
    apiManager->SetApi(localAddress_, firstApi);
    apiManager->SetApi(otherAddress, secondApi);
    WorkerOcServiceCrudParam param = MakeCrudParam(apiManager);
    WorkerOcServiceGetImpl getImpl(param, nullptr, nullptr, nullptr, localAddress_, nullptr);
    std::unordered_set<std::string> exists{ "local-hit" };
    DS_ASSERT_OK(getImpl.QueryExistMetadata(keys, exists));
    EXPECT_THAT(exists, testing::UnorderedElementsAre("local-hit", "a-present", "b-present"));
    EXPECT_EQ(firstCalls, 1);
    EXPECT_EQ(secondCalls, 1);

    std::atomic<int> calls{ 0 };
    auto failSecondGroup = [&calls](master::BatchExistsReqPb &, master::BatchExistsRspPb &) {
        return ++calls == 1 ? Status::OK() : Status(K_RPC_UNAVAILABLE, "injected owner failure");
    };
    firstApi->batchExistsHandler_ = failSecondGroup;
    secondApi->batchExistsHandler_ = failSecondGroup;
    exists = { "local-hit" };
    EXPECT_EQ(getImpl.QueryExistMetadata(keys, exists).GetCode(), K_RPC_UNAVAILABLE);
    EXPECT_EQ(calls.load(), 2);
    EXPECT_THAT(exists, ElementsAre("local-hit"));
}

TEST_F(WorkerOcServiceImplTest, BatchExistsQueriesOwnersConcurrentlyAndJoinsFailures)
{
    ScopedRequestContext requestContext;
    TraceGuard traceGuard = Trace::Instance().SetTraceNewID("exists-fanout-test", true);
    auto *parentContext = GetRequestContext();
    const HostPort otherAddress("127.0.0.1", 18482);
    placement_.SetOwner("first", localAddress_);
    placement_.SetOwner("second", otherAddress);
    auto firstApi = std::make_shared<FakeWorkerMasterOCApi>(localAddress_);
    auto secondApi = std::make_shared<FakeWorkerMasterOCApi>(otherAddress);
    auto apiManager = std::make_shared<FakeWorkerMasterApiManager>(localAddress_, metadataRoute_);
    apiManager->SetApi(localAddress_, firstApi);
    apiManager->SetApi(otherAddress, secondApi);
    WorkerOcServiceCrudParam param = MakeCrudParam(apiManager);
    WorkerOcServiceGetImpl getImpl(param, nullptr, nullptr, nullptr, localAddress_, nullptr);
    constexpr int ownerCount = 2;
    for (auto failureCode : { K_OK, K_RPC_UNAVAILABLE, K_RUNTIME_ERROR }) {
        GetRequestContext()->reqTimeoutDuration.Init(K_META_MOVING_RETRY_TIMEOUT_MS);
        std::mutex mutex;
        std::condition_variable cv;
        int entered = 0;
        std::atomic<int> finished{ 0 };
        auto handler = [&](master::BatchExistsReqPb &req, master::BatchExistsRspPb &) {
            EXPECT_NE(GetRequestContext(), parentContext);
            EXPECT_EQ(Trace::Instance().GetTraceID(), "exists-fanout-test");
            auto remaining = GetRequestContext()->reqTimeoutDuration.CalcRealRemainingTime();
            EXPECT_GT(remaining, 0);
            EXPECT_LE(remaining, K_META_MOVING_RETRY_TIMEOUT_MS);
            {
                std::unique_lock<std::mutex> lock(mutex);
                ++entered;
                cv.notify_all();
                EXPECT_TRUE(cv.wait_for(lock, std::chrono::milliseconds(K_META_MOVING_RETRY_TIMEOUT_MS),
                                        [&]() { return entered == ownerCount; }));
            }
            ++finished;
            if (req.object_keys(0) == "second") {
                return Status(failureCode, "injected fanout status");
            }
            return Status::OK();
        };
        firstApi->batchExistsHandler_ = handler;
        secondApi->batchExistsHandler_ = handler;
        std::unordered_set<std::string> exists{ "local-hit" };
        EXPECT_EQ(getImpl.QueryExistMetadata({ "first", "second" }, exists).GetCode(), failureCode);
        EXPECT_EQ(finished.load(), ownerCount);
        if (failureCode == K_OK) {
            EXPECT_THAT(exists, testing::UnorderedElementsAre("local-hit", "first", "second"));
        } else {
            EXPECT_THAT(exists, ElementsAre("local-hit"));
        }
        EXPECT_EQ(GetRequestContext(), parentContext);
        EXPECT_EQ(Trace::Instance().GetTraceID(), "exists-fanout-test");
    }
}

TEST_F(WorkerOcServiceImplTest, BatchExistsRouteFailureDoesNotDispatchOrPublishResults)
{
    ScopedRequestContext requestContext;
    GetRequestContext()->reqTimeoutDuration.Init(K_META_MOVING_RETRY_TIMEOUT_MS);
    placement_.SetOwner("routed", localAddress_);
    auto api = std::make_shared<FakeWorkerMasterOCApi>(localAddress_);
    int calls = 0;
    api->batchExistsHandler_ = [&calls](master::BatchExistsReqPb &, master::BatchExistsRspPb &) {
        ++calls;
        return Status::OK();
    };
    auto apiManager = std::make_shared<FakeWorkerMasterApiManager>(localAddress_, metadataRoute_);
    apiManager->SetApi(api);
    WorkerOcServiceCrudParam param = MakeCrudParam(apiManager);
    WorkerOcServiceGetImpl getImpl(param, nullptr, nullptr, nullptr, localAddress_, nullptr);
    std::unordered_set<std::string> exists{ "local-hit" };
    EXPECT_EQ(getImpl.QueryExistMetadata({ "routed", "unroutable" }, exists).GetCode(), K_NOT_FOUND);
    EXPECT_THAT(exists, ElementsAre("local-hit"));
    DS_ASSERT_OK(getImpl.QueryExistMetadata({}, exists));
    EXPECT_THAT(exists, ElementsAre("local-hit"));
    EXPECT_EQ(calls, 0);
}

TEST_F(WorkerOcServiceImplTest, BatchExistsRedirectUsesSubrequestIndicesAndDoesNotPublishPartialFailure)
{
    ScopedRequestContext requestContext;
    GetRequestContext()->reqTimeoutDuration.Init(K_META_MOVING_RETRY_TIMEOUT_MS);
    const std::vector<std::string> keys{ "present", "missing", "redirect-present", "redirect-missing" };
    for (const auto &key : keys) {
        placement_.SetOwner(key, localAddress_);
    }
    const HostPort redirectAddress("127.0.0.1", 18482);
    auto api = std::make_shared<FakeWorkerMasterOCApi>(localAddress_);
    api->batchExistsHandler_ = [&redirectAddress](master::BatchExistsReqPb &req, master::BatchExistsRspPb &rsp) {
        EXPECT_TRUE(req.redirect());
        rsp.add_not_exist_indices(1);
        auto *info = rsp.add_info();
        info->set_redirect_meta_address(redirectAddress.ToString());
        info->add_change_meta_ids("redirect-missing");
        info->add_change_meta_ids("redirect-present");
        return Status::OK();
    };
    auto redirectApi = std::make_shared<FakeWorkerMasterOCApi>(redirectAddress);
    redirectApi->batchExistsHandler_ = [this](master::BatchExistsReqPb &req, master::BatchExistsRspPb &rsp) {
        EXPECT_FALSE(req.redirect());
        EXPECT_EQ(req.source_worker(), localAddress_.ToString());
        EXPECT_THAT(req.object_keys(), ElementsAre("redirect-missing", "redirect-present"));
        rsp.add_not_exist_indices(0);
        return Status::OK();
    };
    auto apiManager = std::make_shared<FakeWorkerMasterApiManager>(localAddress_, metadataRoute_);
    apiManager->SetApi(api);
    apiManager->SetApi(redirectAddress, redirectApi);
    WorkerOcServiceCrudParam param = MakeCrudParam(apiManager);
    WorkerOcServiceGetImpl getImpl(param, nullptr, nullptr, nullptr, localAddress_, nullptr);
    std::unordered_set<std::string> exists;
    DS_ASSERT_OK(getImpl.QueryExistMetadata(keys, exists));
    EXPECT_THAT(exists, testing::UnorderedElementsAre("present", "redirect-present"));

    redirectApi->batchExistsHandler_ = [](master::BatchExistsReqPb &, master::BatchExistsRspPb &) {
        return Status(K_RPC_UNAVAILABLE, "injected redirect failure");
    };
    exists = { "local-hit" };
    EXPECT_EQ(getImpl.QueryExistMetadata(keys, exists).GetCode(), K_RPC_UNAVAILABLE);
    EXPECT_THAT(exists, ElementsAre("local-hit"));
}

TEST_F(WorkerOcServiceImplTest, BatchExistsRejectsInvalidRedirectResults)
{
    master::BatchExistsReqPb req;
    req.add_object_keys("present");
    master::BatchExistsRspPb rsp;
    auto *info = rsp.add_info();
    info->set_redirect_meta_address("127.0.0.1:18482");
    info->add_change_meta_ids("unexpected");
    std::unordered_set<std::string> exists;
    EXPECT_EQ(WorkerOcServiceGetImpl::CollectBatchExistsResults(req, rsp, exists).GetCode(), K_INVALID);
    EXPECT_TRUE(exists.empty());
    info->set_change_meta_ids(0, "present");
    rsp.add_not_exist_indices(0);
    EXPECT_EQ(WorkerOcServiceGetImpl::CollectBatchExistsResults(req, rsp, exists).GetCode(), K_INVALID);
    EXPECT_TRUE(exists.empty());
    rsp.clear_not_exist_indices();
    DS_ASSERT_OK(WorkerOcServiceGetImpl::CollectBatchExistsResults(req, rsp, exists));
    EXPECT_TRUE(exists.empty());
}

TEST_F(WorkerOcServiceImplTest, BatchExistsRetriesMovingAndHonorsExpiredDeadline)
{
    ScopedRequestContext requestContext;
    GetRequestContext()->reqTimeoutDuration.Init(K_META_MOVING_RETRY_TIMEOUT_MS);
    placement_.SetOwner("present", localAddress_);
    auto api = std::make_shared<FakeWorkerMasterOCApi>(localAddress_);
    int calls = 0;
    api->batchExistsHandler_ = [&calls](master::BatchExistsReqPb &, master::BatchExistsRspPb &rsp) {
        if (++calls == 1) {
            rsp.set_meta_is_moving(true);
            rsp.add_not_exist_indices(0);
        }
        return Status::OK();
    };
    auto apiManager = std::make_shared<FakeWorkerMasterApiManager>(localAddress_, metadataRoute_);
    apiManager->SetApi(api);
    WorkerOcServiceCrudParam param = MakeCrudParam(apiManager);
    WorkerOcServiceGetImpl getImpl(param, nullptr, nullptr, nullptr, localAddress_, nullptr);
    std::unordered_set<std::string> exists;
    DS_ASSERT_OK(getImpl.QueryExistMetadata({ "present" }, exists));
    EXPECT_THAT(exists, ElementsAre("present"));
    EXPECT_EQ(calls, 2);

    GetRequestContext()->reqTimeoutDuration.Init(0);
    exists.clear();
    EXPECT_EQ(getImpl.QueryExistMetadata({ "present" }, exists).GetCode(), K_RPC_DEADLINE_EXCEEDED);
    EXPECT_TRUE(exists.empty());
    EXPECT_EQ(calls, 2);
}

TEST_F(WorkerOcServiceImplTest, QueryObjectLocationsMapsPureMetadataOwnerPeerDead)
{
    ScopedRequestContext requestContext;
    GetRequestContext()->reqTimeoutDuration.Init(K_META_MOVING_RETRY_TIMEOUT_MS);
    const HostPort masterAddress("127.0.0.1", 18482);
    const std::string objectKey = "pure-metadata-owner-peer-dead-key";
    TestDistributedTopology topology(localAddress_, masterAddress);
    DS_ASSERT_OK(topology.InitStatus());
    topology.SetOwner(objectKey, masterAddress);
    auto api = std::make_shared<FakeWorkerMasterOCApi>(masterAddress);
    api->SetPureQueryMetaStatus(Status(K_RPC_PEER_DEAD, "pure metadata owner refused"));
    auto apiManager = std::make_shared<FakeWorkerMasterApiManager>(localAddress_, *topology.Route());
    apiManager->SetApi(api);
    std::vector<std::pair<std::string, StatusCode>> observations;
    WorkerOcServiceCrudParam param = MakeCrudParam(
        apiManager, topology.Route(), topology.EndpointPolicy(),
        [&observations](const HostPort &target, const std::string &, const Status &status) {
            observations.emplace_back(target.ToString(), status.GetCode());
        });
    WorkerOcServiceGetImpl getImpl(param, nullptr, nullptr, nullptr, localAddress_, nullptr);
    std::unordered_map<std::string, QueryAndGetLocationInfoPb> locations;

    auto rc = getImpl.QueryObjectLocations({ objectKey }, locations);

    EXPECT_EQ(rc.GetCode(), K_METADATA_OWNER_UNAVAILABLE);
    EXPECT_TRUE(locations.empty());
    EXPECT_EQ(api->PureQueryMetaCallCount(), 1);
    EXPECT_THAT(observations, ElementsAre(Pair(masterAddress.ToString(), K_RPC_PEER_DEAD)));
}

TEST_F(WorkerOcServiceImplTest, QueryObjectLocationsCarriesServingMasterTopologyVersion)
{
    constexpr uint64_t servingMasterTopologyVersion = 11;
    constexpr uint64_t dataSize = 8 * 1024;
    const HostPort masterAddress("127.0.0.1", 18482);
    const HostPort dataWorkerAddress("127.0.0.1", 18483);
    const std::string objectKey = "versioned-location-key";
    TestDistributedTopology topology(localAddress_, masterAddress);
    DS_ASSERT_OK(topology.InitStatus());
    topology.SetOwner(objectKey, masterAddress);
    auto api = std::make_shared<FakeWorkerMasterOCApi>(masterAddress);
    master::PureQueryMetaRspPb response;
    auto *queryMeta = response.add_query_metas();
    queryMeta->mutable_meta()->set_object_key(objectKey);
    queryMeta->mutable_meta()->set_data_size(dataSize);
    queryMeta->mutable_meta()->set_primary_address(dataWorkerAddress.ToString());
    queryMeta->set_topology_version(servingMasterTopologyVersion);
    api->SetPureQueryMetaResponse(response);
    auto apiManager = std::make_shared<FakeWorkerMasterApiManager>(localAddress_, *topology.Route());
    apiManager->SetApi(api);
    WorkerOcServiceCrudParam param = MakeCrudParam(apiManager, topology.Route(), topology.EndpointPolicy());
    WorkerOcServiceGetImpl getImpl(param, nullptr, nullptr, nullptr, localAddress_, nullptr);
    std::unordered_map<std::string, QueryAndGetLocationInfoPb> locations;

    DS_ASSERT_OK(getImpl.QueryObjectLocations({ objectKey }, locations));
    ASSERT_EQ(locations.count(objectKey), 1u);
    EXPECT_EQ(locations.at(objectKey).topology_version(), servingMasterTopologyVersion);
}

TEST_F(WorkerOcServiceImplTest, BoundHccsSourcesDeduplicateEndpointsNotObjectPositions)
{
    HixlSourceTable sources;
    GetRspPb response;
    HixlSourcePb a, b;
    a.set_hixl_endpoint("192.0.2.1:31000");
    b.set_hixl_endpoint("192.0.2.2:31000");
    EXPECT_EQ(sources.Intern(a, response), 0u);
    EXPECT_EQ(sources.Intern(b, response), 1u);
    a.set_hixl_registration_epoch(2);
    EXPECT_EQ(sources.Intern(a, response), 0u);
    ASSERT_EQ(response.hixl_sources_size(), 2);
    EXPECT_EQ(response.hixl_sources(0).hixl_registration_epoch(), 2u);
    EXPECT_EQ(response.hixl_sources(1).hixl_endpoint(), b.hixl_endpoint());
}

TEST_F(WorkerOcServiceImplWithAllocatorTest, RoceGetReturnsLocalShmAndForwardedHixlInInputOrder)
{
    const auto savedDevices = FLAGS_ascend_device_ids;
    const auto savedType = FLAGS_ascend_transfer_type;
    Raii restore([&] {
        FLAGS_ascend_device_ids = savedDevices;
        FLAGS_ascend_transfer_type = savedType;
    });
    FLAGS_ascend_device_ids = "0";
    FLAGS_ascend_transfer_type = "ROCE";
    BINEXPECT_CALL(&worker::ClientManager::ClientShmEnabled, (_)).WillRepeatedly(Return(true));
    GetReqPb req;
    req.set_client_id("local-reader");
    req.set_physical_device_id(0);
    req.set_return_object_index(true);
    req.add_object_keys("remote");
    req.add_object_keys("local");
    std::promise<std::pair<GetRspPb, Status>> promise;
    auto reply = promise.get_future();
    auto rpc = std::make_shared<LocalServerUnaryWriterReader<GetRspPb, GetReqPb>>(req, std::move(promise));
    DS_ASSERT_OK(rpc->Read(req));
    GetRequest get(AccessRecorderKey::DS_POSIX_GET, localAddress_);
    auto client = ClientKey::Intern(req.client_id());
    impl_->memoryRefTable_->InitShmRefForClient(client, true);
    GetRequest named(AccessRecorderKey::DS_POSIX_GET, localAddress_);
    EXPECT_EQ(named.Init("named", req, impl_->memoryRefTable_, rpc, std::make_shared<ThreadPool>(1), client).GetCode(),
              K_NOT_SUPPORTED);
    DS_ASSERT_OK(get.Init("", req, impl_->memoryRefTable_, rpc, std::make_shared<ThreadPool>(1), client));
    auto unit = std::make_shared<ShmUnit>();
    DS_ASSERT_OK(unit->AllocateMemory("", 8, false));
    unit->id = ShmKey::Intern("local-id");
    auto local = MakeMetadataFailureObject(ObjectLifeState::OBJECT_PUBLISHED);
    (*local)->SetShmUnit(unit);
    (*local)->SetDataSize(8);
    DS_ASSERT_OK(get.MarkSuccess("local", *local));
    auto remote = MakeMetadataFailureObject(ObjectLifeState::OBJECT_PUBLISHED);
    auto location = std::make_shared<HixlReadLocationPb>();
    location->mutable_region()->set_address(100);
    location->mutable_region()->set_size(8);
    location->mutable_source()->set_worker_address("192.0.2.2:8000");
    location->mutable_source()->set_hixl_endpoint("192.0.2.2:30001");
    location->mutable_source()->set_hixl_registration_epoch(1);
    location->set_shm_id("remote-id");
    SafeObjType::GetDerived<ObjCacheShmUnit>(*remote)->SetHixlLocationInfo(location);
    DS_ASSERT_OK(get.MarkSuccess("remote", *remote));
    GetRequestContext()->reqTimeoutDuration.Init(5000);
    DS_ASSERT_OK(get.ReturnToClient());
    const auto [response, status] = reply.get();
    DS_ASSERT_OK(status);
    ASSERT_EQ(response.last_rc().error_code(), K_OK);
    ASSERT_EQ(response.objects_size(), 2);
    ASSERT_EQ(response.hixl_sources_size(), 1);
    EXPECT_EQ(response.objects(0).hixl_region().address(), 100u);
    EXPECT_EQ(response.objects(0).shm_id(), "remote-id");
    EXPECT_EQ(response.hixl_sources(0).worker_address(), "192.0.2.2:8000");
    EXPECT_FALSE(response.objects(1).has_hixl_region());
    EXPECT_EQ(response.objects(1).store_fd(), unit->GetFd());
    EXPECT_EQ(response.objects(1).shm_id(), unit->GetId().ToString());
    DS_ASSERT_OK(impl_->memoryRefTable_->RemoveShmUnit(client, unit->GetId()));
}

TEST_F(WorkerOcServiceImplTest, OwnerOnlyHixlMultiCreateAndLocalOrPeerGetDescribeTheActualArena)
{
    const auto savedDevices = FLAGS_ascend_device_ids;
    const auto savedType = FLAGS_ascend_transfer_type;
    auto *allocator = memory::Allocator::Instance();
    allocator->ResetForTest();
    Raii cleanup([&] {
        impl_.reset();
        allocator->ResetForTest();
        FLAGS_ascend_device_ids = savedDevices;
        FLAGS_ascend_transfer_type = savedType;
    });
    FLAGS_ascend_device_ids = "3,0";
    FLAGS_ascend_transfer_type = "HccsFabricMem";
    memory::SharedArenaBacking backing{
        { 3, 0 }, 4096,
        [](int32_t, void **ptr, size_t bytes) {
            *ptr = mmap(nullptr, bytes, PROT_READ | PROT_WRITE, MAP_PRIVATE | MAP_ANONYMOUS, -1, 0);
            if (*ptr == MAP_FAILED) {
                *ptr = nullptr;
                return Status(K_OUT_OF_MEMORY, "test arena mmap failed");
            }
            return Status::OK();
        },
        [](void *ptr, size_t bytes) {
            return munmap(ptr, bytes) == 0 ? Status::OK() : Status(K_RUNTIME_ERROR, "test arena munmap failed");
        }
    };
    DS_ASSERT_OK(allocator->Init(K_REMOTE_GET_TEST_MEMORY_SIZE, false, true, 5000, 100, 100, backing));
    static const DsHixlApi api{};
    transfer::HixlOptions options{ transfer::HixlMode::FabricMem, false, backing.devices, "127.0.0.1", {} };
    options.registerOwnerOnly = true;
    auto worker = std::make_shared<transfer::HixlSession>(options, api, transfer::HixlDeviceBinder{});
    BINEXPECT_CALL(transfer::WorkerHixl, ()).WillRepeatedly(Return(worker));
    constexpr uint64_t registrationEpoch = 8;
    BINEXPECT_CALL(&transfer::HixlTransport::RegistrationEpoch, ()).WillRepeatedly(Return(registrationEpoch));
    BINEXPECT_CALL(&transfer::HixlTransport::GetLocalEndpoint, (_, _, _))
        .WillRepeatedly([](int32_t, int32_t device, std::string &endpoint) {
            endpoint = device == 3 ? "192.0.2.1:31000" : "192.0.2.1:31001";
            return Status::OK();
        });

    MultiCreateReqPb req;
    req.set_client_id("device-client");
    req.set_physical_device_id(9);
    req.set_is_routed(true);
    req.set_request_timeout(30000);
    req.set_protect_hixl_write(true);
    impl_->memoryRefTable_->InitShmRefForClient(ClientKey::Intern(req.client_id()), true);
    for (const char *key : { "first", "second", "third", "fourth", "present" }) {
        req.add_object_key(key);
        req.add_data_size(32);
        req.add_allocation_ids(GetStringUuid());
    }
    AddObject("present");
    MultiCreateRspPb create;
    auto namedRequest = req;
    namedRequest.set_tenant_id("named");
    EXPECT_EQ(impl_->createProc_->MultiCreate(namedRequest, create).GetCode(), K_NOT_SUPPORTED);
    EXPECT_EQ(create.results_size(), 0);
    namedRequest.clear_tenant_id();
    namedRequest.set_object_key(0, "named$first");
    EXPECT_EQ(impl_->createProc_->MultiCreate(namedRequest, create).GetCode(), K_INVALID);
    DS_ASSERT_OK(impl_->createProc_->MultiCreate(req, create));
    ASSERT_TRUE(create.hixl_write_protected());
    ASSERT_EQ(create.results_size(), 5);
    EXPECT_TRUE(create.exists(4));
    EXPECT_FALSE(create.results(4).has_hixl_endpoint_index());
    ASSERT_EQ(create.hixl_endpoints_size(), 2);
    ASSERT_EQ(create.hixl_registration_epoch_size(), create.hixl_endpoints_size());

    MultiCreateReqPb existing;
    existing.set_client_id(req.client_id());
    existing.set_physical_device_id(req.physical_device_id());
    existing.set_request_timeout(req.request_timeout());
    existing.set_protect_hixl_write(true);
    existing.add_allocation_ids(GetStringUuid());
    existing.add_object_key("present");
    existing.add_data_size(32);
    MultiCreateRspPb noWrites;
    DS_ASSERT_OK(impl_->createProc_->MultiCreate(existing, noWrites));
    ASSERT_EQ(noWrites.results_size(), 1);
    EXPECT_FALSE(noWrites.hixl_write_protected());
    EXPECT_TRUE(noWrites.exists(0));
    EXPECT_FALSE(noWrites.results(0).has_hixl_endpoint_index());
    EXPECT_TRUE(noWrites.hixl_endpoints().empty());
    EXPECT_TRUE(noWrites.hixl_registration_epoch().empty());

    WorkerWorkerOCServiceImpl peer(impl_, topologyRuntime_.Engine()->Membership(), [] { return true; },
                                   [] { return cluster::ControlBackendObservation{}; });
    HixlReaderPb reader;
    reader.set_client_id(req.client_id());
    reader.set_physical_device_id(req.physical_device_id());
    GetReqPb get;
    get.set_client_id(req.client_id());
    get.set_physical_device_id(req.physical_device_id());
    get.set_return_object_index(true);
    for (int i = 0; i < 4; ++i) {
        get.add_object_keys(req.object_key(i));
    }
    get.add_object_keys(req.object_key(0));
    std::promise<std::pair<GetRspPb, Status>> promise;
    auto reply = promise.get_future();
    auto rpc = std::make_shared<LocalServerUnaryWriterReader<GetRspPb, GetReqPb>>(get, std::move(promise));
    DS_ASSERT_OK(rpc->Read(get));
    GetRequest local(AccessRecorderKey::DS_POSIX_GET, localAddress_);
    DS_ASSERT_OK(local.Init("", get, impl_->memoryRefTable_, rpc, std::make_shared<ThreadPool>(1, 1, "hixl_test"),
                            ClientKey::Intern(req.client_id())));
    LocalHixlSources::Entries entries;
    LocalHixlSources sources(localAddress_, entries);
    for (int i = 0; i < 4; ++i) {
        const auto &item = create.results(i);
        std::shared_ptr<ShmUnit> unit;
        DS_ASSERT_OK(impl_->memoryRefTable_->GetShmUnit(ShmKey::Intern(item.shm_id()), unit));
        EXPECT_EQ(unit->GetDeviceId(), i < 2 ? 3 : 0);
        ASSERT_TRUE(item.has_hixl_endpoint_index());
        ASSERT_LT(item.hixl_endpoint_index(), 2u);
        const auto &endpoint = create.hixl_endpoints(item.hixl_endpoint_index());
        EXPECT_EQ(create.hixl_registration_epoch(item.hixl_endpoint_index()), registrationEpoch);
        EXPECT_EQ(endpoint, unit->GetDeviceId() == 3 ? "192.0.2.1:31000" : "192.0.2.1:31001");
        auto entry = MakeMetadataFailureObject(ObjectLifeState::OBJECT_PUBLISHED);
        (*entry)->SetShmUnit(unit);
        (*entry)->SetDataSize(req.data_size(i));
        (*entry)->SetMetadataSize(unit->GetSize() - req.data_size(i));
        DS_ASSERT_OK(local.MarkSuccess(req.object_key(i), *entry));
        GetObjectRemoteRspPb read;
        DS_ASSERT_OK(peer.FillHixlReadLocation(req.object_key(i), reader, &sources, false, *entry, read));
        ASSERT_TRUE(read.has_hixl_source_index());
        EXPECT_EQ(sources.At(read.hixl_source_index()).hixl_endpoint(), endpoint);
        EXPECT_EQ(read.hixl_location().region().address(), item.hixl_region().address());
        EXPECT_EQ(read.hixl_location().region().size(), item.hixl_region().size());
        EXPECT_EQ(read.hixl_location().shm_id(), item.shm_id());
    }
    GetRequestContext()->reqTimeoutDuration.Init(5000);
    DS_ASSERT_OK(local.ReturnToClient());
    const auto [response, status] = reply.get();
    DS_ASSERT_OK(status);
    ASSERT_EQ(response.last_rc().error_code(), K_OK);
    ASSERT_EQ(response.hixl_sources_size(), 2);
    ASSERT_EQ(response.objects_size(), 5);
    for (int i = 0; i < response.objects_size(); ++i) {
        const auto &item = response.objects(i);
        const auto &write = create.results(i % 4);
        ASSERT_TRUE(item.has_hixl_source_index());
        EXPECT_EQ(response.hixl_sources(item.hixl_source_index()).hixl_endpoint(),
                  create.hixl_endpoints(write.hixl_endpoint_index()));
        EXPECT_EQ(item.hixl_region().address(), write.hixl_region().address());
        EXPECT_EQ(item.shm_id(), i == 4 ? "" : write.shm_id());
    }
}

TEST_F(WorkerOcServiceImplTest, RemoteHixlBatchIndexesMultipleEnginesAcrossPartitions)
{
    WorkerWorkerOCServiceImpl dataWorker(impl_, topologyRuntime_.Engine()->Membership(), [] { return true; },
                                         [] { return cluster::ControlBackendObservation{}; });
    BatchGetObjectRemoteReqPb request;
    request.mutable_hixl_reader()->set_physical_device_id(0);
    HixlSourcePb first;
    first.set_hixl_endpoint("192.0.2.1:31000");
    const std::string second = "192.0.2.1:31001";
    std::vector<WorkerWorkerOCServiceImpl::ParallelRes> partitions(2);
    *partitions[0].hixlSources.Add() = first;
    partitions[0].hixlSources.Add()->set_hixl_endpoint(second);
    partitions[1].hixlSources.Add()->set_hixl_endpoint(second);
    for (int i = 0; i < 3; ++i) {
        auto &item = partitions[i / 2].respPbs.emplace_back();
        item.set_data_source(DATA_DELAY_TRANSFER);
        auto *location = item.mutable_hixl_location();
        location->set_shm_id(std::to_string(i));
        item.set_hixl_source_index(i == 1 ? 1 : 0);
    }
    partitions.back().respPbs.emplace_back().set_data_source(DATA_IN_PAYLOAD);
    BatchGetObjectRemoteRspPb batch;
    std::vector<RpcMessage> payloads;
    std::vector<WorkerWorkerOCServiceImpl::HitSource> hits;
    DS_ASSERT_OK(dataWorker.MergeParallelBatchGetResult(request, partitions, batch, payloads, hits));
    ASSERT_EQ(batch.hixl_sources_size(), 2);
    ASSERT_EQ(batch.responses_size(), 4);
    EXPECT_FALSE(batch.responses(3).has_hixl_source_index());

    const std::string key = "batch-read";
    auto entry = MakeMetadataFailureObject(ObjectLifeState::OBJECT_PUBLISHED);
    DS_ASSERT_OK(entry->WLock());
    Raii unlock([&] { entry->WUnlock(); });
    ReadObjectKV object(ReadKey(key), *entry);
    ObjectMetaPb meta;
    uint64_t cursor = 0;
    bool retry = false, changed = false;
    auto decode = [&](const GetObjectRemoteRspPb &item, WorkerOcServiceGetImpl::ForwardedHixlRead &read) {
        return impl_->getProc_->HandleBatchSubResponse(item, batch, &meta, object, payloads, cursor, retry, changed, read);
    };
    std::vector<std::shared_ptr<HixlReadLocationPb>> snapshots;
    auto *objectUnit = SafeObjType::GetDerived<ObjCacheShmUnit>(*entry);
    ASSERT_NE(objectUnit, nullptr);
    for (int i = 0; i < 3; ++i) {
        const auto &item = batch.responses(i);
        ASSERT_TRUE(item.has_hixl_source_index());
        EXPECT_EQ(item.hixl_source_index(), i == 0 ? 0u : 1u);
        EXPECT_FALSE(item.hixl_location().has_source());
        EXPECT_EQ(objectUnit->GetHixlLocationInfo(), nullptr);
        WorkerOcServiceGetImpl::ForwardedHixlRead read(&request.hixl_reader());
        DS_ASSERT_OK(decode(item, read));
        auto snapshot = GetObjEntryParams::Create(key, *entry);
        ASSERT_NE(snapshot->hixlLocation, nullptr);
        EXPECT_EQ(snapshot->hixlLocation->source().hixl_endpoint(), i == 0 ? first.hixl_endpoint() : second);
        EXPECT_EQ(requestManager_.NotifyPendingGetRequest(object).GetCode(), K_INVALID);
        snapshots.emplace_back(snapshot->hixlLocation);
    }
    EXPECT_EQ(GetObjEntryParams::Create(key, *entry)->hixlLocation, nullptr);
    for (size_t i = 0; i < snapshots.size(); ++i) {
        EXPECT_EQ(snapshots[i]->shm_id(), std::to_string(i));
    }
    WorkerOcServiceGetImpl::ForwardedHixlRead invalid(&request.hixl_reader());
    auto item = batch.responses(0);
    item.clear_hixl_source_index();
    EXPECT_EQ(decode(item, invalid).GetCode(), K_INVALID);
    item.set_hixl_source_index(batch.hixl_sources_size());
    EXPECT_EQ(decode(item, invalid).GetCode(), K_INVALID);
    EXPECT_EQ(objectUnit->GetHixlLocationInfo(), nullptr);
}

TEST_F(WorkerOcServiceImplTest, LatePublishUsesIndividualFetchOnlyForAnAllDeviceWaitList)
{
    const auto savedDevices = FLAGS_ascend_device_ids;
    const auto savedType = FLAGS_ascend_transfer_type;
    Raii restore([&] {
        FLAGS_ascend_device_ids = savedDevices;
        FLAGS_ascend_transfer_type = savedType;
    });
    FLAGS_ascend_device_ids = "0,1";
    FLAGS_ascend_transfer_type = "HccsBufferPool";
    const std::string key = "late-key";
    auto addWaiter = [&](const std::string &id, int32_t device) {
        auto waiter = std::make_shared<GetRequest>(AccessRecorderKey::DS_POSIX_GET);
        GetReqPb req;
        req.set_client_id(id);
        req.add_object_keys(key);
        if (device >= 0) {
            req.set_physical_device_id(device);
        }
        EXPECT_TRUE(waiter->Init("", req, nullptr, nullptr, nullptr, ClientKey::Intern(id)).IsOk());
        waiter->Register(&requestManager_);
        return waiter;
    };
    EXPECT_TRUE(requestManager_.GetWaitersForPerReaderFetch(key).empty());
    auto device0 = addWaiter("reader-a", 0);
    auto device1 = addWaiter("reader-b", 1);
    EXPECT_THAT(requestManager_.GetWaitersForPerReaderFetch(key), UnorderedElementsAre(device0, device1));
    auto host = addWaiter("host-reader", -1);
    EXPECT_TRUE(requestManager_.GetWaitersForPerReaderFetch(key).empty());
    host->UnRegister();
    EXPECT_THAT(requestManager_.GetWaitersForPerReaderFetch(key), UnorderedElementsAre(device0, device1));
}

TEST_F(WorkerOcServiceImplTest, DirectReaderResolvesExpiredLocalCopyWithoutRefillingIt)
{
    const std::string key = "expired-key";
    AddReadableObject(key);
    std::shared_ptr<SafeObjType> entry;
    DS_ASSERT_OK(objectTable_->Get(key, entry));
    DS_ASSERT_OK(entry->WLock());
    (*entry)->stateInfo.SetCacheInvalid(true);
    (*entry)->SetAddress("192.0.2.9:30000");
    entry->WUnlock();
    GetObjInfo info;
    std::set<ReadKey> pending;
    const std::string primaryPull = "worker.remote_get_failed";
    DS_ASSERT_OK(inject::Set(primaryPull, "return(K_RUNTIME_ERROR)"));
    Raii clear([&] { (void)inject::Clear(primaryPull); });
    DS_ASSERT_OK(impl_->getProc_->PreProcessGetObject(ReadKey(key), info, pending, false));
    EXPECT_EQ(info.params, nullptr);
    EXPECT_EQ(pending.count(ReadKey(key)), 1u);
    EXPECT_EQ(inject::GetExecuteCount(primaryPull), 0u);
    pending.clear();
    DS_ASSERT_OK(impl_->getProc_->PreProcessGetObject(ReadKey(key), info, pending, true));
    EXPECT_EQ(inject::GetExecuteCount(primaryPull), 1u);
    EXPECT_EQ(pending.count(ReadKey(key)), 1u);
}

TEST_F(WorkerOcServiceImplTest, QueryObjectLocationsCarriesPerResultServingMasterTopologyVersions)
{
    constexpr uint64_t redirectTopologyVersion = 7;
    constexpr uint64_t directMasterTopologyVersion = 11;
    constexpr uint64_t redirectMasterTopologyVersion = 13;
    const HostPort originalMaster("127.0.0.1", 18482);
    const HostPort redirectMaster("127.0.0.1", 18483);
    const HostPort dataWorkerAddress("127.0.0.1", 18484);
    const std::string directKey = "direct-versioned-location-key";
    const std::string redirectKey = "redirect-versioned-location-key";
    TestDistributedTopology topology(localAddress_, originalMaster);
    DS_ASSERT_OK(topology.InitStatus());
    topology.SetOwner(directKey, originalMaster);
    topology.SetOwner(redirectKey, originalMaster);
    auto originalApi = std::make_shared<FakeWorkerMasterOCApi>(originalMaster);
    master::PureQueryMetaRspPb originalResponse;
    auto *directMeta = originalResponse.add_query_metas();
    directMeta->mutable_meta()->set_object_key(directKey);
    directMeta->mutable_meta()->set_primary_address(dataWorkerAddress.ToString());
    directMeta->set_topology_version(directMasterTopologyVersion);
    auto *redirect = originalResponse.add_info();
    redirect->set_redirect_meta_address(redirectMaster.ToString());
    redirect->add_change_meta_ids(redirectKey);
    redirect->set_topology_version(redirectTopologyVersion);
    originalApi->SetPureQueryMetaResponse(originalResponse);
    auto redirectApi = std::make_shared<FakeWorkerMasterOCApi>(redirectMaster);
    master::PureQueryMetaRspPb redirectResponse;
    auto *queryMeta = redirectResponse.add_query_metas();
    queryMeta->mutable_meta()->set_object_key(redirectKey);
    queryMeta->mutable_meta()->set_data_size(8 * 1024);
    queryMeta->mutable_meta()->set_primary_address(dataWorkerAddress.ToString());
    queryMeta->set_topology_version(redirectMasterTopologyVersion);
    redirectApi->SetPureQueryMetaResponse(redirectResponse);
    auto apiManager = std::make_shared<FakeWorkerMasterApiManager>(localAddress_, *topology.Route());
    apiManager->SetApi(originalMaster, originalApi);
    apiManager->SetApi(redirectMaster, redirectApi);
    WorkerOcServiceCrudParam param = MakeCrudParam(apiManager, topology.Route(), topology.EndpointPolicy());
    WorkerOcServiceGetImpl getImpl(param, nullptr, nullptr, nullptr, localAddress_, nullptr);
    std::unordered_map<std::string, QueryAndGetLocationInfoPb> locations;

    DS_ASSERT_OK(getImpl.QueryObjectLocations({ directKey, redirectKey }, locations));
    ASSERT_EQ(locations.size(), 2u);
    EXPECT_EQ(locations.at(directKey).topology_version(), directMasterTopologyVersion);
    EXPECT_EQ(locations.at(redirectKey).topology_version(), redirectMasterTopologyVersion);
}

TEST_F(WorkerOcServiceImplTest, GetObjMetaInfoUsesLocalObjectBeforeStaleOwner)
{
    ScopedRequestContext requestContext;
    GetRequestContext()->reqTimeoutDuration.Init(K_META_MOVING_RETRY_TIMEOUT_MS);
    const HostPort staleOwnerAddress("127.0.0.1", 18482);
    const std::string objectKey = "scale-in-local-object";
    constexpr uint64_t dataSize = 8192;
    AddReadableObject(objectKey, 7, dataSize);
    TestDistributedTopology topology(localAddress_, staleOwnerAddress);
    DS_ASSERT_OK(topology.InitStatus());
    topology.SetOwner(objectKey, staleOwnerAddress);
    auto api = std::make_shared<FakeWorkerMasterOCApi>(staleOwnerAddress);
    api->SetGetObjectLocationsStatus(Status(K_RPC_PEER_DEAD, "stale owner down"));
    auto apiManager = std::make_shared<FakeWorkerMasterApiManager>(localAddress_, *topology.Route());
    apiManager->SetApi(api);
    WorkerOcServiceCrudParam param = MakeCrudParam(apiManager, topology.Route(), topology.EndpointPolicy());
    WorkerOcServiceGetImpl getImpl(param, nullptr, nullptr, requestAuthenticator_, localAddress_, nullptr);
    GetObjMetaInfoReqPb req;
    req.add_object_keys(objectKey);
    GetObjMetaInfoRspPb resp;

    DS_ASSERT_OK(getImpl.GetObjMetaInfo(req, resp));

    ASSERT_EQ(resp.objs_meta_info_size(), 1);
    EXPECT_EQ(resp.objs_meta_info(0).obj_size(), dataSize);
    ASSERT_EQ(resp.objs_meta_info(0).location_ids_size(), 1);
    EXPECT_EQ(resp.objs_meta_info(0).location_ids(0), localAddress_.ToString());
    EXPECT_EQ(api->GetObjectLocationsCallCount(), 1);
}

TEST_F(WorkerOcServiceImplTest, GetObjMetaInfoDoesNotHideRemoteOwnerFailureAfterLocalHit)
{
    ScopedRequestContext requestContext;
    GetRequestContext()->reqTimeoutDuration.Init(K_META_MOVING_RETRY_TIMEOUT_MS);
    const HostPort staleOwnerAddress("127.0.0.1", 18482);
    const std::string localObjectKey = "scale-in-mixed-local-object";
    const std::string remoteObjectKey = "scale-in-mixed-remote-object";
    AddReadableObject(localObjectKey);
    TestDistributedTopology topology(localAddress_, staleOwnerAddress);
    DS_ASSERT_OK(topology.InitStatus());
    topology.SetOwner(localObjectKey, staleOwnerAddress);
    topology.SetOwner(remoteObjectKey, staleOwnerAddress);
    auto api = std::make_shared<FakeWorkerMasterOCApi>(staleOwnerAddress);
    api->SetGetObjectLocationsStatus(Status(K_RPC_PEER_DEAD, "stale owner down"));
    auto apiManager = std::make_shared<FakeWorkerMasterApiManager>(localAddress_, *topology.Route());
    apiManager->SetApi(api);
    WorkerOcServiceCrudParam param = MakeCrudParam(apiManager, topology.Route(), topology.EndpointPolicy());
    WorkerOcServiceGetImpl getImpl(param, nullptr, nullptr, requestAuthenticator_, localAddress_, nullptr);
    GetObjMetaInfoReqPb req;
    req.add_object_keys(localObjectKey);
    req.add_object_keys(remoteObjectKey);
    GetObjMetaInfoRspPb resp;

    auto rc = getImpl.GetObjMetaInfo(req, resp);

    EXPECT_EQ(rc.GetCode(), K_METADATA_OWNER_UNAVAILABLE);
    EXPECT_EQ(resp.objs_meta_info_size(), 0);
    EXPECT_EQ(api->GetObjectLocationsCallCount(), 1);
}

TEST_F(WorkerOcServiceImplTest, UpdateMasterForFirstIdsRollsBackAllPendingGroupsOnRefMoving)
{
    const HostPort peerAddress(K_LOCAL_TEST_HOST, K_PEER_MASTER_PORT);
    const std::string firstObject = "moving-first-group-object";
    const std::string secondObject = "moving-second-group-object";
    const std::string clientId = "client-1";
    TestDistributedTopology topology(localAddress_, peerAddress);
    DS_ASSERT_OK(topology.InitStatus());
    topology.SetOwner(firstObject, localAddress_);
    topology.SetOwner(secondObject, peerAddress);

    auto api = std::make_shared<FakeWorkerMasterOCApi>(localAddress_);
    api->SetReturnRefMovingOnce();
    auto apiManager = std::make_shared<FakeWorkerMasterApiManager>(localAddress_, *topology.Route());
    apiManager->SetApi(api);
    WorkerOcServiceCrudParam param = MakeCrudParam(apiManager, topology.Route(), topology.EndpointPolicy());
    WorkerOcServiceGlobalReferenceImpl gRefProc(param, globalRefTable_, nullptr, localAddress_);

    std::vector<std::string> objectKeys{ firstObject, secondObject };
    std::vector<std::string> failIncIds;
    std::vector<std::string> firstIncIds;
    DS_ASSERT_OK(globalRefTable_->GIncreaseRef(ClientKey::Intern(clientId), objectKeys, failIncIds, firstIncIds));
    ASSERT_THAT(firstIncIds, UnorderedElementsAre(firstObject, secondObject));

    GIncreaseReqPb req;
    req.set_address(clientId);
    req.set_client_id(clientId);
    std::vector<std::string> retryIncIds;
    auto rc = gRefProc.UpdateMasterForFirstIds(req, firstIncIds, failIncIds, &retryIncIds);

    EXPECT_EQ(rc.GetCode(), K_TRY_AGAIN);
    EXPECT_TRUE(failIncIds.empty());
    EXPECT_THAT(retryIncIds, UnorderedElementsAre(firstObject, secondObject));
    std::unordered_map<std::string, std::unordered_set<ClientKey>> localRefTable;
    globalRefTable_->GetAllRef(localRefTable);
    EXPECT_THAT(localRefTable, Not(Contains(Key(firstObject))));
    EXPECT_THAT(localRefTable, Not(Contains(Key(secondObject))));
}

TEST_F(WorkerOcServiceImplTest, UpdateMasterForFinishedIdsRollsBackAllPendingGroupsOnRefMoving)
{
    const HostPort peerAddress(K_LOCAL_TEST_HOST, K_PEER_MASTER_PORT);
    const std::string firstObject = "moving-finished-first-group-object";
    const std::string secondObject = "moving-finished-second-group-object";
    const ClientKey clientId = ClientKey::Intern("client-1");
    TestDistributedTopology topology(localAddress_, peerAddress);
    DS_ASSERT_OK(topology.InitStatus());
    topology.SetOwner(firstObject, localAddress_);
    topology.SetOwner(secondObject, peerAddress);

    auto api = std::make_shared<FakeWorkerMasterOCApi>(localAddress_);
    api->SetReturnRefMovingOnce();
    auto apiManager = std::make_shared<FakeWorkerMasterApiManager>(localAddress_, *topology.Route());
    apiManager->SetApi(api);
    WorkerOcServiceCrudParam param = MakeCrudParam(apiManager, topology.Route(), topology.EndpointPolicy());
    WorkerOcServiceGlobalReferenceImpl gRefProc(param, globalRefTable_, nullptr, localAddress_);

    AddWorkerRef(firstObject, clientId.ToString());
    AddWorkerRef(secondObject, clientId.ToString());
    std::vector<std::string> objectKeys{ firstObject, secondObject };
    std::vector<std::string> failDecIds;
    std::vector<std::string> finishDecIds;
    DS_ASSERT_OK(globalRefTable_->GDecreaseRef(clientId, objectKeys, failDecIds, finishDecIds));
    ASSERT_THAT(finishDecIds, UnorderedElementsAre(firstObject, secondObject));

    std::unordered_set<std::string> unAliveIds;
    std::vector<std::string> retryDecIds;
    auto rc = gRefProc.UpdateMasterForFinishedIds(clientId, finishDecIds, unAliveIds, failDecIds, &retryDecIds);

    EXPECT_EQ(rc.GetCode(), K_TRY_AGAIN);
    EXPECT_TRUE(failDecIds.empty());
    EXPECT_THAT(retryDecIds, UnorderedElementsAre(firstObject, secondObject));
    std::unordered_map<std::string, std::unordered_set<ClientKey>> localRefTable;
    globalRefTable_->GetAllRef(localRefTable);
    ASSERT_THAT(localRefTable, Contains(Key(firstObject)));
    ASSERT_THAT(localRefTable, Contains(Key(secondObject)));
    EXPECT_THAT(localRefTable[firstObject], Contains(clientId));
    EXPECT_THAT(localRefTable[secondObject], Contains(clientId));
}

TEST_F(WorkerOcServiceImplTest, UpdateMasterForFinishedIdsKeepsLocalDecreaseOnNonRefMovingErrorWithoutFailedKeys)
{
    const std::string objectKey = "non-ref-moving-dec-error";
    const ClientKey clientId = ClientKey::Intern("client-1");
    const HostPort peerAddress(K_LOCAL_TEST_HOST, K_PEER_MASTER_PORT);
    TestDistributedTopology topology(localAddress_, peerAddress);
    DS_ASSERT_OK(topology.InitStatus());
    topology.SetOwner(objectKey, localAddress_);
    AddWorkerRef(objectKey, clientId.ToString());

    auto api = std::make_shared<FakeWorkerMasterOCApi>(localAddress_);
    master::GDecreaseRspPb response;
    response.mutable_last_rc()->set_error_code(K_KVSTORE_ERROR);
    response.mutable_last_rc()->set_error_msg("injected kv store error");
    api->SetDecreaseResponse(response);
    auto apiManager = std::make_shared<FakeWorkerMasterApiManager>(localAddress_, *topology.Route());
    apiManager->SetApi(api);
    WorkerOcServiceCrudParam param = MakeCrudParam(apiManager, topology.Route(), topology.EndpointPolicy());
    WorkerOcServiceGlobalReferenceImpl gRefProc(param, globalRefTable_, nullptr, localAddress_);

    std::vector<std::string> objectKeys{ objectKey };
    std::vector<std::string> failDecIds;
    std::vector<std::string> finishDecIds;
    DS_ASSERT_OK(globalRefTable_->GDecreaseRef(clientId, objectKeys, failDecIds, finishDecIds));
    ASSERT_THAT(finishDecIds, ElementsAre(objectKey));

    std::unordered_set<std::string> unAliveIds;
    std::vector<std::string> retryDecIds;
    auto rc = gRefProc.UpdateMasterForFinishedIds(clientId, finishDecIds, unAliveIds, failDecIds, &retryDecIds);

    EXPECT_EQ(rc.GetCode(), K_KVSTORE_ERROR);
    EXPECT_TRUE(failDecIds.empty());
    EXPECT_TRUE(retryDecIds.empty());
    std::unordered_map<std::string, std::unordered_set<ClientKey>> localRefTable;
    globalRefTable_->GetAllRef(localRefTable);
    EXPECT_THAT(localRefTable, Not(Contains(Key(objectKey))));
}

TEST_F(WorkerOcServiceImplTest, GIncreaseMasterRefWithLockRetriesAllMasterGroupsAfterRefMoving)
{
    ScopedRequestContext requestContext;
    GetRequestContext()->reqTimeoutDuration.Init(K_META_MOVING_RETRY_TIMEOUT_MS);
    const HostPort peerAddress(K_LOCAL_TEST_HOST, K_PEER_MASTER_PORT);
    const std::string firstObject = "moving-restore-first-group-object";
    const std::string secondObject = "moving-restore-second-group-object";
    TestDistributedTopology topology(localAddress_, peerAddress);
    DS_ASSERT_OK(topology.InitStatus());
    topology.SetOwner(firstObject, localAddress_);
    topology.SetOwner(secondObject, peerAddress);
    AddWorkerRef(firstObject, "client-1");
    AddWorkerRef(secondObject, "client-2");

    auto api = std::make_shared<FakeWorkerMasterOCApi>(localAddress_);
    api->SetReturnRefMovingOnce();
    auto apiManager = std::make_shared<FakeWorkerMasterApiManager>(localAddress_, *topology.Route());
    apiManager->SetApi(api);
    WorkerOcServiceCrudParam param = MakeCrudParam(apiManager, topology.Route(), topology.EndpointPolicy());
    WorkerOcServiceGlobalReferenceImpl gRefProc(param, globalRefTable_, nullptr, localAddress_);

    std::vector<std::string> failedIds;
    auto rc = gRefProc.GIncreaseMasterRefWithLock([](const std::string &) { return true; }, failedIds);

    DS_EXPECT_OK(rc);
    EXPECT_TRUE(failedIds.empty());
    EXPECT_EQ(api->IncreaseCallCount(), K_EXPECTED_REF_MOVING_GROUP_RPC_CALLS);
}

TEST_F(WorkerOcServiceImplTest, GDecreaseRemoteClientIdRetriesAllMasterGroupsAfterRefMoving)
{
    ScopedRequestContext requestContext;
    GetRequestContext()->reqTimeoutDuration.Init(K_META_MOVING_RETRY_TIMEOUT_MS);
    const HostPort peerAddress(K_LOCAL_TEST_HOST, K_PEER_MASTER_PORT);
    const std::string firstObject = "moving-remote-dec-first-group-object";
    const std::string secondObject = "moving-remote-dec-second-group-object";
    TestDistributedTopology topology(localAddress_, peerAddress);
    DS_ASSERT_OK(topology.InitStatus());
    topology.SetOwner(firstObject, localAddress_);
    topology.SetOwner(secondObject, peerAddress);

    auto api = std::make_shared<FakeWorkerMasterOCApi>(localAddress_);
    api->SetReturnRefMovingOnce();
    auto apiManager = std::make_shared<FakeWorkerMasterApiManager>(localAddress_, *topology.Route());
    apiManager->SetApi(api);
    WorkerOcServiceCrudParam param = MakeCrudParam(apiManager, topology.Route(), topology.EndpointPolicy());
    WorkerOcServiceGlobalReferenceImpl gRefProc(param, globalRefTable_, nullptr, localAddress_);

    std::vector<std::string> failedIds;
    auto rc =
        gRefProc.GDecreaseRefWithLockWithRemoteClientId({ firstObject, secondObject }, "remote-client", failedIds);

    DS_EXPECT_OK(rc);
    EXPECT_TRUE(failedIds.empty());
    EXPECT_EQ(api->DecreaseCallCount(), K_EXPECTED_REF_MOVING_GROUP_RPC_CALLS);
}

TEST_F(WorkerOcServiceImplTest, GIncreaseRefReleasesGRefLockBeforeRefMovingSleep)
{
    const std::string objectKey = "moving-ref-client-object";
    const std::string clientId = "client-1";

    auto api = std::make_shared<FakeWorkerMasterOCApi>(localAddress_);
    api->SetReturnRefMovingOnce();
    const HostPort peerAddress(K_LOCAL_TEST_HOST, K_PEER_MASTER_PORT);
    TestDistributedTopology topology(localAddress_, peerAddress);
    DS_ASSERT_OK(topology.InitStatus());
    topology.SetOwner(objectKey, localAddress_);
    auto apiManager = std::make_shared<FakeWorkerMasterApiManager>(localAddress_, *topology.Route());
    apiManager->SetApi(api);

    WorkerOcServiceCrudParam param = MakeCrudParam(apiManager, topology.Route(), topology.EndpointPolicy());
    WorkerOcServiceGlobalReferenceImpl gRefProc(param, globalRefTable_, requestAuthenticator_, localAddress_);

    GIncreaseReqPb req;
    req.set_address(clientId);
    req.set_client_id(clientId);
    req.add_object_keys(objectKey);
    GIncreaseRspPb rsp;

    DS_ASSERT_OK(inject::Set(K_REF_MOVING_RETRY_BEFORE_SLEEP_INJECT_POINT, "pause"));
    auto refFuture = std::async(std::launch::async, [&gRefProc, &req, &rsp] {
        return gRefProc.GIncreaseRef(req, rsp);
    });
    auto clearRetrySleepInject =
        Raii([]() { (void)inject::Clear(K_REF_MOVING_RETRY_BEFORE_SLEEP_INJECT_POINT); });

    ASSERT_TRUE(api->WaitForFirstRefMovingCall(std::chrono::milliseconds(K_WAIT_FIRST_MOVING_CALL_TIMEOUT_MS)));
    ASSERT_TRUE(WaitForInjectPointExecuteCount(
        K_REF_MOVING_RETRY_BEFORE_SLEEP_INJECT_POINT, K_FIRST_INJECT_EXECUTE_COUNT,
        std::chrono::milliseconds(K_WAIT_RETRY_SLEEP_INJECT_TIMEOUT_MS)));
    auto lockProbe = std::async(std::launch::async, [&gRefProc, &objectKey, &api] {
        std::map<std::string, std::shared_ptr<SafeObjType>> lockedEntries;
        gRefProc.BatchGRefLock(std::vector<std::string>{ objectKey }, false, lockedEntries);
        int callCount = api->IncreaseCallCount();
        gRefProc.BatchGRefUnlock(lockedEntries);
        return callCount;
    });

    ASSERT_EQ(lockProbe.wait_for(std::chrono::milliseconds(K_LOCK_PROBE_TIMEOUT_MS)), std::future_status::ready);
    const int callCountWhenProbeLocked = lockProbe.get();

    DS_ASSERT_OK(inject::Clear(K_REF_MOVING_RETRY_BEFORE_SLEEP_INJECT_POINT));
    Status refStatus = refFuture.get();
    EXPECT_EQ(callCountWhenProbeLocked, 1)
        << "gRef lock should be released before the metadata moving retry sends the second master RPC.";
    DS_EXPECT_OK(refStatus);
    EXPECT_EQ(rsp.last_rc().error_code(), K_OK);
    EXPECT_EQ(rsp.failed_object_keys_size(), 0);
}

TEST_F(WorkerOcServiceImplTest, GIncreaseMasterRefWithLockReleasesGRefLockBeforeRefMovingSleep)
{
    const HostPort masterAddress(K_LOCAL_TEST_HOST, K_PEER_MASTER_PORT);
    const std::string objectKey = "moving-ref-object";
    AddWorkerRef(objectKey, "client-1");

    auto api = std::make_shared<FakeWorkerMasterOCApi>(localAddress_);
    api->SetReturnRefMovingOnce();
    auto apiManager = std::make_shared<FakeWorkerMasterApiManager>(localAddress_, metadataRoute_);
    apiManager->SetApi(api);
    WorkerOcServiceCrudParam param = MakeCrudParam(apiManager);
    WorkerOcServiceGlobalReferenceImpl gRefProc(param, globalRefTable_, nullptr, localAddress_);

    std::vector<std::string> failedIds;
    DS_ASSERT_OK(inject::Set(K_REF_MOVING_RETRY_BEFORE_SLEEP_INJECT_POINT, "pause"));
    auto refFuture = std::async(std::launch::async, [&gRefProc, &masterAddress, &objectKey, &failedIds] {
        return gRefProc.GIncreaseMasterRefWithLock(masterAddress, { objectKey }, failedIds);
    });
    auto clearRetrySleepInject =
        Raii([]() { (void)inject::Clear(K_REF_MOVING_RETRY_BEFORE_SLEEP_INJECT_POINT); });

    ASSERT_TRUE(api->WaitForFirstRefMovingCall(std::chrono::milliseconds(K_WAIT_FIRST_MOVING_CALL_TIMEOUT_MS)));
    ASSERT_TRUE(WaitForInjectPointExecuteCount(
        K_REF_MOVING_RETRY_BEFORE_SLEEP_INJECT_POINT, K_FIRST_INJECT_EXECUTE_COUNT,
        std::chrono::milliseconds(K_WAIT_RETRY_SLEEP_INJECT_TIMEOUT_MS)));
    auto lockProbe = std::async(std::launch::async, [&gRefProc, &objectKey, &api] {
        std::map<std::string, std::shared_ptr<SafeObjType>> lockedEntries;
        gRefProc.BatchGRefLock(std::vector<std::string>{ objectKey }, false, lockedEntries);
        int callCount = api->IncreaseCallCount();
        gRefProc.BatchGRefUnlock(lockedEntries);
        return callCount;
    });

    ASSERT_EQ(lockProbe.wait_for(std::chrono::milliseconds(K_LOCK_PROBE_TIMEOUT_MS)), std::future_status::ready);
    const int callCountWhenProbeLocked = lockProbe.get();

    DS_ASSERT_OK(inject::Clear(K_REF_MOVING_RETRY_BEFORE_SLEEP_INJECT_POINT));
    Status refStatus = refFuture.get();
    EXPECT_EQ(callCountWhenProbeLocked, 1)
        << "gRef lock should be released before the metadata moving retry sends the second master RPC.";
    DS_EXPECT_OK(refStatus);
    EXPECT_TRUE(failedIds.empty());
}

TEST_F(WorkerOcServiceImplTest, DISABLED_ClearDataImplDispatchesMatchedObjectsToClearAndRebuild)
{
    using GetMatchObjectIdsMethod = Status (WorkerOcServiceClearDataFlow::*)(const ClearDataReqPb &,
                                                                             std::vector<std::string> &);
    using ClearMatchedObjectsMethod =
        void (WorkerOcServiceClearDataFlow::*)(const std::vector<std::string> &, ClearDataRetryIds &);
    using RebuildRefForMatchedObjectsMethod =
        void (WorkerOcServiceClearDataFlow::*)(const std::vector<std::string> &, ClearDataRetryIds &);

    std::vector<std::string> matchObjIds{ "obj1", "obj2" };
    std::vector<std::string> clearObjIds;
    std::vector<std::string> rebuildObjIds;
    BINEXPECT_CALL((GetMatchObjectIdsMethod) & WorkerOcServiceClearDataFlow::GetMatchObjectIds, (_, _))
        .WillOnce(Invoke([&matchObjIds](const ClearDataReqPb &, std::vector<std::string> &outObjIds) {
            outObjIds = matchObjIds;
            return Status::OK();
        }));
    BINEXPECT_CALL((ClearMatchedObjectsMethod) & WorkerOcServiceClearDataFlow::ClearMatchedObjects, (_, _))
        .WillOnce(Invoke([&clearObjIds](const std::vector<std::string> &objIds,
                                        ClearDataRetryIds &) { clearObjIds = objIds; }));
    BINEXPECT_CALL((RebuildRefForMatchedObjectsMethod) & WorkerOcServiceClearDataFlow::RebuildRefForMatchedObjects,
                   (_, _))
        .WillOnce(Invoke([&rebuildObjIds](const std::vector<std::string> &objIds,
                                          ClearDataRetryIds &) {
            rebuildObjIds = objIds;
        }));

    ClearDataRetryIds retryIds;
    ClearDataReqPb req;
    DS_ASSERT_OK(dataClearImpl_->ClearDataImpl(req, retryIds));
    EXPECT_THAT(clearObjIds, ElementsAreArray(matchObjIds));
    EXPECT_THAT(rebuildObjIds, ElementsAreArray(matchObjIds));
    EXPECT_TRUE(retryIds.Empty());
}

TEST_F(WorkerOcServiceImplTest, ClearDataImplReturnsWhenSelectObjectsFailed)
{
    using GetMatchObjectIdsMethod = Status (WorkerOcServiceClearDataFlow::*)(const ClearDataReqPb &,
                                                                             std::vector<std::string> &);
    using ClearMatchedObjectsMethod =
        void (WorkerOcServiceClearDataFlow::*)(const std::vector<std::string> &, ClearDataRetryIds &);
    using RebuildRefForMatchedObjectsMethod =
        void (WorkerOcServiceClearDataFlow::*)(const std::vector<std::string> &, ClearDataRetryIds &);

    Status selectFailed(StatusCode::K_RUNTIME_ERROR, "select failed");
    BINEXPECT_CALL((GetMatchObjectIdsMethod) & WorkerOcServiceClearDataFlow::GetMatchObjectIds, (_, _))
        .WillOnce(Return(selectFailed));
    BINEXPECT_CALL((ClearMatchedObjectsMethod) & WorkerOcServiceClearDataFlow::ClearMatchedObjects, (_, _)).Times(0);
    BINEXPECT_CALL((RebuildRefForMatchedObjectsMethod) & WorkerOcServiceClearDataFlow::RebuildRefForMatchedObjects,
                   (_, _))
        .Times(0);

    ClearDataRetryIds retryIds;
    ClearDataReqPb req;
    auto rc = dataClearImpl_->ClearDataImpl(req, retryIds);
    EXPECT_EQ(rc.GetCode(), selectFailed.GetCode());
    EXPECT_EQ(rc.GetMsg(), selectFailed.GetMsg());
    EXPECT_TRUE(retryIds.Empty());
}

TEST_F(WorkerOcServiceImplTest, RebuildRefForMatchedObjectsShouldCollectRetryIds)
{
    using IncreaseMasterRefMethod = Status (WorkerOcServiceGlobalReferenceImpl::*)(
        std::function<bool(const std::string &)>, std::vector<std::string> &);

    AddObject("obj1");
    AddObject("obj2");
    AddObject("obj3");
    AddObject("obj4");
    AddWorkerRef("obj1", "client-1");
    AddWorkerRef("obj2", "client-2");
    AddWorkerRef("obj3", "client-3");

    RecoverMasterAppRefEvent::GetInstance().AddSubscriber(
        kRecoverMasterAppRefSubscriber,
        [](std::function<bool(const std::string &)> matchFunc, const std::string &) {
            EXPECT_TRUE(matchFunc("obj1"));
            EXPECT_FALSE(matchFunc("obj2"));
            EXPECT_TRUE(matchFunc("obj3"));
            EXPECT_FALSE(matchFunc("obj4"));
            return Status(StatusCode::K_RUNTIME_ERROR, "recover failed");
        });
    BINEXPECT_CALL((IncreaseMasterRefMethod) & WorkerOcServiceGlobalReferenceImpl::GIncreaseMasterRefWithLock, (_, _))
        .WillOnce(Invoke([](std::function<bool(const std::string &)> matchFunc, std::vector<std::string> &failedIds) {
            EXPECT_TRUE(matchFunc("obj1"));
            EXPECT_TRUE(matchFunc("obj2"));
            EXPECT_TRUE(matchFunc("obj3"));
            EXPECT_FALSE(matchFunc("obj4"));
            failedIds = { "obj2" };
            return Status(StatusCode::K_RUNTIME_ERROR, "increase failed");
        }));

    ClearDataRetryIds retryIds;
    dataClearImpl_->RebuildRefForMatchedObjects({ "obj1", "obj2", "obj3", "obj4" }, retryIds);

    EXPECT_THAT(retryIds.increaseFailedIds, UnorderedElementsAre("obj2"));
    EXPECT_THAT(retryIds.recoverAppRefFailedIds, UnorderedElementsAre("obj1", "obj3"));
}

TEST_F(WorkerOcServiceImplTest, DeferredGetCleanupRechecksMigrationState)
{
    impl_->deleteProc_ = deleteProc_;
    for (const auto &key : { "confirmed-copy", "unconfirmed-copy", "expired-copy", "transient-copy", "new-version" }) {
        AddObject(key);
        std::shared_ptr<SafeObjType> entry;
        DS_ASSERT_OK(objectTable_->Get(key, entry));
        DS_ASSERT_OK(entry->WLock());
        (*entry)->stateInfo.SetPrimaryCopy(false);
        (*entry)->stateInfo.SetNeedToDelete(true);
        const uint64_t queuedVersion = (*entry)->GetCreateTime();
        // The queued Get captured needDelete=true before this same-version migration update.
        if (std::string(key) == "confirmed-copy") {
            (*entry)->stateInfo.SetNeedToDelete(false);
            (*entry)->stateInfo.SetPrimaryCopy(true);
        } else if (std::string(key) == "unconfirmed-copy") {
            (*entry)->stateInfo.SetMigrationUnconfirmed(true);
        } else if (std::string(key) == "expired-copy") {
            (*entry)->stateInfo.SetMigrationExpired(true);
        } else if (std::string(key) == "new-version") {
            (*entry)->SetCreateTime(queuedVersion + 1);
        }
        entry->WUnlock();
        DS_ASSERT_OK(
            impl_->DeleteObject(key, queuedVersion, WorkerOCServiceImpl::DeleteEligibility::DEFERRED_GET_CLEANUP));
        if (std::string(key) == "transient-copy") {
            EXPECT_EQ(objectTable_->Contains(key).GetCode(), K_NOT_FOUND);
        } else {
            EXPECT_TRUE(objectTable_->Contains(key).IsOk()) << key;
        }
    }
    // Explicit deletion keeps its existing semantics; only deferred Get cleanup is conditional.
    DS_ASSERT_OK(impl_->DeleteObject("confirmed-copy", 1));
    EXPECT_EQ(objectTable_->Contains("confirmed-copy").GetCode(), K_NOT_FOUND);
    DS_ASSERT_OK(impl_->DeleteObject("unconfirmed-copy", 1));
    EXPECT_EQ(objectTable_->Contains("unconfirmed-copy").GetCode(), K_NOT_FOUND);
    DS_ASSERT_OK(impl_->DeleteObject("expired-copy", 1));
    EXPECT_EQ(objectTable_->Contains("expired-copy").GetCode(), K_NOT_FOUND);
}

TEST_F(WorkerOcServiceImplTest, MasterDrivenCleanupRetainsUnconfirmedAndFencesOrdinaryDeletion)
{
    Parallel::InitParallelThreadPool(1);
    const std::string ordinaryObject = "ordinary-stale-copy";
    const std::string markerRaceObject = "marker-race-copy";
    const std::string versionRaceObject = "version-race-copy";
    const std::string identityRaceObject = "identity-race-copy";
    const std::string unconfirmedObject = "unconfirmed-migration-copy";
    const std::string secondUnconfirmedObject = "second-unconfirmed-migration-copy";
    AddObject(ordinaryObject);
    AddReadableObject(markerRaceObject);
    AddObject(versionRaceObject);
    AddObject(identityRaceObject);
    AddReadableObject(unconfirmedObject);
    AddReadableObject(secondUnconfirmedObject);
    std::unordered_map<std::string, std::shared_ptr<SafeObjType>> entries;
    for (const auto &objectKey : { markerRaceObject, versionRaceObject, identityRaceObject, unconfirmedObject,
                                   secondUnconfirmedObject }) {
        DS_ASSERT_OK(objectTable_->Get(objectKey, entries[objectKey]));
        placement_.SetOwner(objectKey, localAddress_);
    }
    for (const auto &objectKey : { unconfirmedObject, secondUnconfirmedObject }) {
        DS_ASSERT_OK(entries[objectKey]->WLock());
        (*entries[objectKey])->stateInfo.SetPrimaryCopy(false);
        (*entries[objectKey])->stateInfo.SetNeedToDelete(true);
        (*entries[objectKey])->stateInfo.SetMigrationUnconfirmed(true);
        entries[objectKey]->WUnlock();
    }
    placement_.SetOwner(ordinaryObject, localAddress_);
    DS_ASSERT_OK(topologyRuntime_.StartWithActiveLocalMember(localAddress_));

    auto api = std::make_shared<FakeWorkerMasterOCApi>(localAddress_);
    size_t pushMetaCalls = 0;
    api->pushMetaHandler_ = [&](master::PushMetaToMasterReqPb &, master::PushMetaToMasterRspPb &) {
        ++pushMetaCalls;
        return Status(K_RUNTIME_ERROR, "metadata recovery must remain disabled");
    };
    std::unordered_set<std::string> checkedObjects;
    api->checkLocationHandler_ = [&](master::CheckObjectDataLocationReqPb &req,
                                     master::CheckObjectDataLocationRspPb &rsp) {
        for (const auto &objectVersion : req.object_versions()) {
            const auto &objectKey = objectVersion.object_key();
            checkedObjects.emplace(objectKey);
            if (objectKey == markerRaceObject) {
                RETURN_IF_NOT_OK(entries[objectKey]->WLock());
                (*entries[objectKey])->stateInfo.SetPrimaryCopy(false);
                (*entries[objectKey])->stateInfo.SetNeedToDelete(true);
                (*entries[objectKey])->stateInfo.SetMigrationUnconfirmed(true);
                entries[objectKey]->WUnlock();
            } else if (objectKey == versionRaceObject) {
                RETURN_IF_NOT_OK(entries[objectKey]->WLock());
                (*entries[objectKey])->SetCreateTime((*entries[objectKey])->GetCreateTime() + 1);
                entries[objectKey]->WUnlock();
            } else if (objectKey == identityRaceObject) {
                auto replacement = std::make_unique<ObjCacheShmUnit>();
                replacement->SetDataSize(1024);
                replacement->SetCreateTime(objectVersion.version());
                replacement->SetLifeState(ObjectLifeState::OBJECT_PUBLISHED);
                replacement->stateInfo.SetDataFormat(DataFormat::BINARY);
                replacement->stateInfo.SetPrimaryCopy(true);
                RETURN_IF_NOT_OK(entries[objectKey]->WLock());
                entries[objectKey]->SetRealObject(std::move(replacement));
                entries[objectKey]->WUnlock();
            }
            rsp.add_need_clear_object_keys(objectKey);
        }
        return Status::OK();
    };
    auto apiManager = std::make_shared<FakeWorkerMasterApiManager>(localAddress_, metadataRoute_);
    apiManager->SetApi(api);
    dataClearImpl_ = std::make_shared<WorkerOcServiceClearDataFlow>(
        objectTable_, globalRefTable_, apiManager, gRefProc_, deleteProc_, metadataRoute_, *endpointPolicy_,
        localAddress_.ToString());

    ClearDataRetryIds retryIds;
    dataClearImpl_->ClearMatchedObjects({ ordinaryObject, markerRaceObject, versionRaceObject, identityRaceObject,
                                          unconfirmedObject, secondUnconfirmedObject },
                                        retryIds);
    EXPECT_EQ(objectTable_->Contains(ordinaryObject).GetCode(), K_NOT_FOUND);
    EXPECT_TRUE(objectTable_->Contains(markerRaceObject).IsOk());
    EXPECT_TRUE(objectTable_->Contains(versionRaceObject).IsOk());
    EXPECT_TRUE(objectTable_->Contains(identityRaceObject).IsOk());
    EXPECT_TRUE(objectTable_->Contains(unconfirmedObject).IsOk());
    EXPECT_TRUE(objectTable_->Contains(secondUnconfirmedObject).IsOk());
    EXPECT_TRUE((*entries[markerRaceObject])->stateInfo.IsMigrationUnconfirmed());
    EXPECT_EQ((*entries[versionRaceObject])->GetCreateTime(), 2U);
    for (const auto &objectKey : { unconfirmedObject, secondUnconfirmedObject }) {
        EXPECT_TRUE((*entries[objectKey])->stateInfo.IsMigrationUnconfirmed());
        EXPECT_FALSE((*entries[objectKey])->stateInfo.IsPrimaryCopy());
        EXPECT_TRUE((*entries[objectKey])->stateInfo.IsNeedToDelete());
    }
    EXPECT_THAT(checkedObjects,
                UnorderedElementsAre(ordinaryObject, markerRaceObject, versionRaceObject, identityRaceObject));
    EXPECT_EQ(pushMetaCalls, 0U);
    EXPECT_TRUE(retryIds.Empty());

    ClearDataRetryIds repeatedCleanupRetryIds;
    dataClearImpl_->ClearTopologyFailureMatchedObjects({ unconfirmedObject }, repeatedCleanupRetryIds);
    EXPECT_EQ(pushMetaCalls, 0U);
    EXPECT_TRUE((*entries[unconfirmedObject])->stateInfo.IsMigrationUnconfirmed());
    EXPECT_TRUE(repeatedCleanupRetryIds.Empty());
    dataClearImpl_.reset();
}

TEST_F(WorkerOcServiceImplTest, TopologyCleanupOrdinaryObjectsDoesNotRecoverMetadata)
{
    Parallel::InitParallelThreadPool(1);
    const std::string recoveredObject = "ordinary-recovered-copy";
    const std::string changedObject = "ordinary-changed-during-recovery";
    AddReadableObject(recoveredObject);
    AddReadableObject(changedObject);
    std::unordered_map<std::string, std::shared_ptr<SafeObjType>> entries;
    for (const auto &objectKey : { recoveredObject, changedObject }) {
        DS_ASSERT_OK(objectTable_->Get(objectKey, entries[objectKey]));
        placement_.SetOwner(objectKey, localAddress_);
    }
    DS_ASSERT_OK(topologyRuntime_.StartWithActiveLocalMember(localAddress_));

    auto api = std::make_shared<FakeWorkerMasterOCApi>(localAddress_);
    api->checkLocationHandler_ = [](master::CheckObjectDataLocationReqPb &req,
                                    master::CheckObjectDataLocationRspPb &rsp) {
        for (const auto &object : req.object_versions()) {
            rsp.add_need_clear_object_keys(object.object_key());
        }
        return Status::OK();
    };
    size_t pushMetaCalls = 0;
    api->pushMetaHandler_ = [&](master::PushMetaToMasterReqPb &req, master::PushMetaToMasterRspPb &) {
        ++pushMetaCalls;
        EXPECT_EQ(req.metas_size(), 1);
        if (req.metas(0).object_key() != changedObject) {
            EXPECT_EQ(req.metas(0).object_key(), recoveredObject);
            return Status::OK();
        }
        auto &entry = entries.at(changedObject);
        RETURN_IF_NOT_OK(entry->WLock());
        (*entry)->SetCreateTime((*entry)->GetCreateTime() + 1);
        entry->WUnlock();
        return Status(K_RPC_UNAVAILABLE, "metadata recovery unavailable");
    };
    auto apiManager = std::make_shared<FakeWorkerMasterApiManager>(localAddress_, metadataRoute_);
    apiManager->SetApi(api);
    dataClearImpl_ = std::make_shared<WorkerOcServiceClearDataFlow>(
        objectTable_, globalRefTable_, apiManager, gRefProc_, deleteProc_, metadataRoute_, *endpointPolicy_,
        localAddress_.ToString());

    ClearDataRetryIds recoveredRetryIds;
    dataClearImpl_->ClearTopologyFailureMatchedObjects({ recoveredObject }, recoveredRetryIds);
    EXPECT_EQ(pushMetaCalls, 0U);
    EXPECT_EQ(objectTable_->Contains(recoveredObject).GetCode(), K_NOT_FOUND);
    EXPECT_TRUE(recoveredRetryIds.Empty());

    ClearDataRetryIds failedRetryIds;
    dataClearImpl_->ClearTopologyFailureMatchedObjects({ changedObject }, failedRetryIds);
    EXPECT_EQ(pushMetaCalls, 0U);
    EXPECT_EQ(objectTable_->Contains(changedObject).GetCode(), K_NOT_FOUND);
    EXPECT_TRUE(failedRetryIds.Empty());
    dataClearImpl_.reset();
}

TEST_F(WorkerOcServiceImplTest, MasterDrivenUnconfirmedPayloadIsRetainedWithoutRecovery)
{
    Parallel::InitParallelThreadPool(1);
    const std::string objectKey = "unconfirmed-recovery-retry";
    AddReadableObject(objectKey);
    std::shared_ptr<SafeObjType> entry;
    DS_ASSERT_OK(objectTable_->Get(objectKey, entry));
    DS_ASSERT_OK(entry->WLock());
    (*entry)->stateInfo.SetPrimaryCopy(false);
    (*entry)->stateInfo.SetNeedToDelete(true);
    (*entry)->stateInfo.SetMigrationUnconfirmed(true);
    entry->WUnlock();
    placement_.SetOwner(objectKey, localAddress_);
    DS_ASSERT_OK(topologyRuntime_.StartWithActiveLocalMember(localAddress_));

    auto api = std::make_shared<FakeWorkerMasterOCApi>(localAddress_);
    size_t pushMetaCalls = 0;
    api->pushMetaHandler_ = [&pushMetaCalls](master::PushMetaToMasterReqPb &, master::PushMetaToMasterRspPb &) {
        ++pushMetaCalls;
        return Status(K_RPC_UNAVAILABLE, "metadata recovery unavailable");
    };
    auto apiManager = std::make_shared<FakeWorkerMasterApiManager>(localAddress_, metadataRoute_);
    apiManager->SetApi(api);
    dataClearImpl_ = std::make_shared<WorkerOcServiceClearDataFlow>(objectTable_, globalRefTable_, apiManager,
                                                                    gRefProc_, deleteProc_, metadataRoute_,
                                                                    *endpointPolicy_, localAddress_.ToString());

    ClearDataRetryIds retryIds;
    dataClearImpl_->ClearMatchedObjects({ objectKey }, retryIds);

    EXPECT_EQ(pushMetaCalls, 0U);
    EXPECT_TRUE(retryIds.Empty());
    EXPECT_TRUE(objectTable_->Contains(objectKey).IsOk());
    EXPECT_TRUE((*entry)->HasCompleteUnconfirmedPayload());
    dataClearImpl_.reset();
}

TEST_F(WorkerOcServiceImplTest, ExpiredMigrationSkipsRecoveryAndUsesTopologyCleanup)
{
    const std::string objectKey = "expired-migration-cleanup";
    AddReadableObject(objectKey);
    std::shared_ptr<SafeObjType> entry;
    DS_ASSERT_OK(objectTable_->Get(objectKey, entry));
    DS_ASSERT_OK(entry->WLock());
    (*entry)->stateInfo.SetNeedToDelete(true);
    (*entry)->stateInfo.SetMigrationExpired(true);
    entry->WUnlock();
    placement_.SetOwner(objectKey, localAddress_);
    DS_ASSERT_OK(topologyRuntime_.StartWithActiveLocalMember(localAddress_));

    auto api = std::make_shared<FakeWorkerMasterOCApi>(localAddress_);
    size_t pushMetaCalls = 0;
    api->pushMetaHandler_ = [&pushMetaCalls](master::PushMetaToMasterReqPb &, master::PushMetaToMasterRspPb &) {
        ++pushMetaCalls;
        return Status::OK();
    };
    api->checkLocationHandler_ = [&objectKey](master::CheckObjectDataLocationReqPb &,
                                              master::CheckObjectDataLocationRspPb &rsp) {
        rsp.add_need_clear_object_keys(objectKey);
        return Status::OK();
    };
    auto apiManager = std::make_shared<FakeWorkerMasterApiManager>(localAddress_, metadataRoute_);
    apiManager->SetApi(api);
    dataClearImpl_ = std::make_shared<WorkerOcServiceClearDataFlow>(objectTable_, globalRefTable_, apiManager,
                                                                    gRefProc_, deleteProc_, metadataRoute_,
                                                                    *endpointPolicy_, localAddress_.ToString());

    ClearDataRetryIds retryIds;
    dataClearImpl_->ClearTopologyFailureMatchedObjects({ objectKey }, retryIds);

    EXPECT_EQ(pushMetaCalls, 0U);
    EXPECT_TRUE(retryIds.Empty());
    EXPECT_EQ(objectTable_->Contains(objectKey).GetCode(), K_NOT_FOUND);
    dataClearImpl_.reset();
}

TEST_F(WorkerOcServiceImplTest, TopologyCleanupSnapshotsAreBoundedByMasterBatch)
{
    constexpr size_t objectCount = 501;
    std::vector<std::string> objectKeys;
    objectKeys.reserve(objectCount);
    for (size_t i = 0; i < objectCount; ++i) {
        objectKeys.emplace_back("bounded-topology-cleanup-" + std::to_string(i));
        AddObject(objectKeys.back());
        placement_.SetOwner(objectKeys.back(), localAddress_);
    }
    std::shared_ptr<SafeObjType> lastEntry;
    DS_ASSERT_OK(objectTable_->Get(objectKeys.back(), lastEntry));
    DS_ASSERT_OK(topologyRuntime_.StartWithActiveLocalMember(localAddress_));

    auto api = std::make_shared<FakeWorkerMasterOCApi>(localAddress_);
    std::vector<size_t> requestSizes;
    api->checkLocationHandler_ = [&](master::CheckObjectDataLocationReqPb &req,
                                     master::CheckObjectDataLocationRspPb &rsp) {
        requestSizes.emplace_back(req.object_versions_size());
        if (requestSizes.size() == 1) {
            RETURN_IF_NOT_OK(lastEntry->WLock());
            (*lastEntry)->SetCreateTime((*lastEntry)->GetCreateTime() + 1);
            lastEntry->WUnlock();
        }
        for (const auto &object : req.object_versions()) {
            rsp.add_need_clear_object_keys(object.object_key());
        }
        return Status::OK();
    };
    auto apiManager = std::make_shared<FakeWorkerMasterApiManager>(localAddress_, metadataRoute_);
    apiManager->SetApi(api);
    dataClearImpl_ = std::make_shared<WorkerOcServiceClearDataFlow>(objectTable_, globalRefTable_, apiManager,
                                                                    gRefProc_, deleteProc_, metadataRoute_,
                                                                    *endpointPolicy_, localAddress_.ToString());

    ClearDataRetryIds retryIds;
    dataClearImpl_->ClearTopologyFailureMatchedObjects(objectKeys, retryIds);

    EXPECT_THAT(requestSizes, ElementsAre(500U, 1U));
    EXPECT_TRUE(retryIds.Empty());
    EXPECT_EQ(objectTable_->Contains(objectKeys.back()).GetCode(), K_NOT_FOUND);
    dataClearImpl_.reset();
}

TEST_F(WorkerOcServiceImplTest, TopologyCleanupSnapshotDoesNotDeleteReinsertedKey)
{
    const std::string key = "reinserted-during-cleanup";
    AddObject(key);
    std::vector<std::string> ordinary;
    std::vector<std::string> unconfirmed;
    WorkerOcServiceClearDataFlow::TopologyCleanupSnapshots snapshots;
    dataClearImpl_->PartitionTopologyCleanupObjects({ key }, ordinary, unconfirmed, snapshots);
    ASSERT_EQ(snapshots.size(), 1U);
    std::weak_ptr<SafeObjType> oldEntry = snapshots.at(key).entry;
    DS_ASSERT_OK(objectTable_->Erase(key));
    AddObject(key);
    EXPECT_FALSE(oldEntry.expired());
    dataClearImpl_->ClearTopologyObjects(ordinary, snapshots);
    EXPECT_TRUE(objectTable_->Contains(key).IsOk());
    snapshots.clear();
    EXPECT_TRUE(oldEntry.expired());
}

TEST_F(WorkerOcServiceImplTest, TopologyCleanupSubmitsOnlyMatchedLocalKeys)
{
    class KeyFilter : public cluster::IKeyFilter {
    public:
        bool Contains(std::string_view key) const override
        {
            return keys.count(std::string(key)) != 0;
        }
        std::string DebugString() const override
        {
            return "test-key-filter";
        }
        std::unordered_set<std::string> keys;
    } filter;
    std::unordered_set<std::string> allKeys;
    constexpr size_t OBJECT_COUNT = 64;
    for (size_t index = 0; index < OBJECT_COUNT; ++index) {
        const auto key = "cleanup-selection-" + std::to_string(index);
        AddObject(key);
        allKeys.insert(key);
        if (index % 2 == 0) {
            filter.keys.insert(key);
        }
    }
    using Request = WorkerOcServiceClearDataFlow::OwnedTopologyClearRequest;
    BINEXPECT_CALL(&WorkerOcServiceClearDataFlow::SubmitOwnedTopologyCleanup, (_))
        .Times(3)
        .WillRepeatedly(Invoke([&filter](Request request) {
            EXPECT_EQ(request.businessOperationId, "selection-test");
            EXPECT_EQ(request.objectIds.size(), filter.keys.size());
            EXPECT_EQ((std::unordered_set<std::string>{ request.objectIds.begin(), request.objectIds.end() }),
                      filter.keys);
        }));
    cluster::TopologyPhaseAction action;
    action.failed = cluster::MemberIdentity{ std::string(16, 'a'), "127.0.0.1:18482" };
    cluster::CancellationToken cancellation;
    const auto deadline = std::chrono::steady_clock::now() + std::chrono::seconds(5);
    DS_ASSERT_OK(dataClearImpl_->SubmitTopologyFailureCleanup(action, filter, "selection-test", deadline, cancellation));
    filter.keys = allKeys;
    DS_ASSERT_OK(dataClearImpl_->SubmitTopologyFailureCleanup(action, filter, "selection-test", deadline, cancellation));
    filter.keys.clear();
    DS_ASSERT_OK(dataClearImpl_->SubmitTopologyFailureCleanup(action, filter, "selection-test", deadline, cancellation));
    EXPECT_EQ(objectTable_->GetSize(), OBJECT_COUNT);
}

TEST_F(WorkerOcServiceImplTest, ClearDataRetryImplShouldRouteFailedIdsToRetryStages)
{
    using ClearMatchedObjectsMethod =
        void (WorkerOcServiceClearDataFlow::*)(const std::vector<std::string> &, ClearDataRetryIds &);
    using ClearTopologyObjectsMethod =
        void (WorkerOcServiceClearDataFlow::*)(const std::vector<std::string> &, ClearDataRetryIds &);
    using RetryIncreaseMasterRefMethod =
        void (WorkerOcServiceClearDataFlow::*)(const std::vector<std::string> &, ClearDataRetryIds &);
    using RetryRecoverMasterAppRefMethod =
        void (WorkerOcServiceClearDataFlow::*)(const std::vector<std::string> &, ClearDataRetryIds &);

    std::vector<std::string> clearObjIds;
    std::vector<std::string> topologyObjIds;
    std::vector<std::string> increaseObjIds;
    std::vector<std::string> recoverObjIds;
    BINEXPECT_CALL((ClearMatchedObjectsMethod) & WorkerOcServiceClearDataFlow::ClearMatchedObjects, (_, _))
        .WillOnce(Invoke([&clearObjIds](const std::vector<std::string> &objIds,
                                        ClearDataRetryIds &retryIds) {
            clearObjIds = objIds;
            retryIds.clearFailedIds.emplace("clear-next");
        }));
    BINEXPECT_CALL(
        (ClearTopologyObjectsMethod) & WorkerOcServiceClearDataFlow::ClearTopologyFailureMatchedObjects, (_, _))
        .WillOnce(Invoke([&topologyObjIds](const std::vector<std::string> &objIds, ClearDataRetryIds &retryIds) {
            topologyObjIds = objIds;
            retryIds.topologyCheckFailedIds.emplace("topology-next");
        }));
    BINEXPECT_CALL((RetryIncreaseMasterRefMethod) & WorkerOcServiceClearDataFlow::RetryIncreaseMasterRef, (_, _))
        .WillOnce(Invoke([&increaseObjIds](const std::vector<std::string> &objIds,
                                           ClearDataRetryIds &retryIds) {
            increaseObjIds = objIds;
            retryIds.increaseFailedIds.emplace("increase-next");
        }));
    BINEXPECT_CALL((RetryRecoverMasterAppRefMethod) &
                       WorkerOcServiceClearDataFlow::RetryRecoverMasterAppRef,
                   (_, _))
        .WillOnce(Invoke([&recoverObjIds](const std::vector<std::string> &objIds,
                                          ClearDataRetryIds &retryIds) {
            recoverObjIds = objIds;
            retryIds.recoverAppRefFailedIds.emplace("recover-next");
        }));

    ClearDataRetryIds retryIds;
    retryIds.clearFailedIds = { "clear-1", "clear-2" };
    retryIds.topologyCheckFailedIds = { "topology-1" };
    retryIds.increaseFailedIds = { "increase-1" };
    retryIds.recoverAppRefFailedIds = { "recover-1", "recover-2" };

    ClearDataRetryIds nextRetryIds;
    ClearDataReqPb req;
    dataClearImpl_->ClearDataRetryImpl(req, retryIds, nextRetryIds);

    EXPECT_THAT(clearObjIds, UnorderedElementsAre("clear-1", "clear-2"));
    EXPECT_THAT(topologyObjIds, UnorderedElementsAre("topology-1"));
    EXPECT_THAT(increaseObjIds, UnorderedElementsAre("increase-1"));
    EXPECT_THAT(recoverObjIds, UnorderedElementsAre("recover-1", "recover-2"));
    EXPECT_THAT(nextRetryIds.clearFailedIds, UnorderedElementsAre("clear-next"));
    EXPECT_THAT(nextRetryIds.topologyCheckFailedIds, UnorderedElementsAre("topology-next"));
    EXPECT_THAT(nextRetryIds.increaseFailedIds, UnorderedElementsAre("increase-next"));
    EXPECT_THAT(nextRetryIds.recoverAppRefFailedIds, UnorderedElementsAre("recover-next"));
}

TEST_F(WorkerOcServiceImplTest, TopologyRecoveryRetryUsesBoundedExponentialBackoff)
{
    ClearDataRetryIds ordinaryRetry;
    EXPECT_EQ(dataClearImpl_->CalculateRetryIntervalMs(100, ordinaryRetry), 200U);

    ClearDataRetryIds topologyRetry;
    topologyRetry.topologyCheckFailedIds.emplace("recover-meta");
    EXPECT_EQ(dataClearImpl_->CalculateRetryIntervalMs(0, topologyRetry), 200U);
    EXPECT_EQ(dataClearImpl_->CalculateRetryIntervalMs(1, topologyRetry), 200U);
    EXPECT_EQ(dataClearImpl_->CalculateRetryIntervalMs(2, topologyRetry), 400U);
    EXPECT_EQ(dataClearImpl_->CalculateRetryIntervalMs(3, topologyRetry), 800U);
    EXPECT_EQ(dataClearImpl_->CalculateRetryIntervalMs(5, topologyRetry), 3200U);
    EXPECT_EQ(dataClearImpl_->CalculateRetryIntervalMs(6, topologyRetry), 5000U);
    EXPECT_EQ(dataClearImpl_->CalculateRetryIntervalMs(100, topologyRetry), 5000U);
}

TEST_F(WorkerOcServiceImplTest, NotifyRemoteGetRejectsAfterIncomingMigrationAdmissionCloses)
{
    ASSERT_NE(impl_->gMigrateProc_, nullptr);
    DS_ASSERT_OK(topologyRuntime_.StartWithActiveLocalMember(localAddress_));
    constexpr std::chrono::seconds closeBudget(1);
    DS_ASSERT_OK(impl_->gMigrateProc_->CloseIncomingMigrationAdmissionAndWait(
        std::chrono::steady_clock::now() + closeBudget));

    NotifyRemoteGetReqPb req;
    req.add_object_keys("late-notify-remote-get-object");
    NotifyRemoteGetRspPb rsp;
    EXPECT_EQ(impl_->NotifyRemoteGet(req, rsp).GetCode(), StatusCode::K_NOT_READY);
}

TEST_F(WorkerOcServiceImplTest, NotifyRemoteGetRejectsStaleRebalancePolicyFence)
{
    ASSERT_NE(impl_->gMigrateProc_, nullptr);
    NotifyRemoteGetReqPb req;
    req.add_object_keys("stale-fenced-notify-object");
    req.set_has_rebalance_policy_fence(true);
    req.set_target_eviction_policy(master::EVICTION_POLICY_HEAT);
    req.set_target_eviction_policy_epoch(0);
    req.set_rebalance_task_id("stale-notify-target-task");
    NotifyRemoteGetRspPb rsp;

    EXPECT_EQ(impl_->NotifyRemoteGet(req, rsp).GetCode(), StatusCode::K_NOT_READY);
}

TEST_F(WorkerOcServiceImplTest, ExitIntentRejectsClientHealthBeforeTopologyDrainStarts)
{
    ASSERT_NE(impl_->gMigrateProc_, nullptr);
    Raii restoreHealth([] {
        SetTopologyServingAdmission(true);
        SetUnhealthy();
    });
    SetTopologyServingAdmission(true);
    DS_ASSERT_OK(SetHealthy());
    ASSERT_TRUE(IsHealthy());
    DS_ASSERT_OK(topologyRuntime_.StartWithActiveLocalMember(localAddress_));
    exitRequested_.store(true, std::memory_order_relaxed);

    ScopedRequestContext requestContext;
    GetRequestContext()->reqTimeoutDuration.Init(K_META_MOVING_RETRY_TIMEOUT_MS);
    HealthCheckRequestPb req;
    HealthCheckReplyPb rsp;
    EXPECT_EQ(impl_->HealthCheck(req, rsp).GetCode(), K_SCALE_DOWN);
    EXPECT_FALSE(impl_->MigrateDataStarted());
}

TEST_F(WorkerOcServiceImplTest, ShutdownRequestRejectsClientHealthWithoutTopologyExitIntent)
{
    ASSERT_NE(impl_->gMigrateProc_, nullptr);
    Raii restoreHealth([] {
        SetTopologyServingAdmission(true);
        SetUnhealthy();
    });
    SetTopologyServingAdmission(true);
    DS_ASSERT_OK(SetHealthy());
    ASSERT_TRUE(IsHealthy());
    DS_ASSERT_OK(topologyRuntime_.StartWithActiveLocalMember(localAddress_));

    impl_->RequestShutdown();

    EXPECT_FALSE(exitRequested_.load(std::memory_order_acquire));
    ScopedRequestContext requestContext;
    GetRequestContext()->reqTimeoutDuration.Init(K_META_MOVING_RETRY_TIMEOUT_MS);
    HealthCheckRequestPb req;
    HealthCheckReplyPb rsp;
    EXPECT_EQ(impl_->HealthCheck(req, rsp).GetCode(), K_SCALE_DOWN);
}

TEST_F(WorkerOcServiceImplTest, IncomingMigrationGateClosureDoesNotImpersonateTopologyScaleInDrain)
{
    ASSERT_NE(impl_->gMigrateProc_, nullptr);

    constexpr std::chrono::seconds closeBudget(1);
    DS_ASSERT_OK(impl_->gMigrateProc_->CloseIncomingMigrationAdmissionAndWait(
        std::chrono::steady_clock::now() + closeBudget));

    EXPECT_FALSE(impl_->MigrateDataStarted());
    DS_ASSERT_OK(impl_->AcquireClientWriteAdmission());
    impl_->ReleaseClientWriteAdmission();
}

TEST_F(WorkerOcServiceImplTest, ScaleInMigrationStopsOnlyAfterExitGraceExpires)
{
    cluster::CancellationToken cancellation;
    const auto deadline = std::chrono::steady_clock::now() + std::chrono::seconds(5);
    impl_->RequestShutdown();
    DS_ASSERT_OK(impl_->MigrateData({}, "scale-in", deadline, cancellation));

    impl_->RequestScaleInMigrationStop();
    cluster::TopologyPhaseAction action;
    action.taskId = "scale-in";
    EXPECT_EQ(impl_->DrainTopologyScaleInData(action, "retry", deadline, cancellation).GetCode(),
              K_RPC_DEADLINE_EXCEEDED);
    EXPECT_FALSE(impl_->MigrateDataStarted());
    EXPECT_EQ(impl_->MigrateData({}, "scale-in", deadline, cancellation).GetCode(), K_RPC_DEADLINE_EXCEEDED);
    EXPECT_EQ(impl_->MigrateAppendData({ "append" }, "scale-in", deadline, cancellation).GetCode(),
              K_RPC_DEADLINE_EXCEEDED);
    DS_ASSERT_OK(impl_->MigrateData({}, ""));
}

TEST_F(WorkerOcServiceImplTest, ScaleInGraceStartsOnceAndOnlyDelaysAppend)
{
    cluster::CancellationToken cancellation;
    const auto start = std::chrono::steady_clock::now();
    impl_->CloseClientWriteAdmission();
    const auto ready = impl_->appendProc_->migrationReadyAt_;
    EXPECT_GE(ready, start + std::chrono::seconds(2));
    impl_->CloseClientWriteAdmission();
    EXPECT_EQ(impl_->appendProc_->migrationReadyAt_, ready);
    DS_ASSERT_OK(impl_->MigrateAppendData({}, "empty", start, cancellation));
    const std::vector<std::string> keys{ "append" };
    EXPECT_EQ(impl_->MigrateAppendData(keys, "expired", start, cancellation).GetCode(), K_RPC_DEADLINE_EXCEEDED);
    cancellation.Cancel();
    EXPECT_EQ(impl_->MigrateAppendData(keys, "cancelled", ready, cancellation).GetCode(), K_NOT_READY);
}

TEST_F(WorkerOcServiceImplTest, ClientWriteAdmissionReportsDrainedOnlyAfterLastWriterReturns)
{
    EXPECT_FALSE(impl_->IsClientWriteAdmissionDrained());
    DS_ASSERT_OK(impl_->AcquireClientWriteAdmission());
    impl_->CloseClientWriteAdmission();
    EXPECT_FALSE(impl_->IsClientWriteAdmissionDrained());

    impl_->ReleaseClientWriteAdmission();
    EXPECT_TRUE(impl_->IsClientWriteAdmissionDrained());
}

TEST_F(WorkerOcServiceImplTest, ClientWriteDrainTimesOutWhileAdmittedWriteIsRunning)
{
    DS_ASSERT_OK(impl_->AcquireClientWriteAdmission());
    cluster::CancellationToken cancellation;

    EXPECT_EQ(impl_->WaitClientWritesDrained(std::chrono::steady_clock::now(), cancellation).GetCode(),
              K_RPC_DEADLINE_EXCEEDED);
    EXPECT_EQ(impl_->GetAdmittedClientWriteCount(), 1UL);
    EXPECT_FALSE(impl_->IsClientWriteAdmissionDrained());

    impl_->ReleaseClientWriteAdmission();
    EXPECT_TRUE(impl_->IsClientWriteAdmissionDrained());
}

TEST_F(WorkerOcServiceImplTest, DrainRejectsClientWrites)
{
    ASSERT_NE(impl_->gMigrateProc_, nullptr);
    Raii restore([] {
        SetTopologyServingAdmission(true);
        SetUnhealthy();
    });
    SetTopologyServingAdmission(true);
    DS_ASSERT_OK(SetHealthy());
    ASSERT_TRUE(IsHealthy());
    DS_ASSERT_OK(topologyRuntime_.StartWithActiveLocalMember(localAddress_));
    exitRequested_.store(true, std::memory_order_release);

    cluster::TopologyPhaseAction action;
    action.taskId = "client-write-fence-task";
    cluster::CancellationToken cancellation;
    constexpr std::chrono::seconds drainBudget(1);
    DS_ASSERT_OK(impl_->DrainTopologyScaleInData(action, "client-write-fence-operation",
                                                 std::chrono::steady_clock::now() + drainBudget, cancellation));
    EXPECT_TRUE(impl_->MigrateDataStarted());
    ASSERT_TRUE(IsHealthy());

    ScopedRequestContext requestContext;
    GetRequestContext()->reqTimeoutDuration.Init(K_META_MOVING_RETRY_TIMEOUT_MS);
    CreateReqPb req;
    req.set_object_key("write-after-drain");
    req.set_data_size(1);
    CreateRspPb rsp;
    EXPECT_EQ(impl_->Create(req, rsp).GetCode(), K_SCALE_DOWN);
    EXPECT_FALSE(rsp.has_worker_redirect());
    EXPECT_EQ(objectTable_->GetSize(), 0);
}

TEST_F(WorkerOcServiceImplTest, ClosedAdmissionRejectsRoutedCreateBeforeDataDrain)
{
    Raii restore([] {
        SetTopologyServingAdmission(true);
        SetUnhealthy();
    });
    SetTopologyServingAdmission(true);
    DS_ASSERT_OK(SetHealthy());
    DS_ASSERT_OK(topologyRuntime_.StartWithActiveLocalMember(localAddress_));
    impl_->CloseClientWriteAdmission();
    exitRequested_.store(true, std::memory_order_release);

    ScopedRequestContext requestContext;
    GetRequestContext()->reqTimeoutDuration.Init(K_META_MOVING_RETRY_TIMEOUT_MS);
    CreateReqPb req;
    req.set_object_key("routed-write-after-exit-intent");
    req.set_data_size(1);
    req.set_is_routed(true);
    CreateRspPb rsp;

    DS_ASSERT_OK(impl_->Create(req, rsp));
    ASSERT_TRUE(rsp.has_worker_redirect());
    EXPECT_TRUE(rsp.worker_redirect().request_not_executed());
    EXPECT_EQ(rsp.worker_redirect().candidate_addresses_size(), 0);
    EXPECT_EQ(objectTable_->GetSize(), 0);
    EXPECT_FALSE(impl_->MigrateDataStarted());
}

TEST_F(WorkerOcServiceImplTest, ScaleInDrainWaitsForLocalPreShutdownGateBeforeClosingWrites)
{
    impl_->RegisterAsyncTasksDoneChecker(
        [this](const std::string &, std::chrono::steady_clock::time_point,
               const cluster::CancellationToken &) {
            EXPECT_FALSE(impl_->MigrateDataStarted());
            return Status(K_NOT_READY, "local pre-shutdown gate remains closed");
        });
    cluster::TopologyPhaseAction action;
    action.taskId = "local-pre-shutdown-gate-task";
    cluster::CancellationToken cancellation;
    constexpr std::chrono::seconds drainBudget(1);

    EXPECT_EQ(impl_->DrainTopologyScaleInData(action, "local-pre-shutdown-gate-operation",
                                              std::chrono::steady_clock::now() + drainBudget, cancellation)
                  .GetCode(),
              K_NOT_READY);
    EXPECT_FALSE(impl_->MigrateDataStarted());
}

TEST_F(WorkerOcServiceImplWithAllocatorTest, ScaleInDrainWaitsForAdmittedClientWrite)
{
    const std::string injectPoint = "worker.Create.begin";
    Raii restore([&injectPoint] {
        (void)inject::Clear(injectPoint);
        SetTopologyServingAdmission(true);
        SetUnhealthy();
    });
    SetTopologyServingAdmission(true);
    DS_ASSERT_OK(SetHealthy());
    DS_ASSERT_OK(topologyRuntime_.StartWithActiveLocalMember(localAddress_));
    DS_ASSERT_OK(inject::Set("worker.Create.auth", "1*return(K_OK)"));
    DS_ASSERT_OK(inject::Set(injectPoint, "pause()"));

    const auto clientId = ClientKey::Intern("admitted-write-drain-client");
    DS_ASSERT_OK(worker::ClientManager::Instance().AddClient(clientId, -1));
    Raii removeClient([&clientId] { worker::ClientManager::Instance().RemoveClient(clientId); });
    CreateReqPb req;
    req.set_client_id(clientId);
    req.set_object_key("admitted-write-before-scale-in-snapshot");
    req.set_data_size(1);
    CreateRspPb rsp;
    auto requestFuture = std::async(std::launch::async, [this, &req, &rsp] {
        ScopedRequestContext requestContext;
        GetRequestContext()->reqTimeoutDuration.Init(K_META_MOVING_RETRY_TIMEOUT_MS);
        return impl_->Create(req, rsp);
    });
    constexpr std::chrono::seconds schedulingTimeout(1);
    ASSERT_TRUE(WaitForInjectPointExecuteCount(injectPoint, 1, schedulingTimeout));

    cluster::TopologyPhaseAction action;
    action.taskId = "admitted-write-drain-task";
    cluster::CancellationToken cancellation;
    constexpr std::chrono::seconds drainBudget(2);
    auto drainFuture = std::async(std::launch::async, [this, &action, &cancellation, drainBudget] {
        return impl_->DrainTopologyScaleInData(action, "admitted-write-drain-operation",
                                               std::chrono::steady_clock::now() + drainBudget, cancellation);
    });
    constexpr std::chrono::milliseconds observationWindow(100);
    EXPECT_EQ(drainFuture.wait_for(observationWindow), std::future_status::timeout);
    EXPECT_FALSE(impl_->MigrateDataStarted());

    DS_ASSERT_OK(inject::Clear(injectPoint));
    DS_EXPECT_OK(requestFuture.get());
    DS_EXPECT_OK(drainFuture.get());
    EXPECT_TRUE(impl_->MigrateDataStarted());
}

TEST_F(WorkerOcServiceImplTest, NotifyRemoteGetHoldsAdmissionUntilRequestReturns)
{
    ASSERT_NE(impl_->gMigrateProc_, nullptr);
    DS_ASSERT_OK(topologyRuntime_.StartWithActiveLocalMember(localAddress_));
    constexpr std::chrono::seconds schedulingTimeout(1);
    constexpr std::chrono::seconds closeBudget(2);
    constexpr std::chrono::milliseconds observationWindow(50);
    const std::string injectPoint = "WorkerOCServiceImpl.NotifyRemoteGet.afterAdmission";

    // Block the RPC at the afterAdmission inject point so the test can assert
    // that CloseIncomingMigrationAdmissionAndWait waits while admission is held.
    DS_ASSERT_OK(inject::Set(injectPoint, "pause()"));

    NotifyRemoteGetReqPb req;
    req.add_object_keys("admission-hold-object");
    NotifyRemoteGetRspPb rsp;
    auto requestFuture = std::async(std::launch::async, [this, &req, &rsp] {
        return impl_->NotifyRemoteGet(req, rsp);
    });
    // Wait until the RPC hits the inject point - admission is acquired and held.
    const bool requestAdmitted = WaitForInjectPointExecuteCount(injectPoint, 1, schedulingTimeout);

    auto closeFuture = std::async(std::launch::async, [this, closeBudget] {
        return impl_->gMigrateProc_->CloseIncomingMigrationAdmissionAndWait(
            std::chrono::steady_clock::now() + closeBudget);
    });
    Status lateAdmission(K_RUNTIME_ERROR, "Migration admission gate did not close");
    const auto gateDeadline = std::chrono::steady_clock::now() + schedulingTimeout;
    do {
        lateAdmission = impl_->gMigrateProc_->AcquireIncomingMigrationAdmission();
        if (lateAdmission.IsOk()) {
            impl_->gMigrateProc_->ReleaseIncomingMigrationAdmission();
            std::this_thread::yield();
        }
    } while (lateAdmission.IsOk() && std::chrono::steady_clock::now() < gateDeadline);
    const auto closeStateWhileRequestPaused = closeFuture.wait_for(observationWindow);

    // Release the RPC by clearing the inject action.
    DS_ASSERT_OK(inject::Clear(injectPoint));
    (void)requestFuture.get();
    const auto closeStatus = closeFuture.get();

    EXPECT_TRUE(requestAdmitted);
    EXPECT_EQ(lateAdmission.GetCode(), StatusCode::K_NOT_READY);
    EXPECT_EQ(closeStateWhileRequestPaused, std::future_status::timeout);
    DS_EXPECT_OK(closeStatus);
}

TEST_F(WorkerOcServiceImplTest, NotifyRemoteGetReturnsFailureWhenDrainTimesOut)
{
    ASSERT_NE(impl_->gMigrateProc_, nullptr);
    DS_ASSERT_OK(topologyRuntime_.StartWithActiveLocalMember(localAddress_));
    constexpr std::chrono::seconds schedulingTimeout(1);
    constexpr std::chrono::milliseconds closeBudget(100);
    const std::string injectPoint = "WorkerOCServiceImpl.NotifyRemoteGet.afterAdmission";

    // Block the RPC at the afterAdmission inject point so drain will time out.
    DS_ASSERT_OK(inject::Set(injectPoint, "pause()"));

    NotifyRemoteGetReqPb req;
    req.add_object_keys("drain-timeout-object");
    NotifyRemoteGetRspPb rsp;
    auto requestFuture = std::async(std::launch::async, [this, &req, &rsp] {
        return impl_->NotifyRemoteGet(req, rsp);
    });
    // Wait until the RPC hits the inject point - admission is acquired and held.
    const bool requestAdmitted = WaitForInjectPointExecuteCount(injectPoint, 1, schedulingTimeout);

    // Drain with an already-expired deadline so it times out immediately.
    auto closeFuture = std::async(std::launch::async, [this, closeBudget] {
        return impl_->gMigrateProc_->CloseIncomingMigrationAdmissionAndWait(
            std::chrono::steady_clock::now() + closeBudget);
    });
    // Wait for drain to time out.
    const auto closeStatus = closeFuture.get();
    EXPECT_EQ(closeStatus.GetCode(), StatusCode::K_RPC_DEADLINE_EXCEEDED);
    EXPECT_TRUE(impl_->gMigrateProc_->IsIncomingMigrationDrainTimedOut());

    // Release the RPC. It should return K_NOT_READY (checkpoint A: admission closed).
    DS_ASSERT_OK(inject::Clear(injectPoint));
    const auto requestStatus = requestFuture.get();

    EXPECT_TRUE(requestAdmitted);
    EXPECT_EQ(requestStatus.GetCode(), StatusCode::K_NOT_READY);
}

TEST_F(WorkerOcServiceImplTest, DrainWaitsForIncomingMigrationBeforeSnapshotCollection)
{
    ASSERT_NE(impl_->gMigrateProc_, nullptr);
    DS_ASSERT_OK(topologyRuntime_.StartWithActiveLocalMember(localAddress_));
    constexpr std::chrono::seconds schedulingTimeout(1);
    constexpr std::chrono::seconds drainBudget(2);
    constexpr std::chrono::milliseconds observationWindow(50);
    const std::string requestPoint = "WorkerOCServiceImpl.NotifyRemoteGet.afterAdmission";
    const std::string closePoint = "WorkerOcServiceMigrateImpl.CloseIncomingMigrationAdmissionAndWait.closed";
    const std::string snapshotPoint = "WorkerOCServiceImpl.DrainTopologyScaleInData.beforeSnapshot";
    Raii clearInjects([&] {
        (void)inject::Clear(requestPoint);
        (void)inject::Clear(closePoint);
        (void)inject::Clear(snapshotPoint);
    });
    DS_ASSERT_OK(inject::Set(requestPoint, "pause()"));
    DS_ASSERT_OK(inject::Set(closePoint, "call()"));
    DS_ASSERT_OK(inject::Set(snapshotPoint, "call()"));

    NotifyRemoteGetReqPb req;
    req.add_object_keys("snapshot-order-object");
    NotifyRemoteGetRspPb rsp;
    auto requestFuture = std::async(std::launch::async, [this, &req, &rsp] {
        return impl_->NotifyRemoteGet(req, rsp);
    });
    ASSERT_TRUE(WaitForInjectPointExecuteCount(requestPoint, 1, schedulingTimeout));

    cluster::TopologyPhaseAction action;
    action.taskId = "snapshot-order-task";
    cluster::CancellationToken cancellation;
    auto drainFuture = std::async(std::launch::async, [this, &action, &cancellation, drainBudget] {
        return impl_->DrainTopologyScaleInData(action, "snapshot-order-operation",
                                               std::chrono::steady_clock::now() + drainBudget, cancellation);
    });
    ASSERT_TRUE(WaitForInjectPointExecuteCount(closePoint, 1, schedulingTimeout));
    std::this_thread::sleep_for(observationWindow);
    EXPECT_EQ(inject::GetExecuteCount(snapshotPoint), 0U);

    DS_ASSERT_OK(inject::Clear(requestPoint));
    EXPECT_EQ(requestFuture.get().GetCode(), StatusCode::K_NOT_READY);
    DS_EXPECT_OK(drainFuture.get());
    EXPECT_EQ(inject::GetExecuteCount(snapshotPoint), 1U);
}

TEST_F(WorkerOcServiceImplTest, ValidateWorkerStateReturnsTryAgainDuringStartupReconciliation)
{
    // worker crash and restart, reconciliation
    SetUnhealthy();
    ASSERT_FALSE(IsHealthy());
    FLAGS_enable_reconciliation = true;

    // controlBackendAvailableAtStartup=true: start reconciliation (reconciliationReady_=false)
    auto restartImpl = std::make_shared<WorkerOCServiceImpl>(
        localAddress_, localAddress_, objectTable_, nullptr, evictionManager_, nullptr, nullptr,
        topologyRuntime_.Engine(), metadataRoute_, topologyRuntime_.Engine()->Membership(), &exitRequested_,
        /*isRestart=*/true, /*controlBackendAvailableAtStartup=*/true);
    restartImpl->InitServiceImpl();

    ASSERT_TRUE(restartImpl->isRestart_);
    ASSERT_FALSE(restartImpl->reconciliationReady_.load(std::memory_order_acquire));
    ASSERT_TRUE(restartImpl->IsStartupReconciling());

    BthreadReadGuard noRecon;
    Status rc = restartImpl->ValidateWorkerState(noRecon, 60000);
    EXPECT_EQ(rc.GetCode(), K_TRY_AGAIN);

    // reconciliation finish, reconciliationReady_=true, g_health=true -> K_OK
    DS_ASSERT_OK(SetHealthy());
    restartImpl->reconciliationReady_.store(true, std::memory_order_release);
    ASSERT_TRUE(IsHealthy());
    ASSERT_FALSE(restartImpl->IsStartupReconciling());
}

TEST_F(WorkerOcServiceImplTest, ValidateWorkerStateReturnsNotReadyWhenReconciliationSkippedAndUnhealthy)
{
    // skip reconciliation(controlBackend=false)
    SetUnhealthy();
    ASSERT_FALSE(IsHealthy());
    FLAGS_enable_reconciliation = true;

    // controlBackendAvailableAtStartup=false: reconciliationReady_=true (skip reconciliation)
    auto skipImpl = std::make_shared<WorkerOCServiceImpl>(
        localAddress_, localAddress_, objectTable_, nullptr, evictionManager_, nullptr, nullptr,
        topologyRuntime_.Engine(), metadataRoute_, topologyRuntime_.Engine()->Membership(), &exitRequested_,
        /*isRestart=*/true, /*controlBackendAvailableAtStartup=*/false);
    skipImpl->InitServiceImpl();

    ASSERT_TRUE(skipImpl->isRestart_);
    ASSERT_TRUE(skipImpl->reconciliationReady_.load(std::memory_order_acquire));
    ASSERT_FALSE(skipImpl->IsStartupReconciling());

    BthreadReadGuard noRecon;
    Status rc = skipImpl->ValidateWorkerState(noRecon, 60000);
    EXPECT_EQ(rc.GetCode(), K_NOT_READY);

    DS_ASSERT_OK(SetHealthy());
}

TEST_F(WorkerOcServiceImplTest, ValidateWorkerStateReturnsDrainingWhenScaleInExitIsUnhealthy)
{
    SetUnhealthy();
    ASSERT_FALSE(IsHealthy());
    exitRequested_.store(true, std::memory_order_release);

    BthreadReadGuard noRecon;
    const Status rc = impl_->ValidateWorkerState(noRecon, K_META_MOVING_RETRY_TIMEOUT_MS);

    EXPECT_TRUE(client::IsWorkerDrainingForScaleIn(rc));
    DS_ASSERT_OK(SetHealthy());
}

TEST_F(WorkerOcServiceImplTest, RedirectChainFollowsEveryHopKeepingRedirectIntent)
{
    const HostPort leavingPeer("127.0.0.1", 18483);
    const HostPort finalPeer("127.0.0.1", 18484);
    TestDistributedTopology topology(localAddress_, leavingPeer);
    DS_ASSERT_OK(topology.InitStatus());
    auto api = std::make_shared<FakeWorkerMasterOCApi>(localAddress_);
    auto leavingApi = std::make_shared<FakeWorkerMasterOCApi>(leavingPeer);
    auto finalApi = std::make_shared<FakeWorkerMasterOCApi>(finalPeer);
    auto redirectTo = [](master::CreateMetaRspPb &rsp, const HostPort &target, uint64_t version) {
        auto *info = rsp.mutable_info();
        info->set_redirect_meta_address(target.ToString());
        info->set_topology_version(version);
    };
    api->SetCreateMetaHandler([&](master::CreateMetaReqPb &, master::CreateMetaRspPb &rsp) {
        redirectTo(rsp, leavingPeer, 2);
        return Status::OK();
    });
    leavingApi->SetCreateMetaHandler([&](master::CreateMetaReqPb &, master::CreateMetaRspPb &rsp) {
        redirectTo(rsp, finalPeer, 2);
        return Status::OK();
    });
    bool finalHopKeptRedirectIntent = false;
    finalApi->SetCreateMetaHandler([&](master::CreateMetaReqPb &req, master::CreateMetaRspPb &rsp) {
        finalHopKeptRedirectIntent = req.redirect();
        rsp.set_version(42);
        return Status::OK();
    });
    auto apiManager = std::make_shared<FakeWorkerMasterApiManager>(localAddress_, *topology.Route());
    apiManager->SetApi(api);
    apiManager->SetApi(leavingPeer, leavingApi);
    apiManager->SetApi(finalPeer, finalApi);
    auto param = MakeCrudParam(apiManager, topology.Route(), topology.EndpointPolicy());
    TestWorkerOcServiceCrudCommonApi common(param);
    ScopedRequestContext context;
    GetRequestContext()->reqTimeoutDuration.Init(5'000);

    master::CreateMetaReqPb req;
    req.set_redirect(true);
    master::CreateMetaRspPb rsp;
    std::shared_ptr<worker::WorkerMasterOCApi> apiPtr = api;
    std::function<Status(master::CreateMetaReqPb &, master::CreateMetaRspPb &)> fun =
        [&apiPtr](master::CreateMetaReqPb &request, master::CreateMetaRspPb &response) {
            return apiPtr->CreateMeta(request, response);
        };
    DS_ASSERT_OK(common.RedirectRetryWhenMetaMoving(req, rsp, apiPtr, fun));
    EXPECT_EQ(rsp.version(), 42U);
    EXPECT_TRUE(finalHopKeptRedirectIntent);
    EXPECT_EQ(api->CreateMetaCallCount(), 1);
    EXPECT_EQ(leavingApi->CreateMetaCallCount(), 1);
    EXPECT_EQ(finalApi->CreateMetaCallCount(), 1);
}

TEST_F(WorkerOcServiceImplTest, RedirectChainStopsAtHopBudgetWithoutReturningSuccess)
{
    const HostPort peerA("127.0.0.1", 18485);
    const HostPort peerB("127.0.0.1", 18486);
    TestDistributedTopology topology(localAddress_, peerA);
    DS_ASSERT_OK(topology.InitStatus());
    auto api = std::make_shared<FakeWorkerMasterOCApi>(localAddress_);
    auto apiA = std::make_shared<FakeWorkerMasterOCApi>(peerA);
    auto apiB = std::make_shared<FakeWorkerMasterOCApi>(peerB);
    auto redirectTo = [](master::CreateMetaRspPb &rsp, const HostPort &target) {
        auto *info = rsp.mutable_info();
        info->set_redirect_meta_address(target.ToString());
        info->set_topology_version(2);
    };
    api->SetCreateMetaHandler([&](master::CreateMetaReqPb &, master::CreateMetaRspPb &rsp) {
        redirectTo(rsp, peerA);
        return Status::OK();
    });
    apiA->SetCreateMetaHandler([&](master::CreateMetaReqPb &, master::CreateMetaRspPb &rsp) {
        redirectTo(rsp, peerB);
        return Status::OK();
    });
    apiB->SetCreateMetaHandler([&](master::CreateMetaReqPb &, master::CreateMetaRspPb &rsp) {
        redirectTo(rsp, peerA);
        return Status::OK();
    });
    auto apiManager = std::make_shared<FakeWorkerMasterApiManager>(localAddress_, *topology.Route());
    apiManager->SetApi(api);
    apiManager->SetApi(peerA, apiA);
    apiManager->SetApi(peerB, apiB);
    auto param = MakeCrudParam(apiManager, topology.Route(), topology.EndpointPolicy());
    TestWorkerOcServiceCrudCommonApi common(param);
    ScopedRequestContext context;
    GetRequestContext()->reqTimeoutDuration.Init(5'000);

    master::CreateMetaReqPb req;
    req.set_redirect(true);
    master::CreateMetaRspPb rsp;
    std::shared_ptr<worker::WorkerMasterOCApi> apiPtr = api;
    std::function<Status(master::CreateMetaReqPb &, master::CreateMetaRspPb &)> fun =
        [&apiPtr](master::CreateMetaReqPb &request, master::CreateMetaRspPb &response) {
            return apiPtr->CreateMeta(request, response);
        };
    const auto rc = common.RedirectRetryWhenMetaMoving(req, rsp, apiPtr, fun);
    EXPECT_EQ(rc.GetCode(), K_TRY_AGAIN) << rc.ToString();
    EXPECT_EQ(api->CreateMetaCallCount(), 1);
    EXPECT_EQ(apiA->CreateMetaCallCount(), 3);
    EXPECT_EQ(apiB->CreateMetaCallCount(), 2);
}

TEST_F(WorkerOcServiceImplTest, RedirectChainRevisitsStaleOwnerThenSettlesAfterViewRefresh)
{
    const HostPort peer("127.0.0.1", 18487);
    TestDistributedTopology topology(localAddress_, peer);
    DS_ASSERT_OK(topology.InitStatus());
    auto api = std::make_shared<FakeWorkerMasterOCApi>(localAddress_);
    auto peerApi = std::make_shared<FakeWorkerMasterOCApi>(peer);
    auto redirectTo = [](master::CreateMetaRspPb &rsp, const HostPort &target, uint64_t version) {
        auto *info = rsp.mutable_info();
        info->set_redirect_meta_address(target.ToString());
        info->set_topology_version(version);
    };
    api->SetCreateMetaHandler([&](master::CreateMetaReqPb &, master::CreateMetaRspPb &rsp) {
        redirectTo(rsp, peer, 2);
        return Status::OK();
    });
    int peerCalls = 0;
    peerApi->SetCreateMetaHandler([&](master::CreateMetaReqPb &req, master::CreateMetaRspPb &rsp) {
        ++peerCalls;
        EXPECT_TRUE(req.redirect());
        if (peerCalls == 1) {
            redirectTo(rsp, localAddress_, 1);
            return Status::OK();
        }
        rsp.set_version(7);
        return Status::OK();
    });
    auto apiManager = std::make_shared<FakeWorkerMasterApiManager>(localAddress_, *topology.Route());
    apiManager->SetApi(api);
    apiManager->SetApi(peer, peerApi);
    auto param = MakeCrudParam(apiManager, topology.Route(), topology.EndpointPolicy());
    TestWorkerOcServiceCrudCommonApi common(param);
    ScopedRequestContext context;
    GetRequestContext()->reqTimeoutDuration.Init(5'000);

    master::CreateMetaReqPb req;
    req.set_redirect(true);
    master::CreateMetaRspPb rsp;
    std::shared_ptr<worker::WorkerMasterOCApi> apiPtr = api;
    std::function<Status(master::CreateMetaReqPb &, master::CreateMetaRspPb &)> fun =
        [&apiPtr](master::CreateMetaReqPb &request, master::CreateMetaRspPb &response) {
            return apiPtr->CreateMeta(request, response);
        };
    DS_ASSERT_OK(common.RedirectRetryWhenMetaMoving(req, rsp, apiPtr, fun));
    EXPECT_EQ(rsp.version(), 7U);
    EXPECT_EQ(peerCalls, 2);
    EXPECT_EQ(api->CreateMetaCallCount(), 2);
}
}  // namespace ut
}  // namespace datasystem
