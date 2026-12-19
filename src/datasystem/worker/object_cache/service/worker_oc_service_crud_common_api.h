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
 * Description: Defines the worker service common CRUD function.
 */
#ifndef DATASYSTEM_OBJECT_CACHE_WORKER_SERVICE_CRUD_COMMON_API_H
#define DATASYSTEM_OBJECT_CACHE_WORKER_SERVICE_CRUD_COMMON_API_H

// brpc/controller.h pulls brpc/versioned_ref_with_id.h, which uses
// CHECK_EQ(...) << "...". That CHECK_EQ must be butil's (supports <<), not
// ours (log.h, pulled below via request_context.h -> time_cost.h, redefines
// CHECK_EQ as a do{}while(0) that breaks the <<). So this brpc header must be
// parsed before any datasystem header that pulls log.h. Keep it first.
#include <brpc/controller.h>

#include <atomic>
#include <cstddef>
#include <algorithm>
#include <future>
#include <optional>
#include <string>
#include <unordered_map>
#include <vector>

#include <tbb/concurrent_hash_map.h>

#include "datasystem/common/string_intern/string_ref.h"
#include "datasystem/utils/status.h"

#include "datasystem/common/l2cache/persistence_api.h"
#include "datasystem/common/l2cache/l2_storage.h"
#include "datasystem/common/object_cache/peer_ub_admission.h"
#include "datasystem/common/util/request_context.h"
#include "datasystem/common/util/thread_pool.h"

#include "datasystem/worker/object_cache/async_send_manager.h"
#include "datasystem/worker/object_cache/device/worker_device_oc_manager.h"
#include "datasystem/worker/object_cache/kv_event/kv_event_publisher.h"
#include "datasystem/worker/object_cache/object_endpoint_policy.h"
#include "datasystem/worker/object_cache/object_kv.h"
#include "datasystem/worker/object_cache/worker_master_oc_api.h"
#include "datasystem/worker/object_cache/worker_oc_eviction_manager.h"
#include "datasystem/worker/object_cache/worker_request_manager.h"

namespace datasystem {
namespace object_cache {
inline constexpr char kKvEventMediumCpu[] = "cpu";
inline constexpr char kKvEventMediumDisk[] = "disk";

class AsyncPersistenceDelManager {
public:

    /**
     * @brief AsyncPersistenceDelManager.
     * @param[in] pool oldVerDelAsyncPool.
     * @param[in] persistenceApi persistenceApi.
     */
    AsyncPersistenceDelManager(std::shared_ptr<ThreadPool> oldVerDelAsyncPool,
                               std::shared_ptr<PersistenceApi> persistenceApi);

    ~AsyncPersistenceDelManager();

    /**
     * @brief Stop background old-version deletion task.
     */
    void Stop();

    /**
     * @brief Add need to del key with version
     */
    void Add(const std::string &objId, uint64_t version);

    /**
     * @brief Process del persistence old version obj.
     */
    void ProcessDelPersistenceOldVerSion();

private:
    std::shared_ptr<PersistenceApi> persistenceApi_{ nullptr };
    // protect persistenceDelList_
    std::mutex mutex_;
    std::unordered_map<std::string, uint64_t> persistenceDelMap_;
    std::future<void> workerFuture_;
    std::atomic<bool> exit_{ false };
};

struct WorkerOcServiceCrudParam {
    std::shared_ptr<worker::WorkerMasterApiManagerBase<worker::WorkerMasterOCApi>> workerMasterApiManager;
    WorkerRequestManager &workerRequestManager;
    std::shared_ptr<SharedMemoryRefTable> memoryRefTable;
    std::shared_ptr<ObjectTable> objectTable;
    std::shared_ptr<WorkerOcEvictionManager> evictionManager;
    std::shared_ptr<WorkerDeviceOcManager> workerDevOcManager;
    std::shared_ptr<AsyncPersistenceDelManager> asyncPersistenceDelManager;
    std::shared_ptr<AsyncSendManager> asyncSendManager;
    std::shared_ptr<KvEventPublisher> kvEventPublisher{ nullptr };
    size_t metadataSize;
    std::shared_ptr<PersistenceApi> persistenceApi;
    const worker::MetadataRouteResolver *metadataRouteResolver;
    const ObjectEndpointPolicy *endpointPolicy;
    const std::atomic<bool> *exitRequested;
    PeerUbAdmission *ubAdmission{ nullptr };
    std::function<void(const HostPort &, const std::string &, const Status &)> metadataRpcObserver{};
    std::function<std::string(const HostPort &)> metadataRpcMemberIdResolver{};
    bool allowDirectoryLag;
    std::function<bool(const HostPort &)> metadataRpcFailureReported{};
};

class WorkerOcServiceCrudCommonApi {
public:

    // This table is a short-lived concurrent set. The interned UUID carries a precomputed hash, and
    // the accessor is released before shared-memory allocation to keep the hot critical section small.
    using TbbCreatingAllocationTable = tbb::concurrent_hash_map<ShmKey, std::nullptr_t>;

    /**
     * @brief Construct WorkerOcServiceCrudCommonApi.
     * @param[in] initParam The parameter used to init WorkerOcServiceCrudCommonApi.
     */
    WorkerOcServiceCrudCommonApi(WorkerOcServiceCrudParam &initParam);

    /**
     * @brief Save the binary object payload data to cloud storage.
     * @param[in] objectKV The object to be saved to cloud storage and its corresponding objectKey.
     * @return Status of the call.
     */
    Status SaveBinaryObjectToPersistence(ObjectKV &objectKV);

    /**
     * @brief Retry while metadata is moving, then split and follow multiple metadata redirects.
     * @param[in] req Request to master.
     * @param[out] rsp Aggregated response from all target masters.
     * @param[in] workerMasterApi Initial worker master API.
     * @param[in] fun Function that sends the request through the specified worker master API.
     * @return Status of the call.
     */
    Status RedirectRetryForMultiCopyMeta(
        master::CreateMultiCopyMetaReqPb &req, master::CreateMultiCopyMetaRspPb &rsp,
        const std::shared_ptr<worker::WorkerMasterOCApi> &workerMasterApi,
        const std::function<Status(const std::shared_ptr<worker::WorkerMasterOCApi> &,
                                   master::CreateMultiCopyMetaReqPb &, master::CreateMultiCopyMetaRspPb &)> &fun);

    /**
     * @brief Retry and redirect
     * @tparam Req Request to master
     * @tparam Rsp Response of master
     * @param req Request of redirect
     * @param rsp Response of redirect
     * @param workerMasterApi worker master api
     * @param fun Create update or copy meta to master.
     * @return
     */
    template <typename Req, typename Rsp>
    Status RedirectRetryWhenMetaMoving(Req &req, Rsp &rsp, std::shared_ptr<worker::WorkerMasterOCApi> &workerMasterApi,
                                       std::function<Status(Req &, Rsp &)> fun)
    {
        CHECK_FAIL_RETURN_STATUS(fun != nullptr, K_RUNTIME_ERROR, "function is nullptr");
        static const int64_t initSleepTimeMs = 1;
        static const int64_t maxSleepTimeMs = 128;
        static constexpr size_t maxRedirectHops = 5;
        int64_t sleepTimeMs = initSleepTimeMs;
        size_t redirectHops = 0;
        while (true) {
            CHECK_FAIL_RETURN_STATUS(
                GetRequestContext()->reqTimeoutDuration.CalcRealRemainingTime() > 0,
                K_RPC_DEADLINE_EXCEEDED, "Rpc timeout");
            auto observation = BeginMetadataRpcObservation(workerMasterApi);
            auto status = fun(req, rsp);
            ObserveMetadataRpc(observation, status);
            RETURN_IF_NOT_OK(status);
            if (!rsp.meta_is_moving()) {
                if (rsp.info().redirect_meta_address().empty()) {
                    return Status::OK();
                }
                HostPort newMetaAddr;
                RETURN_IF_NOT_OK(newMetaAddr.ParseString(rsp.info().redirect_meta_address()));
                CHECK_FAIL_RETURN_STATUS(++redirectHops <= maxRedirectHops, K_TRY_AGAIN,
                                         "metadata redirect hop budget exhausted");
                LOG(INFO) << "meta has been migrated to the new master: " << newMetaAddr.ToString()
                          << ", redirect hop: " << redirectHops;
                workerMasterApi = workerMasterApiManager_->GetWorkerMasterApi(newMetaAddr);
                CHECK_FAIL_RETURN_STATUS(workerMasterApi != nullptr, K_RUNTIME_ERROR,
                                         "hash master get failed, RedirectRetryWhenMetaMoving failed");
                // Keep redirect=true so the next hop re-evaluates with its own topology view: a stale
                // responder falls back to the committed owner, and the fresher owner directs it forward.
                rsp.Clear();
                continue;
            }
            rsp.Clear();
            int64_t remainingTimeMs = GetRequestContext()->reqTimeoutDuration.CalcRealRemainingTime();
            CHECK_FAIL_RETURN_STATUS(remainingTimeMs > 0, K_RPC_DEADLINE_EXCEEDED, "Rpc timeout");
            sleepTimeMs = std::min(sleepTimeMs, remainingTimeMs);
            SleepForMetaMovingRetry(sleepTimeMs);
            sleepTimeMs = std::min(sleepTimeMs * 2, maxSleepTimeMs);
        }
    }

    /**
     * #brief Retry when meta is moving
     * @param Rsp Response of redirect
     * @param Req Request of redirect
     * @param rsp Response of redirect
     * @param fun Query or delete request to master
     * @return
     */
    template <typename Req, typename Rsp>
    static Status RedirectRetryWhenMetasMoving(Req &req, Rsp &rsp, std::function<Status(Req &, Rsp &)> func)
    {
        static const int64_t initSleepTimeMs = 1;
        static const int64_t maxSleepTimeMs = 128;
        int64_t sleepTimeMs = initSleepTimeMs;
        while (true) {
            CHECK_FAIL_RETURN_STATUS(
                GetRequestContext()->reqTimeoutDuration.CalcRealRemainingTime() > 0,
                K_RPC_DEADLINE_EXCEEDED, "Rpc timeout");
            RETURN_IF_NOT_OK(func(req, rsp));
            RETURN_OK_IF_TRUE(!rsp.meta_is_moving());
            rsp.Clear();
            int64_t remainingTimeMs = GetRequestContext()->reqTimeoutDuration.CalcRealRemainingTime();
            CHECK_FAIL_RETURN_STATUS(remainingTimeMs > 0, K_RPC_DEADLINE_EXCEEDED, "Rpc timeout");
            sleepTimeMs = std::min(sleepTimeMs, remainingTimeMs);
            SleepForMetaMovingRetry(sleepTimeMs);
            sleepTimeMs = std::min(sleepTimeMs * 2, maxSleepTimeMs);
        }
    }

    /**
     * #brief Retry when meta is moving
     * @param Rsp Response of redirect
     * @param Req Request of redirect
     * @param rsp Response of redirect
     * @param fun Query or delete request to master
     * @return
     */
    template <typename Req, typename Rsp, typename RpcMessage>
    Status RedirectRetryWhenMetasMoving(Req &req, Rsp &rsp, RpcMessage &payload,
                                        std::function<Status(Req &, Rsp &, RpcMessage &payload)> func)
    {
        static const int64_t initSleepTimeMs = 1;
        static const int64_t maxSleepTimeMs = 128;
        int64_t sleepTimeMs = initSleepTimeMs;
        while (true) {
            CHECK_FAIL_RETURN_STATUS(
                GetRequestContext()->reqTimeoutDuration.CalcRealRemainingTime() > 0,
                K_RPC_DEADLINE_EXCEEDED, "Rpc timeout");
            RETURN_IF_NOT_OK(func(req, rsp, payload));
            RETURN_OK_IF_TRUE(!rsp.meta_is_moving());
            rsp.Clear();
            int64_t remainingTimeMs = GetRequestContext()->reqTimeoutDuration.CalcRealRemainingTime();
            CHECK_FAIL_RETURN_STATUS(remainingTimeMs > 0, K_RPC_DEADLINE_EXCEEDED, "Rpc timeout");
            sleepTimeMs = std::min(sleepTimeMs, remainingTimeMs);
            SleepForMetaMovingRetry(sleepTimeMs);
            sleepTimeMs = std::min(sleepTimeMs * 2, maxSleepTimeMs);
        }
    }

    /**
     * @brief Attach shmUnit to object entry.
     * @param[in] clientId The client id.
     * @param[in] objectKey The object key.
     * @param[in] shmUnitId The shm unit id.
     * @param[in] dataSize The size of data.
     * @param[out] entry The object entry.
     * @return OK if attach success.
     */
    Status AttachShmUnitToObject(const ClientKey &clientId, const std::string &objectKey, const ShmKey &shmUnitId,
                                 uint64_t dataSize, SafeObjType &entry);

    /**
     * @brief Update the request if object is getting success.
     * @param[in] objectKV The key-value of the object.
     * @return OK if update success.
     */
    Status UpdateRequestForSuccess(ReadObjectKV &objectKV, const std::shared_ptr<GetRequest> &request = nullptr);

    /**
     * @brief CheckShmUnitByTenantId
     * @param tenantId request tenantId
     * @param clientId clientId
     * @param shmUnitIds shmUnitIds
     * @return Status
     */
    static Status CheckShmUnitByTenantId(const std::string &tenantId, const ClientKey &clientId,
                                         std::vector<ShmKey> &shmUnitIds,
                                         std::shared_ptr<SharedMemoryRefTable> memoryRefTable);

    /**
     * @brief Delete spilled object from disk.
     * @param[in/out] objectKV The object entry and its corresponding objectKey.
     * @return Status of the call.
     */
    static Status DeleteObjectFromDisk(ObjectKV &objectKV);

    /**
     * @brief Indicates whether the client allows shared memory.
     * @param[in] objectKV The key-value of the object.
     * @return true if client enable share memory.
     */
    static bool ClientShmEnabled(const ClientKey &clientId);

    /**
     * @brief Indicates whether the client allows shared memory.
     * @param[in] supportType The key-value of the object.
     * @param[in] writeMode The key-value of the object.
     * @return true if client enable share memory.
     */
    static Status CheckIfL2CacheNeededAndWritable(const L2StorageType &supportType, WriteMode writeMode);

    /**
     * @brief Indicates whether the worker allows transfer payload by shared memory for specific data size.
     * @param[in] size The data size.
     * @return true if allow transfer payload by share memory.
     */
    static bool CanTransferByShm(uint64_t size);

    /**
     * @brief Indicates whether the worker allows shm transfer.
     * @return true if allow allows shm transfer.
     */
    static bool ShmEnable();

    /**
     * @brief Get the metadata size for specific data size.
     * @return The metadata size
     */
    size_t GetMetadataSize() const;

    /**
     * @brief Clear object.
     * @param[in] objectKV The object to clear and its corresponding objectKey.
     * @return Status of the call.
     */
    Status ClearObject(ObjectKV &objectKV);

    /**
     * @brief Unlock a batch of objects.
     * @param[in] lockedEntries Locked entries that need to unlock.
     */
    void BatchUnlock(const std::map<std::string, std::shared_ptr<SafeObjType>> &lockedEntries);

    /**
     * @brief Lock a batch of objects, may insert new fake objects into ObjectTable.
     * @param[in] objectKeys The object key list.
     * @param[out] lockedEntries Locked entries map.
     * @param[out] successIds Lock success object key list.
     * @param[out] failedIds Lock failed object key list.
     * @return Last error.
     */
    Status BatchLockWithInsert(const std::vector<std::string> &objectKeys,
                               std::map<std::string, std::shared_ptr<SafeObjType>> &lockedEntries,
                               std::vector<std::string> &successIds, std::vector<std::string> &failedIds);

    /**
     * @brief Remove meta location
     * @param objectKeysRemoveList The obj keys too remove
     * @param workerMasterApi Worker master api
     * @param removeCause Remove cause
     * @param version Obj version
     * @param needRedirct If need redirect or not on master
     * @param localAddress the local address
     * @param batchKeyVersions the map for the key and version
     * @param response Response of the call
     * @param topologyOperationId Fenced topology operation id, or empty for ordinary traffic.
     * @return Status
     */
    Status RemoveMeta(const std::list<std::string> &objectKeysRemoveList,
                      const std::shared_ptr<worker::WorkerMasterOCApi> &workerMasterApi,
                      const master::RemoveMetaReqPb::Cause removeCause, const uint64_t version, bool needRedirct,
                      const std::string &localAddress,
                      const std::unordered_map<std::string, uint64_t> &batchKeyVersions,
                      master::RemoveMetaRspPb &response, const std::string &topologyOperationId);

    /**
     * @brief Remove metadata redirect master
     * @param rsp Response info of redirect master
     * @param removeCause RemoveCause
     * @param localAddress the local address
     * @param batchKeyVersions the map for the key and version
     * @param failedIds Remove meta failed ids
     * @param needMigrateIds Need migrateIds.
     * @param needWaitIds Need waited Ids
     * @param needMigrateL2CacheIds Need migrate L2 cache ids.
     * @param topologyOperationId Fenced topology operation id, or empty for ordinary traffic.
     * @return Status of the call
     */
    Status RemoveMetadataFromRedirectMaster(
        master::RemoveMetaRspPb &rsp, const master::RemoveMetaReqPb::Cause removeCause, const std::string &localAddress,
        const std::unordered_map<std::string, uint64_t> &batchKeyVersions, std::vector<std::string> &failedIds,
        std::vector<std::string> &needMigrateIds, std::vector<std::string> &needWaitIds,
        std::vector<std::string> &needMigrateL2CacheIds, const std::string &topologyOperationId);

    /**
     * @brief
     * @param[in] objectKeys objects to remove meta location.
     * @param[in] workerMasterApi the worker master api.
     * @param[in] removeCase Remove meta case
     * @param[in] localAddress the local address
     * @param[in] batchKeyVersions the map for the key and version
     * @param[out] failedIds Failed Ids.
     * @param[out] needMigrateIds need to migrate ids.
     * @param[out] needWaitIds Need wait ids.
     * @param[out] needMigrateL2CacheIds Need migrate L2 cache ids.
     * @param[in] topologyOperationId Fenced topology operation id, or empty for ordinary traffic.
     */
    void BatchRemoveMeta(const std::vector<std::string> &objectKeys,
                         const std::shared_ptr<worker::WorkerMasterOCApi> &workerMasterApi,
                         const master::RemoveMetaReqPb::Cause removeCause, const std::string &localAddress,
                         const std::unordered_map<std::string, uint64_t> &batchKeyVersions,
                         std::vector<std::string> &failedIds, std::vector<std::string> &needMigrateIds,
                         std::vector<std::string> &needWaitIds, std::vector<std::string> &needMigrateL2CacheIds,
                         const std::string &topologyOperationId);

    /**
     * @brief GroupAndRemoveMeta
     * @param[in] objKeys ObjKeys need to remove meta
     * @param[in] removeCase Remove meta case
     * @param[in] localAddress the local address
     * @param[in] batchKeyVersions the map for the key and version
     * @param[out] failedIds Failed Ids.
     * @param[out] needMigrateIds need to migrate ids.
     * @param[out] needWaitIds Need wait ids.
     * @param[out] needMigrateL2CacheIds Need migrate L2 cache ids.
     * @param[in] topologyOperationId Fenced topology operation id, or empty for ordinary traffic.
     */
    void GroupAndRemoveMeta(const std::vector<std::string> &objKeys, const master::RemoveMetaReqPb::Cause &removeCase,
                            const std::string &localAddress,
                            const std::unordered_map<std::string, uint64_t> &objKeyVersions,
                            std::vector<std::string> &failedIds, std::vector<std::string> &needMigrateIds,
                            std::vector<std::string> &needWaitIds, std::vector<std::string> &needMigrateL2CacheIds,
                            const std::string &topologyOperationId = "");

protected:
    // Claim a creation ID across ordinary and Append reservations on this Worker.
    Status ReserveAllocationId(TbbCreatingAllocationTable &creating, const std::string &allocationId, ShmKey &shmId);

    // Append supplies the transport chosen at admission. Ordinary Create uses the registered SHM capability.
    static Status FillCreateResponse(const HostPort &localAddress, const ClientKey &clientId,
                                     const std::shared_ptr<ShmUnit> &shmUnit, size_t metadataSize, CreateRspPb &resp,
                                     std::optional<bool> useShm = std::nullopt);

    /**
     * #brief Check if CheckIfNeedRetry
     * @param rsp Response of redirect
     * @return Need retry or not.
     */
    template <typename Rsp>
    static bool MetaMovingDone(Rsp &rsp)
    {
        if (!rsp.meta_is_moving()) {
            return true;
        }
        static const int sleepTimeMs = 200;
        rsp.Clear();
        SleepForMetaMovingRetry(sleepTimeMs);
        return false;
    }

    static void SleepForMetaMovingRetry(int64_t sleepTimeMs);

    /**
     * @brief Capture the observation context for a metadata RPC before it is sent.
     *
     * The member id is bound at initiation so a completed outcome can be validated against the
     * member that currently owns the address.
     */
    struct MetadataRpcObservation {
        HostPort target;
        std::string memberId;
    };

    MetadataRpcObservation BeginMetadataRpcObservation(const HostPort &target) const;
    MetadataRpcObservation BeginMetadataRpcObservation(
        const std::shared_ptr<worker::WorkerMasterOCApi> &workerMasterApi) const;

    void ObserveMetadataRpc(const MetadataRpcObservation &observation, const Status &status) const;

    bool IsMetadataRpcFailureReported(const std::shared_ptr<worker::WorkerMasterOCApi> &workerMasterApi) const;

    Status TranslateMetadataOwnerRpcFailure(const std::shared_ptr<worker::WorkerMasterOCApi> &workerMasterApi,
                                            const Status &status, bool rpcDispatched) const;

    Status TranslateQualifiedMetadataDeadline(const std::shared_ptr<worker::WorkerMasterOCApi> &workerMasterApi,
                                              const Status &status, bool rpcDispatched) const;

    static Status ValidateRollbackUnackResponse(master::RemoveMetaReqPb::Cause removeCause,
                                                const master::RemoveMetaRspPb &response);

    static Status ValidateRollbackUnackRpcResult(master::RemoveMetaReqPb::Cause removeCause,
                                                 const Status &rpcStatus,
                                                 const master::RemoveMetaRspPb &response);

    static bool IsRollbackUnackCompatibilityStatus(master::RemoveMetaReqPb::Cause removeCause,
                                                   const Status &status);

    static void LogUnsupportedRollbackUnack(size_t objectCount);

private:
    void MergeRedirectRemoveMetaResult(
        const Status &result, const std::list<std::string> &redirectIds,
        const master::RemoveMetaRspPb &redirectResponse, master::RemoveMetaReqPb::Cause removeCause,
        const std::string &topologyOperationId, std::vector<std::string> &failedIds,
        std::vector<std::string> &needMigrateIds, std::vector<std::string> &needWaitIds,
        std::vector<std::string> &needMigrateL2CacheIds);

    /**
     * @brief Partition a multi-copy metadata request into local and redirected sub-requests.
     * @param[in] request Original multi-copy metadata request.
     * @param[in] redirectResponse Response containing redirect groups.
     * @param[out] localRequest Sub-request retained for the initial master.
     * @param[out] redirectRequests Sub-requests grouped by redirected master address.
     * @return Status of the call.
     */
    static Status PartitionMultiCopyMetaRequest(
        const master::CreateMultiCopyMetaReqPb &request, const master::CreateMultiCopyMetaRspPb &redirectResponse,
        master::CreateMultiCopyMetaReqPb &localRequest,
        std::unordered_map<HostPort, master::CreateMultiCopyMetaReqPb> &redirectRequests);

    /**
     * @brief Merge one remove-metadata result and process any redirected metadata.
     * @param[in] result Remove-metadata RPC status.
     * @param[in] objectKeysRemoveList Object keys in this batch.
     * @param[in,out] response Remove-metadata response.
     * @param[in] removeCause Remove-metadata cause.
     * @param[in] localAddress Local Worker address.
     * @param[in] batchKeyVersions Object key versions in this batch.
     * @param[out] failedIds Failed object keys.
     * @param[out] needMigrateIds Object keys requiring data migration.
     * @param[out] needWaitIds Object keys requiring a wait.
     * @param[out] needMigrateL2CacheIds Object keys requiring L2 cache migration.
     * @param[in] topologyOperationId Fenced topology operation id, or empty for ordinary traffic.
     */
    void HandleRemoveMetaResponse(
        const Status &result, const std::list<std::string> &objectKeysRemoveList,
        master::RemoveMetaRspPb &response, const master::RemoveMetaReqPb::Cause removeCause,
        const std::string &localAddress, const std::unordered_map<std::string, uint64_t> &batchKeyVersions,
        std::vector<std::string> &failedIds, std::vector<std::string> &needMigrateIds,
        std::vector<std::string> &needWaitIds, std::vector<std::string> &needMigrateL2CacheIds,
        const std::string &topologyOperationId);

protected:

    std::shared_ptr<worker::WorkerMasterApiManagerBase<worker::WorkerMasterOCApi>> workerMasterApiManager_{ nullptr };

    WorkerRequestManager &workerRequestManager_;

    std::shared_ptr<PersistenceApi> persistenceApi_{ nullptr };

    std::shared_ptr<SharedMemoryRefTable> memoryRefTable_{ nullptr };

    std::shared_ptr<ObjectTable> objectTable_{ nullptr };

    std::shared_ptr<WorkerOcEvictionManager> evictionManager_{ nullptr };

    std::shared_ptr<WorkerDeviceOcManager> workerDevOcManager_{ nullptr };

    std::shared_ptr<AsyncSendManager> asyncSendManager_{ nullptr };

    std::shared_ptr<KvEventPublisher> kvEventPublisher_{ nullptr };

    size_t metadataSize_{ 0 };

    L2StorageType supportL2Storage_;
    const worker::MetadataRouteResolver *metadataRouteResolver_{ nullptr };
    const ObjectEndpointPolicy *endpointPolicy_{ nullptr };
    const std::atomic<bool> *exitRequested_{ nullptr };
    std::function<void(const HostPort &, const std::string &, const Status &)> metadataRpcObserver_;
    std::function<std::string(const HostPort &)> metadataRpcMemberIdResolver_;
    const bool allowDirectoryLag_{ false };
    std::function<bool(const HostPort &)> metadataRpcFailureReported_;

    std::shared_ptr<AsyncPersistenceDelManager> asyncPersistenceDelManager_{ nullptr };
};

}  // namespace object_cache
}  // namespace datasystem
#endif  // DATASYSTEM_OBJECT_CACHE_WORKER_SERVICE_CRUD_COMMON_API_H
