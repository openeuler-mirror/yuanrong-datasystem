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
 * Description: Defines the worker service Get process.
 */
#ifndef DATASYSTEM_OBJECT_CACHE_WORKER_SERVICE_GET_IMPL_H
#define DATASYSTEM_OBJECT_CACHE_WORKER_SERVICE_GET_IMPL_H

#include <bthread/condition_variable.h>
#include <bthread/mutex.h>
#include <butil/containers/linked_list.h>
#include <cstdint>
#include <list>
#include <memory>
#include <optional>
#include <shared_mutex>
#include <unordered_map>
#include <unordered_set>
#include <vector>

#include "datasystem/common/object_cache/object_base.h"
#include "datasystem/common/object_cache/peer_ub_admission.h"
#include "datasystem/common/object_cache/ub_health_summary_codec.h"
#include "datasystem/utils/status.h"
#include "datasystem/worker/authenticate.h"
#include "datasystem/common/rpc/rpc_message.h"
#include "datasystem/protos/object_posix.pb.h"
#include "datasystem/protos/object_posix.service.rpc.pb.h"
#include "datasystem/protos/worker_object.pb.h"
#include "datasystem/worker/object_cache/cache_hit_info.h"
#include "datasystem/worker/object_cache/async_update_location_manager.h"
#include "datasystem/worker/object_cache/limiter/data_limiter.h"
#include "datasystem/worker/object_cache/object_kv.h"
#include "datasystem/worker/object_cache/service/worker_oc_service_append_impl.h"
#include "datasystem/worker/object_cache/service/worker_oc_service_crud_common_api.h"
#include "datasystem/worker/object_cache/worker_request_manager.h"
#include "datasystem/worker/object_cache/worker_worker_transport_api.h"

#include "datasystem/cluster/model/topology_snapshot.h"

namespace datasystem {
class PerfPoint;
class TimeoutDuration;

namespace object_cache {

using QueryMetaMap = std::unordered_map<std::string, master::QueryMetaInfoPb>;

class WorkerOcServiceGetImpl : public WorkerOcServiceCrudCommonApi,
                               public std::enable_shared_from_this<WorkerOcServiceGetImpl> {
public:
    WorkerOcServiceGetImpl(WorkerOcServiceCrudParam &initParam, std::shared_ptr<ThreadPool> memCpyThreadPool,
                           std::shared_ptr<ThreadPool> threadPool,
                           std::shared_ptr<const worker::RequestAuthenticator> requestAuthenticator,
                           HostPort localAddress, std::shared_ptr<MigrateDataRateController> rateController,
                           std::shared_ptr<PeerUbAdmission> ubAdmission = nullptr);

    ~WorkerOcServiceGetImpl();

    void SetAppendService(WorkerOcServiceAppendImpl &service)
    {
        appendService_ = &service;
    }

    /**
     * @brief Deal with the request for object data from client.
     * @param[in] serverApi The WriterReader in server side which holds unary rpc socket.
     * @return Status of the call.
     */
    Status Get(std::shared_ptr<ServerUnaryWriterReader<GetRspPb, GetReqPb>> &serverApi);

    void SetUbHealthSummaryProvider(UbHealthSummaryProvider provider)
    {
        std::atomic_store(&ubHealthSummaryProvider_,
                          provider ? std::make_shared<const UbHealthSummaryProvider>(std::move(provider)) : nullptr);
    }

    void SetRemoteUbHealthSummaryObserver(UbHealthSummaryApplyHook summaryObserver)
    {
        std::atomic_store(&remoteUbHealthSummaryObserver_,
                          summaryObserver ? std::make_shared<const UbHealthSummaryApplyHook>(std::move(summaryObserver))
                                          : nullptr);
    }

    /**
     * @brief Acquire a local read snapshot, resolving a staged Append against the directory if needed.
     * @param[in] objectKey Object key to look up.
     * @param[out] params Resident object snapshot, or null when the object is not locally readable.
     * @param[in] allowAppend Whether to read a local Append snapshot.
     * @return K_OK on hit or miss; the error code otherwise.
     */
    Status TryAcquireLocalObject(const std::string &objectKey, std::unique_ptr<GetObjEntryParams> &params,
                                 bool allowAppend = true);

    /**
     * @brief Query metadata-only object locations and resolve Master redirects internally.
     * @param[in] objectKeys Object keys to query.
     * @param[out] locations Locations keyed by object key; missing keys are absent.
     * @return K_OK on success; the original metadata error otherwise.
     */
    Status QueryObjectLocations(const std::vector<std::string> &objectKeys,
                                std::unordered_map<std::string, QueryAndGetLocationInfoPb> &locations);

    /**
     * @brief Process get request for these objects not exist in local, query object meta from master, then get
     * object data from remote.
     * @param[in] objectsNeedGetRemote read key info, contain offset, size, objKey.
     * @param[in] objectKeys These objects not exist in local.
     * @param[in] subTimeout The get request timeout for subscribe.
     * @param[out] failedIds The failed object key list.
     * @param[out] needRetryIds Need retry get id list.
     * @param[out] failedKeyVersions QueryMeta versions for failed remote gets.
     * @param[in] request Get request instance.
     * @return Status of the call.
     */
    Status ProcessObjectsNotExistInLocal(const std::set<ReadKey> &objectsNeedGetRemote, int64_t subTimeout,
                                         std::unordered_set<std::string> &failedIds, std::set<ReadKey> &needRetryIds,
                                         std::unordered_map<std::string, uint64_t> &failedKeyVersions,
                                         const std::shared_ptr<GetRequest> &request = nullptr);

    /**
     * @brief Delete exact QueryMeta versions for the final failed remote gets.
     * @param[in] cleanupIds Object keys selected for metadata cleanup after retries.
     * @param[in] failedKeyVersions QueryMeta versions observed on failed attempts.
     */
    void DeleteFailedRemoteGetMetas(const std::unordered_set<std::string> &cleanupIds,
                                    const std::unordered_map<std::string, uint64_t> &failedKeyVersions);

    /**
     * @brief Get object data from remote cache (remote worker or redis) based on object meta.
     * @param[in] readKey read key info, contain offset, size, objKey.
     * @param[in] queryMeta The object meta info contains remote address and data size.
     * @param[in] payloads  Get payloads that contains object data.
     * @return Status of the call.
     */
    Status GetObjectFromAnywhere(const ReadKey &readKey, const master::QueryMetaInfoPb &queryMeta,
                                 std::vector<RpcMessage> &payloads);

    /**
     * @brief Get data from L2Cache for primary copy.
     * @param[in] objectKey Object key.
     * @param[in] version Expected object version.
     * @param[in] safeEntry The safe object entry.
     * @return Status of the call.
     */
    Status GetDataFromL2CacheForPrimaryCopy(const std::string &objectKey, uint64_t version,
                                            std::shared_ptr<SafeObjType> &safeEntry);

    /**
     * @brief Set Query info.
     * @param req The request info to master
     * @param objectKeys The key of objects.
     * @param masterAddr master address
     * @param redirect if need redirect
     */
    void SetQueryMetaInfo(master::QueryMetaReqPb &req, const std::vector<std::string> &objectKeys,
                          const std::string &masterAddr, bool redirect, bool skipAddLocation);

    /**
     * @brief Check and set status K_WORKER_PULL_OBJECT_NOT_FOUND to retry.
     * @param[in] meta object meta
     * @param[in] address object location addr
     * @param[in] entry entry of object
     * @param[in] checkConnectStatus worker is connect status
     * @param[in] status status after call.
     */
    void CheckAndReturnPullNotFoundForRetry(const ObjectMetaPb &meta, const std::string &address, SafeObjType &entry,
                                            Status &checkConnectStatus, Status &status);

    /**
     * @brief Get meta info of the input objects
     * @param[in] req The rpc req protobuf.
     * @param[out] resp The rpc rsp protobuf.
     * @return K_OK on success; the error code otherwise.
     */
    Status GetObjMetaInfo(const GetObjMetaInfoReqPb &req, GetObjMetaInfoRspPb &resp);

    /**
     * @brief Get meta info of the input objects
     * @param[in] req The rpc req protobuf.
     * @param[out] rsp The rpc rsp protobuf.
     * @return K_OK on success; the error code otherwise.
     */
    Status QuerySize(const QuerySizeReqPb &req, QuerySizeRspPb &rsp);

    /**
     * @brief Check whether the keys exist in the data system.
     * @param[in] req The exist request protobuf.
     * @param[in] rsp The exist response protobuf.
     * @return K_OK on success; the error code otherwise.
     */
    Status Exist(const ExistReqPb &req, ExistRspPb &rsp);

    /**
     * @brief Get device meta info of the keys.
     * @param[in] req The exist request protobuf.
     * @param[in] rsp The exist response protobuf.
     * @return K_OK on success; the error code otherwise.
     */
    Status GetMetaInfo(const GetMetaInfoReqPb &req, GetMetaInfoRspPb &rsp);

    /**
     * @brief Get the hit info statistic data.
     * @return The data string.
     */
    std::string GetHitInfo();

    /**
     * @brief Init the async update location manager.
     */
    Status Init()
    {
        asyncUpdateLocationManager_ = std::make_unique<AsyncUpdateLocationManager>();
        return asyncUpdateLocationManager_->Init(
            [this](UpdateLocationTask &&task) { return this->AsyncUpdateLocationFunc(std::move(task)); });
    };

    /**
     * @brief Used In AsyncUpdateLocationManager to update location async.
     * @param[in] task The async UpdateLocationTask.
     */
    void AsyncUpdateLocationFunc(UpdateLocationTask &&task);

    /**
     * @brief Migrate data by triggering remote get during voluntary scale down.
     * @param[in] req rpc request.
     * @param[in] queryMetas Query meta result from master.
     * @param[out] rsp rpc response.
     * @return Status of the call.
     */
    Status NotifyRemoteGet(const NotifyRemoteGetReqPb &req, QueryMetaMap queryMetas, NotifyRemoteGetRspPb &rsp);

    struct LockedEntity {
        std::shared_ptr<SafeObjType> safeObj;
        bool insert;
    };

    static constexpr int MIGRATION_GET_BATCH_SIZE = 32;
    using StagedReads = std::vector<std::pair<ReadKey, LockedEntity>>;
    Status PullAppendBatch(const std::string &source, StagedReads &staged,
                           std::unordered_set<std::string> &failed, NotifyRemoteGetRspPb &notify, bool &oom);

    /**
     * @brief Exchange worker transport metadata and run the dedicated one-byte UB recovery probe.
     * @param[in] peerAddr Remote worker address.
     * @param[out] failure Optional raw provider/CQE failure details.
     * @return K_OK only after the probe CQE succeeds.
     */
    Status ResolvePeerUrma(const HostPort &peer, bool &useUrma);
    void ObserveInboundPeerTransport(const HostPort &peer,
                                     const std::shared_ptr<const cluster::TopologySnapshot> &topology,
                                     TransportMode mode);
    void RetirePeerTransport(const HostPort &peer, const std::string &memberId);
    Status ProbeUbConnectionToPeer(const HostPort &peerAddr, UrmaWriteFailure *failure = nullptr);

    Status QueryPeerUbPortHealth(const HostPort &peerAddr, const std::string &expectedIncarnation,
                                 int32_t timeoutMs, UbHealthSummary &summary);

private:
    struct PeerTransportEntry {
        std::shared_ptr<WorkerRemoteWorkerTransApi> api;
        std::weak_ptr<const cluster::TopologySnapshot> topology;
    };
    using TbbTransportStubTable = tbb::concurrent_hash_map<std::string, PeerTransportEntry>;

    struct QueryMetadataFromMasterResult {
        std::vector<master::QueryMetaInfoPb> queryMetas;
        std::vector<RpcMessage> payloads;
        std::map<std::string, uint64_t> absentObjectKeysWithVersion;
        std::unordered_map<std::string, Status> routeFailures;
    };

    struct BatchQueryMetaResult {
        datasystem::master::QueryMetaRspPb rsp;
        std::unordered_set<std::string> failedKeys;
        std::vector<RpcMessage> payloads;
        uint64_t commUs = 0;
    };

    Status ReplaceGetEntry(const ObjectMetaPb &meta, SafeObjType &entry);
    Status PrepareRemoteGetEntry(const ReadKey &key, const master::QueryMetaInfoPb &queryMeta, SafeObjType &entry,
                                 std::shared_ptr<SafeObjType> &staged);
    Status CommitSpillRefill(const master::QueryMetaInfoPb &queryMeta, SafeObjType &entry, SafeObjType &staged);

    struct GetObjectInfo {
        const ReadKey *readKey;
        LockedEntity *entry = nullptr;
        master::QueryMetaInfoPb *queryMeta = nullptr;
    };

    Status FinishAppendPull(const std::list<GetObjectInfo> &infos, const BatchGetObjectRemoteRspPb &rsp,
                            std::vector<RpcMessage> &payloads, std::unordered_set<std::string> &failed, bool &oom);

    // The object is write-locked for this scope. Never leave an SDK's source reference on the entry after the snapshot.
    struct ForwardedHixlRead {
        explicit ForwardedHixlRead(const HixlReaderPb *reader = nullptr) : reader(reader) {}
        ~ForwardedHixlRead();
        ForwardedHixlRead(const ForwardedHixlRead &) = delete;
        ForwardedHixlRead &operator=(const ForwardedHixlRead &) = delete;
        Status StageLocation(SafeObjType &entry, std::shared_ptr<HixlReadLocationPb> location);
        const HixlReaderPb *const reader;
    private:
        SafeObjType *stagedEntry_ = nullptr;
    };

    Status FetchPublishedObject(const ReadKey &readKey, const master::QueryMetaInfoPb &queryMeta,
                                std::vector<RpcMessage> &payloads, const std::shared_ptr<GetRequest> &request);

    /**
     * @brief Async update location function, it deal only one objectKey.
     * @param[in] task The update location task.
     */
    void AsyncUpdateSingleLocationFunc(UpdateLocationTask &&task);

    /**
     * @brief Async update location function, it deal multi objectKeys.
     * @param[in] task The update location task.
     */
    void AsyncBatchUpdateLocationFunc(UpdateLocationTask &&task);

    /**
     * @brief Group send create multi copy meta.
     * @param[in] paramGroupByAddress The params grouped by address.
     * @param[out] retryParams The retry params.
     * @param[out] failed Registrations to roll back, including their SHM ownership.
     */
    void GroupSendCreateMultiCopyMeta(
        std::unordered_map<HostPort, std::vector<UpdateLocationParam>> &paramsGroupByAddress,
        std::vector<UpdateLocationParam> &retryParams, std::vector<UpdateLocationParam> &failed);

    /**
     * @brief UpdateLocationTask redirect keys to retry.
     * @param[in] infos The redirect meta infos.
     * @param[in] params The update location params.
     * @param[out] retryParams The retry params.
     */
    void UpdateLocationRedirectKeysToRetry(const google::protobuf::RepeatedPtrField<RedirectMetaInfo> &infos,
                                           const std::vector<UpdateLocationParam> &params,
                                           std::vector<UpdateLocationParam> &retryParams);

    static bool CanUpdateCopyMeta(const std::map<ReadKey, LockedEntity> &entries,
                                  const std::unordered_set<std::string> &skipKeys, const std::string &objectKey);

    /**
     * @brief Batch update location helper function.
     * @param[in] successIds The success objectKeys.
     * @param[in] queryMetas The query metas.
     * @param[in] entries The entries.
     */
    void BatchUpdateLocationHelper(const std::vector<std::string> &successIds,
                                   const std::vector<master::QueryMetaInfoPb> &queryMetas,
                                   std::map<ReadKey, LockedEntity> &entries);

    /**
     * @brief Batch update location helper function.
     * @param[in] successIds The success objectKeys.
     * @param[in] queryMetas The query metas.
     * @param[in] entries The entries.
     */
    void BatchUpdateLocationHelper(const std::vector<std::string> &successIds, const QueryMetaMap &queryMetas,
                                   std::map<ReadKey, LockedEntity> &entries);

    /**
     * @brief Mark entries whose master is disconnected as need-to-delete.
     * If the master is disconnected before updating the location, we have to give up retaining the replica, because the
     * master will only manage the replica through the location. Keys owned by a disconnected master are collected into
     * @p needSetDeleteObjectKeys so the caller can skip them when building update-location params.
     * @param[in] successIds The success objectKeys.
     * @param[in] entries The entries.
     * @param[out] needSetDeleteObjectKeys Keys whose master is disconnected.
     */
    void MarkNeedDeleteForDisconnectedMasters(const std::vector<std::string> &successIds,
                                              std::map<ReadKey, LockedEntity> &entries,
                                              std::unordered_set<std::string> &needSetDeleteObjectKeys);

    /**
     * @brief Submit an async update-location task if the params are non-empty.
     * @param[in] params The update location params; nothing is submitted when empty.
     */
    void SubmitAsyncUpdateLocation(std::vector<UpdateLocationParam> &params);

    /**
     * @brief Get map of objectKeys grouped by master.
     * @param[in] objectKeys The vector of objectkeys.
     * @param[out] result The meta info result of objects.
     * @param[out] lastRc The last status.
     * @return K_OK on success; the error code otherwise.
     */
    Status GetMapOfObjectKeys(const std::vector<std::basic_string<char>> &objectKeys,
                              std::unordered_map<std::string, master::ObjectLocationInfoPb> &result, Status &lastRc);

    Status FillLocalObjectLocations(const std::vector<std::string> &objectKeys,
                                    std::unordered_map<std::string, master::ObjectLocationInfoPb> &result,
                                    std::vector<std::string> &misses);

    /**
     * @brief Query object locations from redirect master.
     * @param[in] infos Redirect metadata infos.
     * @param[out] result The object location result.
     * @param[out] lastRc The last error status if any redirect query failed.
     * @return Status of the call.
     */
    Status QueryObjectLocationsFromRedirectMaster(const google::protobuf::RepeatedPtrField<RedirectMetaInfo> &infos,
                                                  std::unordered_map<std::string, master::ObjectLocationInfoPb> &result,
                                                  Status &lastRc);

    /**
     * @brief Process a get request from client.
     * @param[in] objectKeys The object keys of the get request.
     * @param[in] offsetInfos The offest info for get request.
     * @param[in] serverApi The WriterReader in server side which holds unary rpc socket.
     * @param[in] subTimeout The timeout for subscribe of the get request.
     * @param[in] clientId The client making this request.
     * @return Status of the call.
     */
    Status ProcessGetObjectRequest(int64_t subTimeout, std::shared_ptr<GetRequest> &request);

    /**
     * @brief Get one object from local.
     * @param[in] offsetInfos The offset info of the get request.
     * @param[out] request The GetRequest.
     * @param[out] objectsNeedGetRemote These objects not exist in local.
     */
    Status TryGetObjectFromLocal(std::shared_ptr<GetRequest> &request, std::set<ReadKey> &remoteObjectKeys);

    static bool HasSpillIoError(const ReadKey &key, uint64_t version)
    {
        return key.spillFailure.code == K_IO_ERROR && key.spillFailure.Matches(version);
    }

    static void MarkRemoteGetFailure(GetRequest *request, const std::string &key, const Status &status);

    /**
     * @brief Get one object from remote.
     * @param[in] subTimeout The get request timeout for subscribe.
     * @param[out] request The GetRequest.
     * @param[in] objectsNeedGetRemote These objects not exist in local.
     * @return Status of the call
     */
    Status TryGetObjectFromRemote(int64_t subTimeout, std::shared_ptr<GetRequest> &request,
                                  std::set<ReadKey> remoteObjectKeys);

    /**
     * @brief Check whether the selected primary is the only source for an object and is absent from local membership.
     * @param[in] queryMeta Object metadata and the location selected by the Master.
     * @return True only for a single copy without L2 backing when the endpoint check returns K_NOT_FOUND.
     */
    bool IsSoleSourceAbsent(const master::QueryMetaInfoPb &queryMeta) const;

    /**
     * @brief Stop retrying a key when the same version fails again and its only source is absent.
     * @param[in] queryMetas Metadata returned for the current attempt.
     * @param[in] failedKeyVersions Last failed version per key, before recording the current attempt.
     * @param[in,out] needRetryIds Keys pending retry. Completed keys are removed.
     * @param[in,out] request Non-subscribing Get request that records K_NOT_FOUND for each completed key.
     *                        A repeated spill miss records K_IO_ERROR even for subscribing Gets.
     * @param[in] checkSoleSource Restrict topology-based misses to ordinary non-subscribing Gets.
     */
    void FinishGetsWithMissingSource(const std::vector<master::QueryMetaInfoPb> &queryMetas,
                                     const std::unordered_map<std::string, uint64_t> &failedKeyVersions,
                                     std::set<ReadKey> &needRetryIds, GetRequest &request, bool checkSoleSource) const;

    /**
     * @brief Delete failed objects not ack meta info.
     * @param[in] failedKeyVersions The failed object id with version list.
     */
    void DeleteObjectsMetaUnacked(const std::unordered_map<std::string, uint64_t> &deleteKeyVersions);

    struct LocalSpillReadBatch;

    /**
     * @brief Check for a local hit before resolving missing keys together.
     * @param[in] readKey Requested key and range.
     * @param[out] info Holds the snapshot on a local hit.
     * @param[in,out] remoteObjectKeys Misses that need a metadata lookup.
     * @param[in] allowPrimaryRefill Whether to refresh an expired local copy directly from its recorded primary.
     * @param[in] request Session information used only when the local key is Append.
     * @param[in] batch Batch fallback must acquire a slot before allocating a local spill destination.
     */
    Status PreProcessGetObject(const ReadKey &readKey, GetObjInfo &info, std::set<ReadKey> &remoteObjectKeys,
                               bool allowPrimaryRefill, const GetRequest *request = nullptr,
                               LocalSpillReadBatch *batch = nullptr);
    struct PendingLocalSpillRead;
    enum class LocalSpillReadResult {
        READY, MISS, DEFERRED, NEEDS_ADMISSION, WINDOW_FULL, ADMISSION_PRESSURE, ALLOCATION_FAILED, EXTENT_UNAVAILABLE
    };
    using EvictionTouch = std::pair<std::string, uint64_t>;
    Status ProcessLocalGetObject(const std::shared_ptr<GetRequest> &request, const std::string &objectKey,
                                 GetObjInfo &objectInfo, std::set<ReadKey> &remoteObjectKeys,
                                 std::vector<EvictionTouch> &needEvictKeys, LocalSpillReadBatch *batch = nullptr);
    LocalSpillReadResult TryPrepareLocalGet(const std::string &key, GetObjInfo &info,
                                            std::unique_ptr<PendingLocalSpillRead> &pending, uint64_t pendingBytes,
                                            uint64_t &allocationBytes, bool admitted);
    void FinishLocalSpillRead(PendingLocalSpillRead &pending, Status rc, std::set<ReadKey> &remoteObjectKeys);

    /**
     * @brief Preprocess for get one object from memory, in this case, we only hold RLock instead of WLock, because the
     * WLock maybe block by other business process, for example, in WriteBack mode, the async thread send data to
     * L2cache will hold the RLock util the data finish send.
     * @param[in] objectKey The object key.
     * @param[out] request The request object.
     * @param[out] objectsNeedGetRemote These objects not exist in local.
     * @param[out] objIsValidInMem whether the object is valid in memory.
     * @param[in] deadline Optional request budget for the object read lock.
     * @return Status of the call
     */
    Status RLockGetObjectFromMem(const ReadKey &readKey, GetObjInfo &info, std::set<ReadKey> &remoteObjectKeys,
                                 bool &objIsValidInMem, bool allowAppend = false,
                                 const GetRequest *request = nullptr, TimeoutDuration *deadline = nullptr);

    /**
     * @brief Try to get object from primary copy worker.
     * @param[in] primaryAddress The primary copy worker address.
     * @param[in] dataSize The object data size.
     * @param[out] objectKV The object meta.
     * @param[out] objectsNeedGetRemote These objects not exist in local.
     * @return Status of the call
     */
    Status TryGetObjectsFromPrimaryWorker(const std::string &primaryAddress, uint64_t dataSize, ReadObjectKV &objectKV,
                                          std::set<ReadKey> &objectsNeedGetRemote);

    /**
     * @brief Get object data from remote worker based on object meta.
     * @param[in] address The remote worker address.
     * @param[in] primaryAddress The remote primary worker address.
     * @param[in] dataSize The object data size.
     * @param[out] entry The reserved and locked safe object.
     * @return Status of the call.
     */
    Status GetObjectFromRemoteWorkerWithoutDump(const std::string &address, const std::string &primaryAddress,
                                                uint64_t dataSize, ReadObjectKV &objectKV, ForwardedHixlRead &read);

    /**
     * @brief Get object data from remote worker based on object meta.
     * @param[in] address The remote worker address.
     * @param[in] primaryAddress The remote primary worker address.
     * @param[in] deferLocationUpdate Let the caller register the copy after batch processing or spill refill.
     * @param[in] dataSize The object data size.
     * @param[out] objectKV The reserved and locked safe object and its corresponding objectKey.
     * @return Status of the call.
     */
    Status GetObjectFromRemoteWorkerAndDump(const std::string &address, const std::string &primaryAddress,
                                            uint64_t dataSize, ReadObjectKV &objectKV, bool deferLocationUpdate,
                                            ForwardedHixlRead &read);

    /**
     * @brief Helper function to process entry and sync metadata after successful pull.
     * @param[out] objectKV The reserved and locked safe object and its corresponding objectKey.
     * @return Status of the call.
     */
    Status ProcessObjectEntryAndSyncMetadata(ReadObjectKV &objectKV, bool deferLocationUpdate);

    /**
     * @brief Roll back rejected location registrations after releasing the Get locks.
     * @param[in] failed The registrations and their rollback scope.
     */
    void RollbackLocationUpdates(const std::vector<UpdateLocationParam> &failed);

    /**
     * @brief Helper function to allocate aggregated memory for objects at Batch Get.
     * @param[in] infos The batched object meta info contains data size and entry info.
     * @param[out] shmOwners The allocated shared memory chunks.
     * @param[out] shmIndexMapping The object key to shmOwners index mapping.
     * @return Status of the call.
     */
    Status AggregateAllocateHelper(std::list<GetObjectInfo> &infos, std::vector<std::shared_ptr<ShmOwner>> &shmOwners,
                                   std::vector<uint32_t> &shmIndexMapping);

    /**
     * @brief Pull object data from remote worker.
     * @note The request protobuf needs to contain data_size and urma_info fields.
     * @param[in] srcIpAddr The ip address of object data owner.
     * @param[in] dataSize The object data size.
     * @param[in] kv The reserved and locked safe object and its corresponding objectKey.
     * @param[in] reqPb The remote GetObject rpc req protobuf.
     * @param[out] shmUnitAllocated did memory allocated during this call.
     * @param[in] shmOwner The allocated shared memory chunks.
     * @return Status of the call.
     */
    template <typename Req>
    Status PrepareGetRequestHelper(const std::string &srcIpAddr, uint64_t dataSize, ReadObjectKV &objectKV, Req &reqPb,
                                   bool &shmUnitAllocated, std::shared_ptr<ShmOwner> shmOwner = nullptr,
                                   bool useFastTransport = true);

    /**
     * @brief Pull object data from remote worker.
     * @param[in] address The remote worker address.
     * @param[in] dataSize The object data size.
     * @param[out] kv The reserved and locked safe object and its corresponding objectKey.
     * @return Status of the call.
     */
    Status PullObjectDataFromRemoteWorker(const std::string &address, uint64_t dataSize, ReadObjectKV &kv,
                                          ForwardedHixlRead &read);

    /**
     * @brief Part two of bypassing memory copy and put remote payload directly into shared memory or private memory
     * @param[in] objKV The reserved and locked safe object and its corresponding objectKey.
     * @param[in] clientApi ClientUnaryWriterReader
     * @param[in] rspPb remote reply
     * @return Status of the call.
     */
    Status RetrieveRemotePayload(
        const std::string &address, ReadObjectKV &objKV,
        std::unique_ptr<ClientUnaryWriterReader<GetObjectRemoteReqPb, GetObjectRemoteRspPb>> &clientApi,
        GetObjectRemoteRspPb &rspPb);

    /**
     * @brief Part two of bypassing memory copy and put remote payload directly into shared memory or private memory
     * @param[in] completeDataSize The object size.
     * @param[in] objKV The reserved and locked safe object and its corresponding objectKey.
     * @param[in] payloads The remote payload.
     * @param[in/out] payloadIndex The payload cursor index.
     * @param rspPb remote reply
     * @return Status of the call.
     */
    Status BatchGetRetrieveRemotePayload(uint64_t completeDataSize, ReadObjectKV &objectKV,
                                         std::vector<RpcMessage> &payloads, uint64_t &payloadIndex);

    /**
     * @brief Attempt to get object from local before query meta.
     * @param[in] request Get request whose unresolved objects are checked locally.
     * @param[in,out] lockedEntries Object lock entries.
     */
    void AttemptGetObjectsLocally(const std::shared_ptr<GetRequest> &request,
                                  std::map<ReadKey, LockedEntity> &lockedEntries,
                                  std::unordered_set<std::string> &failedIds, Status &lastRc);

    /**
     * @brief Query the metadata of the specified objects in the master.
     * @param[in] objectKeys The object key list to be published.
     * @param[in] subTimeout Request timeout for subscribe.
     * @param[out] result The meta info result of objects.
     * @return Status of the call.
     */
    Status QueryMetadataFromMaster(const std::vector<std::string> &objectKeys, uint64_t subTimeout,
                                   QueryMetadataFromMasterResult &result, bool skipAddLocation = false);
    Status DispatchQueryMetadataGroups(std::unordered_map<HostPort, std::vector<std::string>> &objectKeysByMaster,
                                       uint64_t subTimeout, std::vector<BatchQueryMetaResult> &batchQueryResults,
                                       bool skipAddLocation);
    Status ProcessQueryMetadataResults(const Status &lastRc, bool traceEnabled,
                                       const std::vector<std::string> &objectKeys,
                                       std::vector<BatchQueryMetaResult> &batchQueryResults,
                                       QueryMetadataFromMasterResult &result, PerfPoint &point);
    Status MergeQueryMetadataResults(std::vector<BatchQueryMetaResult> &batchQueryResults, bool traceEnabled,
                                     QueryMetadataFromMasterResult &result,
                                     std::unordered_set<std::string> &objectKeysNotExist,
                                     std::map<std::string, uint64_t> &deletingObjectsWithVersion);
    Status FinalizeAbsentQueryMetadata(const std::unordered_set<std::string> &objectKeysNotExist,
                                       std::map<std::string, uint64_t> &absentObjectKeysWithVersion,
                                       const std::map<std::string, uint64_t> &deletingObjectsWithVersion);

    Status QueryExistMetadata(const std::vector<std::string> &objectKeys,
                              std::unordered_set<std::string> &existKeys);
    Status DispatchExistsGroups(const std::unordered_map<HostPort, std::vector<std::string>> &groups,
                                std::vector<std::unordered_set<std::string>> &results);
    Status QueryExistMetadataGroup(const HostPort &masterAddress, const std::vector<std::string> &objectKeys,
                                   std::unordered_set<std::string> &existKeys);
    Status QueryBatchExists(const std::shared_ptr<worker::WorkerMasterOCApi> &api, master::BatchExistsReqPb &req,
                            master::BatchExistsRspPb &rsp);
    static Status CollectBatchExistsResults(const master::BatchExistsReqPb &req, const master::BatchExistsRspPb &rsp,
                                           std::unordered_set<std::string> &existKeys);
    Status QueryPureMetadataGroup(const HostPort &masterAddress, const std::vector<std::string> &objectKeys,
                                  std::vector<master::QueryMetaInfoPb> &queryMetas);
    Status QueryPureMetadataRedirects(const google::protobuf::RepeatedPtrField<RedirectMetaInfo> &redirects,
                                      std::vector<master::QueryMetaInfoPb> &queryMetas);

    /**
     * @brief Query the metadata of the specified objects in the redirect master.
     * @param[in] rsp Response of redirect.
     * @param[in] subTimeout Request timeout for subscribe.
     * @param[out] payloads Payload messages returned by the redirect master.
     * @return Status of the call.
     */
    Status QueryMetadataFromRedirectMaster(master::QueryMetaRspPb &rsp, uint64_t subTimeout,
                                           std::vector<RpcMessage> &payloads, bool skipAddLocation);

    Status MarkReferencedAbsentObjectsFailed(const std::map<std::string, uint64_t> &absentObjectKeys,
                                             const std::shared_ptr<GetRequest> &request);

    static void CollectReferencedRequestKeys(
        const QueryGlobalRefNumRspCollectionPb &rsp,
        const std::unordered_map<std::string, std::string> &responseKeyToRequestKey,
        std::unordered_set<std::string> &referencedRequestKeys);

    Status QueryReferencedRequestKeys(const HostPort &masterAddr, const std::vector<std::string> &objectKeys,
                                      const std::unordered_map<std::string, std::string> &responseKeyToRequestKey,
                                      std::unordered_set<std::string> &referencedRequestKeys);

    /**
     * @brief Remove object location.
     * @param[in] objectKey Object key.
     * @param[in] version Object version.
     */
    Status RemoveLocation(const std::string &objectKey, uint64_t version,
                          master::RemoveMetaReqPb::Cause cause = master::RemoveMetaReqPb::NORMAL);

    /**
     * @brief Correct the QueryMetaRspPb if need.
     * @param[in] tmpPayloads Temporary payloads that received from QueryMeta request.
     * @param[out] rsp QueryMetaRspPb that need to be corrected.
     * @param[out] payloads Payload list that need to be merged.
     * @return Status of the call.
     */
    static Status CorrectQueryMetaResponse(std::vector<RpcMessage> &tmpPayloads, master::QueryMetaRspPb &rsp,
                                           std::vector<RpcMessage> &payloads);

    /**
     * @brief Submit asynchronous eviction-metadata touches.
     * @param[in] objects Object keys and the versions observed by their Get operations.
     * @param[in] isRefill Whether these objects were newly refilled rather than local-memory hits.
     */
    // The second field is the object version observed by the Get. Background Heat updates revalidate this version
    // under the owning object lock before reading allocator-accounted size.
    void SubmitAsyncAddEvictTask(std::vector<EvictionTouch> objects, bool isRefill = false);
    void ApplyEvictionTouch(const EvictionTouch &touch, bool isRefill);

    /**
     * @brief Get objects from anywhere, can be serial or batched.
     * @param[in] queryMetas QueryMeta result requested from master.
     * @param[in] readKeys read key info, contain offset, size, objKey.
     * @param[in] request Get request instance.
     * @param[in] payloads Get payloads that contains object data.
     * @param[in] lockedEntries Object lock entries.
     * @param[out] failedIds Failed get object keys.
     * @param[out] needRetryIds Need retry get id list.
     * @return Status of the call.
     */
    Status GetObjectsFromAnywhere(std::vector<master::QueryMetaInfoPb> &queryMetas,
                                  const std::shared_ptr<GetRequest> &request, std::vector<RpcMessage> &payloads,
                                  std::map<ReadKey, LockedEntity> &lockedEntries,
                                  std::unordered_set<std::string> &failedIds, std::set<ReadKey> &needRetryIds);

    /**
     * @brief Get objects from anywhere serially.
     * @param[in] queryMetas QueryMeta result requested from master.
     * @param[in] readKeys read key info, contain offset, size, objKey.
     * @param[in] request Get request instance.
     * @param[in] payloads Get payloads that contains object data.
     * @param[in] lockedEntries Object lock entries.
     * @param[out] failedIds Failed get object keys.
     * @param[out] needRetryIds Need retry get id list.
     * @return Status of the call.
     */
    Status GetObjectsFromAnywhereSerially(const std::vector<master::QueryMetaInfoPb> &queryMetas,
                                          const std::shared_ptr<GetRequest> &request, std::vector<RpcMessage> &payloads,
                                          std::map<ReadKey, LockedEntity> &lockedEntries,
                                          std::unordered_set<std::string> &failedIds, std::set<ReadKey> &needRetryIds);

    /**
     * @brief Get objects from anywhere batched.
     * @param[in/out] queryMetas QueryMeta result requested from master.
     * @param[in] readKeys read key info, contain offset, size, objKey.
     * @param[in] request Get request instance.
     * @param[in] payloads Get payloads that contains object data.
     * @param[in] lockedEntries Object lock entries.
     * @param[out] failedIds Failed get object keys.
     * @param[out] needRetryIds Need retry get id list.
     * @return Status of the call.
     */
    Status GetObjectsFromAnywhereBatched(std::vector<master::QueryMetaInfoPb> &queryMetas,
                                         const std::shared_ptr<GetRequest> &request, std::vector<RpcMessage> &payloads,
                                         std::map<ReadKey, LockedEntity> &lockedEntries,
                                         std::unordered_set<std::string> &failedIds, std::set<ReadKey> &needRetryIds);

    /**
     * @brief Get object data from remote cache (remote worker or redis) based on object meta.
     * @param[in] readKey read key info, contain offset, size, objKey.
     * @param[in] request Get request instance.
     * @param[in] entry Object safe entry.
     * @param[in] queryMeta The object meta info contains remote address and data size.
     * @param[in] payloads Get payloads that contains object data.
     * @return Status of the call.
     */
    Status GetObjectFromAnywhereWithLock(const ReadKey &readKey, const std::shared_ptr<GetRequest> &request,
                                         std::shared_ptr<SafeObjType> &entry,
                                         const master::QueryMetaInfoPb &queryMeta, std::vector<RpcMessage> &payloads);

    /**
     * @brief Get object data from remote cache (remote worker) within the lock.
     * @param[in] meta The object meta info contains remote address and data size.
     * @param[in] request Get request instance.
     * @param[in] address The remote worker address.
     * @param[in] singleCopy Indicate the object is single copy or not.
     * @param[out] objectKV The reserved and locked safe object and its corresponding objectKey.
     * @return Status of the call.
     */
    Status GetObjectFromRemoteOnLock(const ObjectMetaPb &meta, const std::shared_ptr<GetRequest> &request,
                                     const std::string &address, bool singleCopy, ReadObjectKV &objectKV,
                                     bool deferLocationUpdate = false);

    /**
     * @brief Get batch of object data from remote cache (remote worker or redis) within the lock.
     * @param[in] address The remote worker address.
     * @param[in] metas The batched object meta info contains remote address and data size and data info.
     * @param[in] readKeys The read key info, contain offset, size, objKey.
     * @param[in] request Get request instance.
     * @param[in] lockedEntries Object lock entries.
     * @param[out] successIds Succeeded get object keys.
     * @param[out] needRetryIds Need retry get id list.
     * @param[out] failedIds Failed get object keys.
     * @param[out] failedMetas Failed get object metas.
     * @return Status of the call.
     */
    struct BatchGetObjectOutput {
        std::vector<std::string> &successIds;
        std::vector<ReadKey> &needRetryIds;
        std::unordered_set<std::string> &failedIds;
        std::list<GetObjectInfo> &failedMetas;
        std::optional<ProviderUbFailureDetailPb> *ubFailureDetail = nullptr;
    };

    // countHit records hit_info counters on success; false only for NotifyRemoteGet migration pulls.
    Status BatchGetObjectFromRemoteOnLock(const std::string &address, std::list<GetObjectInfo> &infos,
                                          const std::shared_ptr<GetRequest> &request, BatchGetObjectOutput output,
                                          bool countHit = true);

    /**
     * @brief Helper function to split query meta  based off address and threshold.
     * @param[in/out] status The status to handle.
     * @param[in] queryMeta QueryMeta info Pb.
     * @param[out] groupedQueryMeta Grouped meta by address and payload split by threshold.
     * @return Status of the call.
     */
    void GroupQueryMeta(
        GetObjectInfo &info,
        std::unordered_map<std::string, std::list<std::pair<std::list<GetObjectInfo>, uint64_t>>> &groupedQueryMetas);

    /**
     * @brief Helper function to handle individual status returned from the batch get request.
     * @param[in/out] status The status to handle.
     * @param[in] objectKey The object key.
     * @param[in] readKey The read key info, contain offset, size, objId.
     * @param[out] successIds Succeeded get object keys.
     * @param[out] needRetryIds Need retry get id list.
     * @param[out] failedIds Failed get object keys.
     * @return Status of the call.
     */
    void BatchGetObjectHandleIndividualStatus(Status &status, const ReadKey &readKey,
                                              std::vector<std::string> &successIds, std::vector<ReadKey> &needRetryIds,
                                              std::unordered_set<std::string> &failedIds, GetRequest *request);
    static void UpdateLastBatchError(const Status &status, Status &lastError);

    struct BatchGetRemoteRequestContext {
        const std::string &address;
        std::list<GetObjectInfo> &infos;
        const std::shared_ptr<GetRequest> &request;
        PerfPoint &point;
        HostPort &hostAddr;
        Status &checkConnectStatus;
        BatchGetObjectRemoteReqPb &reqPb;
        bool &useFastTransport;
    };

    template <typename BuildRequest>
    Status BatchGetObjectFromRemoteWorker(BatchGetRemoteRequestContext &batch, uint64_t rpcSlowerThanUs,
                                          BatchGetObjectRemoteRspPb &rspPb, std::vector<RpcMessage> &payloads,
                                          BuildRequest build);

    void ReportBatchGetOutcome(const std::string &address, const Status &rc, const BatchGetObjectRemoteRspPb &rspPb,
                               std::optional<ProviderUbFailureDetailPb> *detail) const;

    Status PrepareBatchGetRemoteRequest(BatchGetRemoteRequestContext context);

    /**
     * @brief Send one constructed remote batch request with the existing retry policy.
     * @param[in] address Remote Worker address.
     * @param[in] hostAddr Parsed remote Worker address.
     * @param[in] request Get request instance, or null for metadata migration.
     * @param[in] migrateDataTimeoutMs Timeout cap for metadata migration.
     * @param[in] rpcSlowerThanUs Slow RPC logging threshold in microseconds.
     * @param[in,out] point Detailed performance point for the batch attempt.
     * @param[in] reqPb Constructed batch request.
     * @param[out] rspPb Batch response.
     * @param[out] payloads Response payloads.
     * @return K_OK on success; the RPC or retry error otherwise.
     */
    Status SendBatchGetRemoteRequest(
        const std::string &address, const HostPort &hostAddr, const std::shared_ptr<GetRequest> &request,
        int64_t migrateDataTimeoutMs, uint64_t rpcSlowerThanUs, PerfPoint &point,
        BatchGetObjectRemoteReqPb &reqPb, BatchGetObjectRemoteRspPb &rspPb, std::vector<RpcMessage> &payloads,
        bool useFastTransport);

    static bool NeedDelayReleaseRemoteGetShm(const Status &status);

    static const std::unordered_set<StatusCode> &GetRemoteGetRetryCodes(bool fastTransportEnabled);

    static bool IsL2BackedWriteMode(WriteMode mode)
    {
        return mode != WriteMode::NONE_L2_CACHE && mode != WriteMode::NONE_L2_CACHE_EVICT;
    }

    void DelayReleaseRemoteGetShmUnit(SafeObjType &entry, const Status &reason);

    void DelayReleaseBatchRemoteGetShmUnits(const BatchGetObjectRemoteReqPb &reqPb,
                                            std::list<GetObjectInfo> &infos, const Status &reason);

    Status ConstructBatchGetRequest(BatchGetRemoteRequestContext &batch, const BatchGetObjectOutput &output);
    Status ConstructAppendPullRequest(BatchGetRemoteRequestContext &batch, std::unordered_set<std::string> &failed,
                                      bool &oom);
    Status AddBatchGetRequest(BatchGetRemoteRequestContext &batch, const GetObjectInfo &info,
                              const std::shared_ptr<ShmOwner> &owner, bool &shmUnitAllocated);

    /**
     * @brief Helper function to process the sub response from batched response.
     * @param[in] subResp The sub response of batched response.
     * @param[in] batch The batch response containing the HiXL source table.
     * @param[in] meta The object meta info contains remote address and data size.
     * @param[in] objectKV The reserved and locked safe object and its corresponding objectKey.
     * @param[in] payloads The payloads that comes together with response.
     * @param[in/out] payloadIndex The payload cursor index.
     * @param[out] tryGetFromElsewhere Whether to try get from elsewhere when response is failure.
     * @param[out] dataSizeChange Whether the object data size is changed.
     * @return Status of the call.
     */
    Status HandleBatchSubResponse(const GetObjectRemoteRspPb &subResp, const BatchGetObjectRemoteRspPb &batch,
                                  ObjectMetaPb *meta, ReadObjectKV &objectKV, std::vector<RpcMessage> &payloads,
                                  uint64_t &payloadIndex, bool &tryGetFromElsewhere, bool &dataSizeChange,
                                  ForwardedHixlRead &read);

    /**
     * @brief Helper function to process the sub response from batched response, part 2.
     * @param[in/out] subResp The sub response of batched response.
     * @param[in] address The remote worker address.
     * @param[in] meta The object meta info contains remote address and data size.
     * @param[in] objectKV The reserved and locked safe object and its corresponding objectKey.
     * @param[in] checkConnectStatus worker is connect status.
     * @param[out] tryGetFromElsewhere Whether to try get from elsewhere when response is failure.
     */
    void HandleBatchSubResponsePart2(Status &subRc, const std::string &address, ObjectMetaPb *meta,
                                     ReadObjectKV &objectKV, const Status &checkConnectStatus,
                                     bool &tryGetFromElsewhere, ForwardedHixlRead &read,
                                     std::vector<EvictionTouch> &needEvictIds);

    /**
     * @brief Helper function process the response from batch get.
     * @param[in] address The remote worker address.
     * @param[in] checkConnectStatus The worker is connect status
     * @param[in] infos The batched object meta info contains remote address and data size and oject lock entries.
     * @param[in] readKeys The read key info, contain offset, size, objKey.
     * @param[in] request Get request instance.
     * @param[in] status The status to handle.
     * @param[in] rspPb The response to handle.
     * @param[in] payloads The payloads that comes together with response.
     * @param[out] successIds Succeeded get object keys.
     * @param[out] needRetryIds Need retry get id list.
     * @param[out] failedIds Failed get object keys.
     * @param[out] failedMetas Failed get object metas.
     * @return Status of the call.
     */
    // countHit records hit_info counters on success; false only for NotifyRemoteGet migration pulls.
    Status ProcessBatchResponse(const std::string &address, Status &checkConnectStatus, std::list<GetObjectInfo> &infos,
                                const std::shared_ptr<GetRequest> &request, const Status &status,
                                BatchGetObjectRemoteRspPb &rspPb, std::vector<RpcMessage> &payloads,
                                std::vector<std::string> &successIds, std::vector<ReadKey> &needRetryIds,
                                std::unordered_set<std::string> &failedIds, std::list<GetObjectInfo> &failedInfos,
                                bool &dataSizeChange, bool countHit = true);

    /**
     * @brief Try to get object from L2 cache when object not found in other worker.
     * @param[in] meta The object meta info contains remote address and data size.
     * @param[in] address The remote worker address.
     * @param[in] isWorkerConnected Whether create meta data depend on this parameter.
     * @param[out] entry The reserved and locked safe object.
     * @param[out] status Status of the call.
     */
    void TryGetFromL2CacheWhenNotFoundInWorker(const ObjectMetaPb &meta, const std::string &address,
                                               bool ifWorkerConnected, ObjectKV &objectKV, Status &status,
                                               bool traceEnabled);

    /**
     * @brief Get object data from persistence api without creating copy meta.
     * @param[in] objectKV The safe object to update and its corresponding objectKey.
     * @param[in] noVersionAvailable Get object from persistant storage without any version information.
     * @return Status of the call.
     */
    Status GetObjectFromPersistenceAndDumpWithoutCopyMeta(ObjectKV &objectKV, bool noVersionAvailable = false,
                                                          bool needDelete = true, uint64_t minVersion = 0);

    /**
     * @brief Get object data from persistence api.
     * @param[in] objectKV The safe object to update and its corresponding objectKey.
     * @return Status of the call.
     */
    Status GetObjectFromPersistenceAndDump(ObjectKV &objectKV);

    /**
     * @brief Get object data from QueryMeta result directly.
     * @param[in] queryMeta QueryMeta info Pb.
     * @param[in] payloads Get payloads that contains object data.
     * @param[out] objectKV The reserved and locked safe object and its corresponding objectKey.
     * @return Status of the call.
     */
    Status GetObjectFromQueryMetaResultOnLock(const std::shared_ptr<GetRequest> &request,
                                              const master::QueryMetaInfoPb &queryMeta,
                                              std::vector<RpcMessage> &payloads, ReadObjectKV &objectKV,
                                              bool deferLocationUpdate = false);

    /**
     * @brief Check if object is near-death.
     * @param[in] location Location get from master.
     * @param[in] meta Object metadata.
     * @return True if object is near-death.
     */
    static bool IsNearDeathObject(const std::string &location, const ObjectMetaPb &meta);

    /**
     * @brief test the condition if get the object from the special storageType
     * @param[in] canNotFindInWorker the object exist in worker or not
     * @param[in] writeToL2Storage the object is write to l2 storage or not
     * @param[in] storageType the l2 storage type
     * @return true if need get object from l2 storage, otherwise false
     */
    bool IsGetFromL2Storage(bool canNotFindInWorker, bool writeToL2Storage, datasystem::L2StorageType storageType);

    /**
     * @brief Batch lock for remote get scenario.
     * @param[in out] objectKeys Object key list that needs to be locked, if locked failed, the object key would be move
     * to failObjects.
     * @param[out] lockedEntries Locked entries save the locked object instances.
     * @param[out] failObjects Locked failed object list.
     * @return Status of the call.
     */
    Status BatchLockForGet(const std::set<ReadKey> &objectKeys, std::map<ReadKey, LockedEntity> &lockedEntries,
                           std::unordered_set<std::string> &failObjects, GetRequest *request = nullptr);

    /**
     * @brief Batch unlock for remote get scenario.
     * @param[in] failedObjectKeys Failed object key list that needs to be unlocked and erase.
     * @param[in] lockedEntries Locked entry list.
     */
    void BatchUnlockForGet(const std::unordered_set<std::string> &failedObjectKeys,
                           std::map<ReadKey, LockedEntity> &lockedEntries);

    /**
     * @brief Batch unlock and erase for remote get via failed object keys.
     * @param[in] failedObjectKeys Failed object key list that needs to be unlocked and erase.
     * @param[in] lockedEntries Locked entry list.
     */
    void BatchUnlockForGet(const std::map<std::string, uint64_t> &objectKeys,
                           std::map<ReadKey, LockedEntity> &lockedEntries);

    /**
     * @brief Fill the GetObjMetaInfoRspPb.
     * @param[in] objectKeys The objects for obtaining meta info.
     * @param[in] result The meta info result of objects
     * @param[out] resp The response in GetObjMetaInfoRspPb format
     */
    void FillGetObjMetaInfoRspPb(const std::vector<std::string> &objectKeys,
                                 const std::unordered_map<std::string, master::ObjectLocationInfoPb> &result,
                                 GetObjMetaInfoRspPb &resp);

    /**
     * @brief Keep object data in memory, if it is on l2 cache or disk, just load it.
     * @param[in] objectKV The safe object to update and its corresponding objectKey.
     * @return Status of the call.ocm
     */
    Status KeepObjectDataInMemory(ReadObjectKV &objectKV, bool retrySpillAllocation = true);

    /**
     * @brief Query the metadata of the specified objects in the master.
     * @param[in] destMasterHostPort The dest master hostPort.
     * @param[in] subTimeout Request timeout for subscribe.
     * @param[in] objKeysToQuery The objects to query.
     * @param[out] rsp The qurey meta response.
     * @param[out] payloads The payloads that contains object data.
     * @return Status of the call.
     */
    Status QueryMetaDataFromMasterImpl(const HostPort &destMasterHostPort, uint64_t subTimeout,
                                       const std::vector<std::string> &objKeysToQuery,
                                       datasystem::master::QueryMetaRspPb &rsp, std::vector<RpcMessage> &payloads,
                                       bool skipAddLocation);

    void HandleGetFailureHelper(std::shared_ptr<SafeObjType> &entry);

    void CleanupGetFailureOnLock(std::shared_ptr<SafeObjType> &entry);

    /**
     * @brief Checks if an object exists locally and is valid.
     * @param[in] key The object key to check.
     * @return true if the object exists locally and is valid; false otherwise.
     */
    bool IsLocalObject(const std::string &key);

    /**
     * @brief Check if object can tolerance does not exist node or not.
     * @param[in] singleCopy Indicate object is primary without copy or not.
     * @param[in] writeMode Write mode.
     * @return True if can tolerance does not exist node.
     */
    bool ToleranceNotExistNode(bool singleCopy, uint32_t writeMode);

    /**
     * @brief Try reconnect with remote worker by fast transport.
     * @param[in] endPoint Transport endpoint.
     * @param[in] lastResult Determine whether it is necessary to perform reconnection by checking this status.
     * @return True if can tolerance does not exist node.
     */
    Status TryReconnectRemoteWorker(const std::string &endPoint, Status &lastResult);

    Status ProcessRemoteGetInNotification(const NotifyRemoteGetReqPb &req, std::set<ReadKey> objectsNeedGetRemote,
                                          QueryMetaMap &queryMetas, NotifyRemoteGetRspPb &rsp, uint64_t &migratedBytes);

    struct NotifyRemoteGetProcessContext {
        std::unordered_map<std::string, std::list<std::pair<std::list<GetObjectInfo>, uint64_t>>> &groups;
        const std::vector<std::string> &reusedPayloadIds;
        std::map<ReadKey, LockedEntity> &lockedEntries;
        NotifyRemoteGetRspPb &response;
        std::set<ReadKey> &pendingObjects;
        const QueryMetaMap &queryMetas;
        uint64_t &migratedBytes;
        std::map<std::string, uint64_t> &unconfirmedVersions;
        std::unordered_set<std::string> &failedConfirmationOwners;
        std::unordered_map<std::string, uint64_t> &failedKeyVersions;
        bool isSpill{ false };
    };

    enum class ReadTransportFallback { ALLOWED, FORBIDDEN };

    struct ReplacePrimaryOutcome {
        std::unordered_set<std::string> confirmedIds;
        std::unordered_set<std::string> expiredIds;
        std::unordered_set<std::string> failedIds;
    };

    using MigratedObjectIdentities = std::unordered_map<std::string, const ObjectInterface *>;

    MigratedObjectIdentities PrepareMigratedObjectFinalization(const std::vector<std::string> &successIds,
                                                               std::map<ReadKey, LockedEntity> &lockedEntries,
                                                               bool isSpill);
    static void LogNotifyRemoteGetPullResult(const std::vector<std::string> &successIds, size_t metadataCount,
                                             const Status &lastStatus);

    Status FetchNotifyRemoteGetGroup(const std::string &address,
                                     std::list<std::pair<std::list<GetObjectInfo>, uint64_t>> &infoList,
                                     BatchGetObjectOutput output);
    Status PrepareNotifyRemoteGetGroups(
        const NotifyRemoteGetReqPb &req, const std::set<ReadKey> &pendingObjects,
        std::map<ReadKey, LockedEntity> &lockedEntries, QueryMetaMap &queryMetas,
        std::unordered_map<std::string, std::list<std::pair<std::list<GetObjectInfo>, uint64_t>>> &groups,
        std::vector<std::string> &reusedPayloadIds);
    Status ProcessRemoteGetInNotificationImpl(NotifyRemoteGetProcessContext &context);

    void AttachNotifyRemoteGetUbFailure(const std::unordered_map<std::string, uint64_t> &epochsBefore,
                                        NotifyRemoteGetRspPb &rsp) const;
    std::unordered_map<std::string, uint64_t> CaptureRemoteUbEpochs(
        const std::unordered_map<std::string, std::list<std::pair<std::list<GetObjectInfo>, uint64_t>>>
            &groupedQueryMetas) const;
    static void CollectRemoteGetFutureResults(std::vector<std::future<Status>> &futures, Status &lastStatus);
    static void RecordBatchGetObjectError(Status status, Status &lastStatus);
    static void CopyFirstNotifyRemoteGetUbFailure(
        const std::vector<std::optional<ProviderUbFailureDetailPb>> &failureDetails, NotifyRemoteGetRspPb &rsp);

    void PostProcessRemoteGetInNotificationImpl(
        std::map<ReadKey, LockedEntity> &lockedEntries,
        const std::unordered_map<std::string, std::list<std::pair<std::list<GetObjectInfo>, uint64_t>>>
            &groupedQueryMetas,
        std::vector<std::vector<std::string>> &tempSuccessIds, std::vector<std::vector<ReadKey>> &tempNeedRetryIds,
        std::vector<std::unordered_set<std::string>> &tempFailedIds, std::set<ReadKey> &objectsNeedGetRemote,
        Status &lastRc, NotifyRemoteGetRspPb &rsp, const QueryMetaMap &queryMetas, uint64_t &migratedBytes,
        std::map<std::string, uint64_t> &unconfirmedObjectVersions,
        std::unordered_set<std::string> &failedConfirmationOwners,
        bool isSpill);

    void ClearNeedDeleteForMigratedObjects(const std::vector<std::string> &successIds,
                                           std::map<ReadKey, LockedEntity> &lockedEntries,
                                           const MigratedObjectIdentities &objectIdentities,
                                           const QueryMetaMap &queryMetas, bool isSpill);

    void CollectUnconfirmedVersions(const std::unordered_set<std::string> &unconfirmedIds,
                                    std::map<ReadKey, LockedEntity> &lockedEntries,
                                    std::map<std::string, uint64_t> &unconfirmedObjectVersions);

    static bool CanReuseUnconfirmedMigrationPayload(const ObjectMetaPb &meta, const LockedEntity &entry, bool isSpill);

    void ConfirmCopyMetaForNotifyRemoteGet(const std::vector<std::string> &dataSuccessIds,
                                           const QueryMetaMap &queryMetas, std::vector<std::string> &confirmedIds,
                                           std::unordered_set<std::string> &failedIds,
                                           std::unordered_set<std::string> &failedConfirmationOwners,
                                           bool isSpill);

    // Spill migration transfers primary ownership instead of publishing a cache replica.
    ReplacePrimaryOutcome ReplacePrimaryForNotifyRemoteGet(const std::vector<std::string> &successIds,
                                                           const QueryMetaMap &queryMetas, NotifyRemoteGetRspPb &rsp);

    // Failed spill ownership transfers retain needDelete and topology cleanup protection.
    void ReplacePrimaryAndPruneFailed(std::vector<std::string> &successIds, const QueryMetaMap &queryMetas,
                                      NotifyRemoteGetRspPb &rsp, std::map<ReadKey, LockedEntity> &lockedEntries,
                                      const MigratedObjectIdentities &objectIdentities, bool isSpill);

    master::ReplacePrimaryReqPb BuildReplacePrimaryReq(const std::vector<std::string> &objectKeys,
                                                       const std::string &sourceAddr,
                                                       const QueryMetaMap &queryMetas, bool allowRedirect);

    bool IsReplacePrimaryRedirectAdmitted(const HostPort &masterAddr, bool allowRedirect) const;

    void ReplacePrimaryForMasterGroup(const HostPort &masterAddr, const std::vector<std::string> &objectKeys,
                                      const std::string &sourceAddr, const QueryMetaMap &queryMetas,
                                      ReplacePrimaryOutcome &outcome, bool allowRedirect);

    bool ClassifyCopyMetaConfirmationResult(const master::CreateMultiCopyMetaRspPb &rsp, const Status &status,
                                            const std::vector<std::string> &objectKeys,
                                            std::vector<std::string> &confirmedIds,
                                            std::unordered_set<std::string> &failedIds);

    void FreeAndUnlockUnconfirmedNotifyRemoteGetObjects(const std::map<std::string, uint64_t> &objectVersions,
                                                        std::map<ReadKey, LockedEntity> &lockedEntries);

    void CleanupFailedRemoteGetMetas(const std::vector<std::list<GetObjectInfo>> &failedMetas,
                                     std::unordered_map<std::string, uint64_t> &failedKeyVersions);

    void UpdateNotifyRemoteGetRateLimit(const std::string &workerAddr, uint64_t migratedBytes,
                                        NotifyRemoteGetRspPb &rsp);

    void ReportUnattemptedObjects(const NotifyRemoteGetReqPb &req,
                                  const std::unordered_set<std::string> &attemptedObjectKeys,
                                  NotifyRemoteGetRspPb &rsp);

    Status CheckRemoteReadAdmission(const std::string &address, ReadTransportFallback fallback,
                                    bool &useFastTransport);

    void ReportRemoteReadOutcome(const std::string &address, const Status &status,
                                 const std::string &learnedFrom) const;
    void ReportRemoteReadOutcome(const std::string &address, const GetObjectRemoteRspPb &response,
                                 const std::string &learnedFrom) const;
    void ReportRemoteReadOutcome(const HostPort &peer, const GetObjectRemoteRspPb &response,
                                 const std::string &learnedFrom) const;
    void ReportRemoteReadOutcome(const std::string &address, const BatchGetObjectRemoteRspPb &response,
                                 const std::string &learnedFrom) const;
    Status ProcessRemoteReadResponse(const std::string &address, const GetObjectRemoteRspPb &response,
                                     const std::string &learnedFrom) const;

    struct SpillBatchWaiter : public butil::LinkNode<SpillBatchWaiter> {
        explicit SpillBatchWaiter(size_t limit) : maxActiveSlots(limit) {}
        const size_t maxActiveSlots;
        bthread::ConditionVariable changed;
    };
    void WakeNextSpillBatchLocked();

    bthread::Mutex spillBatchMutex_;
    butil::LinkedList<SpillBatchWaiter> spillBatchWaiters_;
    size_t activeSpillSlots_ = 0;

    std::shared_ptr<ThreadPool> memCpyThreadPool_{ nullptr };

    std::shared_ptr<ThreadPool> workerBatchThreadPool_{ nullptr };

    std::shared_ptr<ThreadPool> workerBatchQueryMetaThreadPool_{ nullptr };

    std::shared_ptr<ThreadPool> workerBatchRemoteGetThreadPool_{ nullptr };

    std::shared_ptr<ThreadPool> threadPool_{ nullptr };

    std::shared_ptr<const worker::RequestAuthenticator> requestAuthenticator_{ nullptr };

    HostPort localAddress_;
    WorkerOcServiceAppendImpl *appendService_{ nullptr };

    std::shared_ptr<MigrateDataRateController> rateController_;

    std::shared_ptr<PeerUbAdmission> ubAdmission_{ nullptr };

    std::shared_ptr<const UbHealthSummaryProvider> ubHealthSummaryProvider_;
    std::shared_ptr<const UbHealthSummaryApplyHook> remoteUbHealthSummaryObserver_;

    std::unique_ptr<AsyncUpdateLocationManager> asyncUpdateLocationManager_{ nullptr };

    Status GetPeerTransportApi(const HostPort &peer, std::shared_ptr<WorkerRemoteWorkerTransApi> &api);
    TbbTransportStubTable transportApiTable_;
};

}  // namespace object_cache
}  // namespace datasystem
#endif  // DATASYSTEM_OBJECT_CACHE_WORKER_SERVICE_GET_IMPL_H
