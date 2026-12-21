/**
 * Copyright (c) Huawei Technologies Co., Ltd. 2022. All rights reserved.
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
 * Description: Defines the worker worker service processing main class.
 */
#ifndef DATASYSTEM_WORKER_OC_WORKER_SERVICE_IMPL_H
#define DATASYSTEM_WORKER_OC_WORKER_SERVICE_IMPL_H

#include <functional>
#include "datasystem/common/perf/perf_manager.h"

#include "datasystem/common/object_cache/peer_ub_admission.h"
#include "datasystem/common/rdma/fast_transport_base.h"
#include "datasystem/common/rdma/rdma_util.h"
#include "datasystem/common/rdma/urma_send_lane.h"
#include "datasystem/cluster/membership/membership_endpoint_view.h"
#include "datasystem/cluster/runtime/control_backend_state.h"
#include "datasystem/protos/worker_object.irpc.pb.h"
#include "datasystem/protos/worker_object.service.rpc.pb.h"
#include "datasystem/protos/worker_object.brpc.pb.h"
#include "datasystem/worker/object_cache/obj_cache_shm_unit.h"
#include "datasystem/common/object_cache/shm_guard.h"

namespace datasystem {
namespace object_cache {
class WorkerOCServiceImpl;
class LocalHixlSources;
struct GetObjEntryParams;

class WorkerWorkerOCServiceImpl : public WorkerWorkerOCService, public IWorkerWorkerOCService {
public:
    using BackendObservationProvider = std::function<cluster::ControlBackendObservation()>;
    using CoordinationAvailabilityProvider = std::function<bool()>;

    /**
     * @brief Construct WorkerWorkerOCServiceImpl.
     * @param[in] clientSvc The implementation of worker service.
     * @param[in] membership Read-only topology membership view.
     * @param[in] coordinationAvailable Callback used by the legacy synchronous coordination-health RPC.
     * @param[in] backendObservationProvider Callback returning cached local backend evidence for bounded peer probes.
     */
    WorkerWorkerOCServiceImpl(std::shared_ptr<datasystem::object_cache::WorkerOCServiceImpl> clientSvc,
                              const cluster::MembershipEndpointView &membership,
                              CoordinationAvailabilityProvider coordinationAvailable,
                              BackendObservationProvider backendObservationProvider);

    ~WorkerWorkerOCServiceImpl() override;

    /**
     * @brief Initialize the WorkerOCMasterServiceApi Object(include rpc channel).
     * @return Status of the call.
     */
    Status Init() override;

    /**
     * @brief Get object data from remote worker and load data from disk if necessary.
     * @param [in] serverApi The WriterReader in server side which holds unary rpc socket.
     * @return Status of the call.
     */
    Status GetObjectRemote(
        std::shared_ptr<::datasystem::ServerUnaryWriterReader<GetObjectRemoteRspPb, GetObjectRemoteReqPb>> serverApi)
        override;

    /**
     * @brief Get object data from remote worker and load data from disk if necessary.
     * @param[in] req Remote get request.
     * @param[out] rsp Remote get response.
     * @param[out] payload Out payloads.
     * @return Status of the call.
     */
    Status GetObjectRemote(GetObjectRemoteReqPb &req, GetObjectRemoteRspPb &rsp, std::vector<RpcMessage> &payload);

    /**
     * @brief Check Coordinator state.
     * @param[in] req Check Coordinator state request.
     * @param[out] rsp Check Coordinator state response.
     * @return Status of the call.
     */
    Status CheckCoordinatorState(const CheckCoordinatorStateReqPb &req, CheckCoordinatorStateRspPb &rsp) override;

    /**
     * @brief Get cluster state.
     * @param[in] req Get cluster state request.
     * @param[out] rsp Get cluster state response.
     * @return Status of the call.
     */
    Status GetClusterState(const GetClusterStateReqPb &req, GetClusterStateRspPb &rsp) override;

    // Return published sizes and per-key status for locally readable objects.
    Status QueryObjectInfo(const QueryObjectInfoReqPb &req, QueryObjectInfoRspPb &rsp) override;

    /**
     * @brief Get peer-observed hash ring from the local worker service.
     * @param[in] req Hash-ring request.
     * @param[out] rsp Hash-ring response.
     * @return Status of the call.
     */
    Status GetPeerHashRing(const GetHashRingReqPb &req, GetHashRingRspPb &rsp) override;

    Status QueryUbPortHealth(const QueryUbPortHealthReqPb &req, QueryUbPortHealthRspPb &rsp) override;

    /**
     * @brief Migrate data when scale down happen.
     * @param[in] req Migrate data request.
     * @param[out] rsp Migrate data response.
     * @param[in] payloads Payloads.
     * @return Status of the call.
     */
    Status MigrateData(const MigrateDataReqPb &req, MigrateDataRspPb &rsp,
                       std::vector<::datasystem::RpcMessage> payloads) override;

    /**
     * @brief Get batch of object data from remote worker and load data from disk if necessary.
     * @param [in] serverApi The WriterReader in server side which holds unary rpc socket.
     * @return Status of the call.
     */
    Status BatchGetObjectRemote(
        std::shared_ptr<::datasystem::ServerUnaryWriterReader<BatchGetObjectRemoteRspPb, BatchGetObjectRemoteReqPb>>
            serverApi) override;

    /**
     * @brief Migrate data by triggering remote get during voluntary scale down.
     * @param[in] req rpc request.
     * @param[out] rsp rpc response.
     * @return Status of the call.
     */
    Status NotifyRemoteGet(const NotifyRemoteGetReqPb &req, NotifyRemoteGetRspPb &rsp) override;

private:
    static Status CheckRemoteGetWriteTarget(PeerUbAdmission *ubAdmission, const HostPort &localWorker,
                                            const HostPort &remotePeer);
    static void RecordProviderUbWriteFailure(const GetObjectRemoteReqPb &req, const Status &status,
                                             const HostPort &operatorWorker, GetObjectRemoteRspPb &rsp,
                                             const UrmaWriteFailure *failure = nullptr,
                                             PeerUbAdmission *ubAdmission = nullptr);
    static bool TryEncodeProviderUbFailureResponse(const Status &status, GetObjectRemoteRspPb &rsp);

    struct AggregateInfo {
        bool canBatchHandler = false;
        std::vector<uint64_t> batchReqSize;
        std::vector<uint64_t> batchSizes;
        std::vector<uint64_t> batchStartIndex;
    };

    struct AggregateMemory {
        std::shared_ptr<ShmUnit> batchShmUnit = nullptr;
        uint64_t batchCursor = 0;
        std::vector<LocalSgeInfo> localSgeInfos;
        std::vector<RpcMessage> fallbackPayloads;  // store the rpc message for fallback in batch handler
    };

    using BatchEventPayload =
        std::pair<uint64_t, std::pair<std::vector<uint64_t>, std::vector<RpcMessage>>>;

    enum class HitSource { kNone, kMemory, kDisk };

    struct ParallelRes {
        std::vector<GetObjectRemoteRspPb> respPbs;
        google::protobuf::RepeatedPtrField<HixlSourcePb> hixlSources;
        std::vector<BatchEventPayload> kps;
        std::vector<RpcMessage> fallbackPayloads;
        std::vector<Status> fallbackStatuses;
        std::vector<uint64_t> eventKeys;
        // One entry per respPbs, same order: hits staged by client data-plane sub-requests,
        // collected by MergeParallelBatchGetResult and committed by the RPC layer after delivery.
        std::vector<HitSource> pendingHits;
        uint64_t subIndex = 0;
    };

    struct BatchWaitContext {
        const BatchGetObjectRemoteReqPb &req;
        ParallelRes &parallelResult;
        BatchEventPayload &eventPayload;
        BatchGetObjectRemoteRspPb &rsp;
        std::vector<RpcMessage> &payload;
        uint64_t &responseIndex;
        uint64_t coveredResponseCount;
        const Status &fallbackStatus;
    };

    struct BatchRh2dContext {
        enum class UrmaTransportMode {
            DEFAULT,
            SHARED_LANE,
            TCP_FALLBACK,
        };

        bool prepared = false;
        int32_t devId = -1;
        const HixlReaderPb *hixlReader = nullptr;
        LocalHixlSources *hixlSources = nullptr;
        // A remote Get RPC may be pinned to TCP before object processing. Batch Get may instead own one shared lane.
        // TCP_FALLBACK prevents single, per-object, and aggregate paths from attempting URMA again.
        UrmaTransportMode urmaTransportMode = UrmaTransportMode::DEFAULT;
        std::shared_ptr<UrmaSendLaneLease> sendLaneLease;
        Status urmaFallbackStatus;
        const char *urmaFallbackName = "UrmaSendLaneAcquire";

        bool IsUrmaTcpFallback() const
        {
            return urmaTransportMode == UrmaTransportMode::TCP_FALLBACK;
        }
    };

    Status ProcessSingleGetObjectRemote(GetObjectRemoteReqPb &req, GetObjectRemoteRspPb &rsp,
                                        std::vector<RpcMessage> &payload, BatchRh2dContext *transportContext,
                                        bool fromClientRead, HitSource &pendingHit);

    struct RemoteGetRpcExecutionContext {
        Timer &timer;
        PerfPoint &point;
        bool &wasRequestRead;
    };

    Status ProcessGetObjectRemoteRpc(
        const std::shared_ptr<::datasystem::ServerUnaryWriterReader<GetObjectRemoteRspPb, GetObjectRemoteReqPb>>
            &serverApi,
        GetObjectRemoteReqPb &req, GetObjectRemoteRspPb &rsp, std::vector<RpcMessage> &payload,
        RemoteGetRpcExecutionContext &executionContext);

    Status ProcessBatchGetObjectRemoteRpc(
        const std::shared_ptr<
            ::datasystem::ServerUnaryWriterReader<BatchGetObjectRemoteRspPb, BatchGetObjectRemoteReqPb>> &serverApi,
        BatchGetObjectRemoteReqPb &req, BatchGetObjectRemoteRspPb &rsp, std::vector<RpcMessage> &payload,
        RemoteGetRpcExecutionContext &executionContext);

    Status PrepareUrmaWrite(const GetObjectRemoteReqPb &req, BatchRh2dContext &context);

    Status PrepareSingleGetObjectRemoteReq(const GetObjectRemoteReqPb &req,
                                           BatchRh2dContext &transportContext);

    /**
     * @brief Commit one staged hit source into the hit_info counters.
     * @param[in] source Staged hit source; kNone is a no-op.
     */
    static void CommitHitInfo(HitSource source);

    /**
     * @brief Load object data in remote get provider mode.
     * @param[in] req Pb Request for RemoteGet rpc.
     * @param[out] rsp Pb Response for RemoteGet rpc.
     * @param[out] outPayload Payload buffers.
     * @param[in] blocking Whether to blocking wait for the urma_write to finish.
     * @param[out] keys The new request id to wait for if not blocking.
     * @param[in] fromClientRead Whether the read is a client data-plane read; in-process callers (e.g. the
     * master QueryMeta inline pull, which also sets try_lock) must pass false to keep hit_info unchanged.
     * @param[out] pendingHit Receives the staged hit source when the read counts; the RPC layer commits
     * it only after the response is delivered, so delivery failures leave hit_info unchanged.
     * @param[in] batchPtr Batch ptr, default is nullptr means not in aggregate path.
     * @param[in] batchRootInfo The common root info for batched requests.
     * @return Status of the call.
     */
    Status GetObjectRemoteImpl(const GetObjectRemoteReqPb &req, GetObjectRemoteRspPb &rsp,
                               std::vector<RpcMessage> &outPayload, bool blocking, std::vector<uint64_t> &eventKeys,
                               bool fromClientRead, HitSource &pendingHit, std::shared_ptr<AggregateMemory> batchPtr,
                               RemoteH2DRootInfoPb *batchRootInfo = nullptr, Status *fallbackStatus = nullptr,
                               BatchRh2dContext *batchRh2dContext = nullptr);

    // Capture the local Append snapshot and release the entry read lock before transferring its data.
    Status ReadAppendObject(const GetObjectRemoteReqPb &req, GetObjectRemoteRspPb &rsp,
                            std::vector<RpcMessage> &payload, BatchRh2dContext *batch, SafeObjType &lockedEntry,
                            bool standardRead);
    // Write from the pinned snapshot under the existing batch lane and UB admission.
    Status WriteAppendObjectToUb(const GetObjectRemoteReqPb &req, const GetObjEntryParams &params,
                                 GetObjectRemoteRspPb &rsp, BatchRh2dContext *batch);

    Status FillHixlReadLocation(const std::string &objectKey, const HixlReaderPb &reader,
                                LocalHixlSources *batchSources, bool writeLocked, SafeObjType &entry,
                                GetObjectRemoteRspPb &rsp);

    Status LoadPayloadAndFillResponse(const GetObjectRemoteReqPb &req, GetObjectRemoteRspPb &rsp, SafeObjType &entry,
                                      std::vector<RpcMessage> &outPayload, const std::string &objectKey,
                                      uint64_t offset, uint64_t size, bool blocking, std::vector<uint64_t> &eventKeys,
                                      const std::shared_ptr<AggregateMemory> &batchPtr,
                                      RemoteH2DRootInfoPb *batchRootInfo, BatchRh2dContext *batchRh2dContext,
                                      Status *fallbackStatus, bool isFastTransportEnabled, bool isUrmaFastTransport,
                                      bool isPipelineH2DRequest, PerfPoint &batchImplPoint);

    /**
     * @brief Load a spilled object for the regular remote-get path.
     * @param[in] objectKey Object key.
     * @param[out] outPayload Payload buffers loaded from spill storage.
     * @param[in] objKv Object read range.
     * @param[in,out] point Remote-get performance point.
     * @return K_OK on success; the error code otherwise.
     */
    Status LoadSpilledObjectData(const std::string &objectKey, std::vector<RpcMessage> &outPayload,
                                 const ReadObjectKV &objKv, PerfPoint &point);

    /**
     * @brief Fill a successful remote-get response and finish its performance records.
     * @param[out] rsp Remote-get response.
     * @param[in] entry Object entry returned by the read path.
     * @param[in,out] loadDataPoint Object-load performance point.
     * @param[in,out] batchImplPoint Remote-get implementation performance point.
     */
    void FillGetObjectRemoteResponse(GetObjectRemoteRspPb &rsp, const SafeObjType &entry, PerfPoint &loadDataPoint,
                                     PerfPoint &batchImplPoint);

    Status LockEntryForRemoteGet(const std::string &objectKey, bool tryLock, uint64_t version,
                                 std::shared_ptr<SafeObjType> &safeEntry);

    /**
     * @brief Lock the entry for a remote get and append the "RemoteLockEntry" time-cost breakdown.
     * @param[in] objectKey The object key.
     * @param[in] tryLock Try lock object or not.
     * @param[in] version Expected object version.
     * @param[out] safeEntry The locked safe object entry.
     * @return Status of the call.
     */
    Status LockEntryForRemoteGetWithTiming(const std::string &objectKey, bool tryLock, uint64_t version,
                                           std::shared_ptr<SafeObjType> &safeEntry);

    Status CheckFastTransportSize(const SafeObjType &entry, uint64_t expectedDataSize, const std::string &objectKey,
                                  bool isFastTransportEnabled, GetObjectRemoteRspPb &rsp);

    Status WriteViaFastTransport(const GetObjectRemoteReqPb &req, GetObjectRemoteRspPb &rsp, SafeObjType &entry,
                                 std::shared_ptr<ShmUnit> shmUnit, uint64_t localSegAddress, uint64_t localSegSize,
                                 uint64_t offset, uint64_t size, bool blocking, std::vector<uint64_t> &eventKeys,
                                 const std::shared_ptr<AggregateMemory> &batchPtr, bool isFastTransportEnabled,
                                 bool isPipelineH2DRequest, BatchRh2dContext *batchRh2dContext,
                                 Status &fastTransportStatus, std::string &fastTransportName);

    Status HandlePayloadFallback(const GetObjectRemoteReqPb &req, GetObjectRemoteRspPb &rsp, SafeObjType &entry,
                                 std::vector<RpcMessage> &outPayload, ShmGuard &shmGuard,
                                 std::shared_ptr<ShmUnit> shmUnit, Status &fastTransportStatus,
                                 const std::string &fastTransportName,
                                 const std::string &objectKey, bool isFastTransportEnabled,
                                 bool isUrmaFastTransport,
                                 bool isPipelineH2DRequest, bool blocking,
                                 const std::shared_ptr<AggregateMemory> &batchPtr, Status *fallbackStatus,
                                 RemoteH2DRootInfoPb *batchRootInfo, BatchRh2dContext *batchRh2dContext,
                                 const ReadObjectKV &objKv, uint64_t localSegAddress, uint64_t localSegSize);

    Status ProcessFallbackTrackError(const Status &rc, const Status &fastTransportStatus, bool blocking,
                                     Status *fallbackStatus, bool &canPrepareFallbackPayload,
                                     const std::string &objectKey);

    /**
     * @brief Helper function to GetObjectRemote, but specialized for the batch get path.
     * @param[in] subIndex Sub slot index of the parallel list.
     * @param[in] req Remote get sub request.
     * @param[out] rsp Remote get response.
     * @param[out] payload Out payloads.
     * @param[out] keys The request id to wait for if not blocking.
     * @param[out] parallelRes Parallel result.
     * @param[in] batchPtr Batch ptr, default is nullptr means not in aggregate path.
     * @return Status of the call.
     */
    Status GetObjectRemoteBatchWrite(uint32_t subIndex, const GetObjectRemoteReqPb &req, BatchGetObjectRemoteRspPb &rsp,
                                     std::vector<ParallelRes> &parallelRes,
                                     std::shared_ptr<AggregateMemory> batchPtr = nullptr,
                                     BatchRh2dContext *batchRh2dContext = nullptr);

    /**
     * @brief Helper function to BatchGetObjectRemote to process batched requests and wait fast transport events.
     * @param[in] req Remote get batch request.
     * @param[out] rsp Remote get batch response.
     * @param[out] payload Out payloads.
     * @param[out] stagedHits Hit sources staged per response, same order as rsp.responses(); the RPC
     * layer commits them after the response is delivered.
     * @return Status of the call.
     */
    Status BatchGetObjectRemoteImpl(BatchGetObjectRemoteReqPb &req, BatchGetObjectRemoteRspPb &rsp,
                                    std::vector<RpcMessage> &payload, std::vector<HitSource> &stagedHits,
                                    BatchRh2dContext &batchTransportContext);

    /**
     * @brief Prepare and validate a batch remote get request before execution.
     * @param[in, out] req Remote get batch request.
     * @param[out] batchTransportContext Request-level transport decision made before connection and lane acquisition.
     * @return Status of the call.
     */
    Status PrepareBatchGetObjectRemoteReq(BatchGetObjectRemoteReqPb &req,
                                          BatchRh2dContext &batchTransportContext);

    /**
     * @brief Merge parallel batch get results to final response and payload.
     * @param[in] req Remote get batch request.
     * @param[in, out] parallelRes Parallel result list.
     * @param[out] rsp Remote get batch response.
     * @param[out] payload Out payloads.
     * @param[out] stagedHits Hit sources collected in response order for the RPC layer to commit.
     * @return Status of the call.
     */
    Status MergeParallelBatchGetResult(const BatchGetObjectRemoteReqPb &req, std::vector<ParallelRes> &parallelRes,
                                       BatchGetObjectRemoteRspPb &rsp, std::vector<RpcMessage> &payload,
                                       std::vector<HitSource> &stagedHits);

    /**
     * @brief Commit staged hits for successful responses (error.code == K_OK; success responses do
     * carry an error sub-message holding K_OK); called after the batch response is delivered so
     * local delivery failures leave hit_info unchanged.
     * @param[in] rsp Remote get batch response holding the final per-key status.
     * @param[in] stagedHits Staged hit sources, aligned with rsp.responses().
     */
    static void CommitPendingHits(const BatchGetObjectRemoteRspPb &rsp, const std::vector<HitSource> &stagedHits);

    /**
     * @brief Set the same transport failure on every response covered by one batch event.
     * @param[in, out] rsp Remote get batch response.
     * @param[in] begin First affected response index.
     * @param[in] count Number of affected responses.
     * @param[in] status Transport failure to propagate.
     */
    static void SetBatchResponseError(BatchGetObjectRemoteRspPb &rsp, uint64_t begin, uint64_t count,
                                      const Status &status);

    void RecordBatchProviderFailure(BatchWaitContext &context, const Status &status,
                                    const UrmaWriteFailure &failure);
    static void MoveBatchFallbackPayload(BatchWaitContext &context);
    Status HandleBatchWaitFailure(BatchWaitContext &context, Status &status, const UrmaWriteFailure &failure);
    Status WaitFastTransportAndFallback(BatchWaitContext &context);

    /**
     * @brief Helper function to BatchGetObjectRemote to process requests in parallel.
     * @param[in] req Remote get batch request.
     * @param[out] rsp Remote get batch response.
     * @param[out] payload Out payloads.
     * @param[out] keys The request id to wait for if not blocking.
     * @param[out] lastRc The last try-again status seen during parallel processing.
     * @return Status of the call.
     */
    Status ParallelBatchGetObject(BatchGetObjectRemoteReqPb &req, BatchGetObjectRemoteRspPb &rsp,
                                  std::vector<ParallelRes> &parallelRes, const BatchRh2dContext &batchTransportContext);

    /**
     * @brief Helper function to BatchGetObjectRemote to prepare the aggregate info.
     * @param[in] req Remote get request.
     * @param[out] info Aggregated info.
     * @return Status of the call.
     */
    Status PrepareAggregateMemory(BatchGetObjectRemoteReqPb &req, AggregateInfo &info);

    /**
     * @brief Helper function to BatchGetObjectRemote to send the aggregate memory without merge small data in remote
     * node.
     * @param[in] subIndex Sub slot index of the parallel list.
     * @param[in] info Aggregated info.
     * @param[in] batchPtr Batch ptr, default is nullptr means not in aggregate path.
     * @param[out] parallelRes Parallel result.
     * @param[in] req Remote get request.
     * @return Status of the call.
     */
    Status GatherWrite(uint64_t subIndex, AggregateInfo &info, std::shared_ptr<AggregateMemory> aggregatedMem,
                       std::vector<ParallelRes> &parallelRes, BatchGetObjectRemoteReqPb &req,
                       const std::shared_ptr<UrmaSendLaneLease> &sendLaneLease);
    static void ApplyGatherWriteFailure(ParallelRes &result, uint64_t requestCount, const Status &status);

    /**
     * @brief Helper function pre-process and then trigger GetObjectRemoteImpl.
     * @param[in] req Remote get request.
     * @param[out] rsp Remote get response.
     * @param[out] payload Out payloads.
     * @param[in] blocking Whether to blocking wait for the urma_write to finish.
     * @param[out] keys The request id to wait for if not blocking.
     * @param[in] fromClientRead Whether the read is a client data-plane read; in-process callers (e.g. the
     * master QueryMeta inline pull, which also sets try_lock) must pass false to keep hit_info unchanged.
     * @param[in] batchPtr Batch ptr, default is nullptr means not in aggregate path.
     * @param[in] batchRootInfo The common root info for batched requests.
     * @return Status of the call.
     */
    Status GetObjectRemoteHandler(const GetObjectRemoteReqPb &req, GetObjectRemoteRspPb &rsp,
                                  std::vector<RpcMessage> &payload, bool blocking, std::vector<uint64_t> &eventKeys,
                                  bool fromClientRead, HitSource &pendingHit,
                                  std::shared_ptr<AggregateMemory> batchPtr,
                                  RemoteH2DRootInfoPb *batchRootInfo = nullptr, Status *fallbackStatus = nullptr,
                                  BatchRh2dContext *batchRh2dContext = nullptr);

    /**
     * @brief Get the safe object entry.
     * @param[in] objectKey The object key.
     * @param[in] tryLock Try lock object or not.
     * @param[in] version Expected object version.
     * @param[out] safeEntry The safe object entry.
     */
    Status GetSafeObjectEntry(const std::string &objectKey, bool tryLock, uint64_t version,
                              std::shared_ptr<SafeObjType> &safeEntry);

    /**
     * @brief Establish P2P Communicator connection and also fill in the segment info.
     * @param[in] commId The client communicator uuid for unique connection.
     * @param[in] localSegAddress The local segment address.
     * @param[in] localSegSize The local segment size.
     * @param[in] shmUnit The object shared memory unit.
     * @param[in] metadataSize The metadata size of the object.
     * @param[out] rsp The remote get response.
     * @param[in] batchRootInfo The common root info for batched requests.
     */
    Status EstablishConnAndFillSeg(const std::string &commId, const uint64_t &localSegAddress,
                                   const uint64_t &localSegSize, std::shared_ptr<ShmUnit> shmUnit,
                                   uint64_t metadataSize, GetObjectRemoteRspPb &rsp,
                                   RemoteH2DRootInfoPb *batchRootInfo = nullptr,
                                   BatchRh2dContext *batchRh2dContext = nullptr);

    Status PrepareBatchRh2dContext(const GetObjectRemoteReqPb &req, BatchRh2dContext &batchRh2dContext);

    /**
     * @brief Check if the fast transport connection is stable.
     * @param[in] req Remote get request with one key.
     * @return Status of the call.
     */
    Status CheckConnectionStable(const GetObjectRemoteReqPb &req, const std::string &instanceId);

    /**
     * @brief Send the remote get payload based on the response data source.
     * @param[in] serverApi The server side WriterReader holding the unary rpc socket.
     * @param[in] rsp Remote get response carrying the data source selector.
     * @param[in] payload Payload to send when data source is DATA_IN_PAYLOAD.
     * @return Status of the call.
     */
    Status SendGetObjectRemotePayload(
        std::shared_ptr<::datasystem::ServerUnaryWriterReader<GetObjectRemoteRspPb, GetObjectRemoteReqPb>> serverApi,
        const GetObjectRemoteRspPb &rsp, std::vector<RpcMessage> &payload);

    std::shared_ptr<datasystem::object_cache::WorkerOCServiceImpl> ocClientWorkerSvc_;
    const cluster::MembershipEndpointView &membership_;
    CoordinationAvailabilityProvider coordinationAvailable_;
    BackendObservationProvider backendObservationProvider_;
    std::shared_ptr<ThreadPool> communicatorThreadPool_{ nullptr };
};
}  // namespace object_cache
}  // namespace datasystem
#endif  // DATASYSTEM_WORKER_OC_WORKER_SERVICE_IMPL_H
