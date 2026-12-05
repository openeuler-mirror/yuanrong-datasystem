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
 * Description: Defines the worker service processing publish process.
 */

#ifndef DATASYSTEM_OBJECT_CACHE_WORKER_SERVICE_PUBLISH_IMPL_H
#define DATASYSTEM_OBJECT_CACHE_WORKER_SERVICE_PUBLISH_IMPL_H

#include <chrono>
#include <deque>
#include <future>
#include <mutex>
#include <unordered_map>
#include <unordered_set>
#include <vector>

#include "datasystem/worker/authenticate.h"
#include "datasystem/common/log/latency_phase.h"
#include "datasystem/common/object_cache/object_bitmap.h"
#include "datasystem/common/rpc/rpc_message.h"
#include "datasystem/common/util/thread_pool.h"
#include "datasystem/protos/object_posix.pb.h"
#include "datasystem/utils/status.h"
#include "datasystem/worker/object_cache/async_send_manager.h"
#include "datasystem/worker/object_cache/service/worker_oc_service_crud_common_api.h"
#include "datasystem/worker/object_cache/service/worker_oc_service_append_impl.h"

namespace datasystem {
namespace object_cache {

class WorkerOcServicePublishImpl : public WorkerOcServiceCrudCommonApi {
public:
    /**
     * @brief Construct WorkerOcServicePublishImpl.
     * @param[in] initParam The parameter used to init WorkerOcServiceCrudCommonApi.
     * @param[in] memCpyThreadPool Used to copy data to memory.
     * @param[in] requestAuthenticator Used to authenticate worker requests.
     * @param[in] localAddress The local worker address.
     */
    WorkerOcServicePublishImpl(WorkerOcServiceCrudParam &initParam, std::shared_ptr<ThreadPool> memCpyThreadPool,
                               std::shared_ptr<const worker::RequestAuthenticator> requestAuthenticator,
                               HostPort &localAddress);

    /**
     * @brief Handle Put/Publish request from the client.
     * @param[in] req The rpc request protobuf.
     * @param[out] resp The rpc response protobuf.
     * @param[in] payloads The rpc request payload.
     * @return K_OK on success; the error code otherwise.
     */
    Status Publish(const PublishReqPb &req, PublishRspPb &resp, std::vector<RpcMessage> &payloads);

    // Bind the shared Append service to this handler at worker initialization.
    void SetAppendService(WorkerOcServiceAppendImpl &service)
    {
        appendService_ = &service;
    }

private:
    WorkerOcServiceAppendImpl *appendService_ = nullptr;

    struct MetadataOwnerProbe {
        HostPort owner;
        std::string objectKey;
        std::shared_ptr<worker::WorkerMasterApiManagerBase<worker::WorkerMasterOCApi>> apiManager;
        std::function<void(const HostPort &, const std::string &, const Status &)> observer;
        std::function<std::string(const HostPort &)> memberIdResolver;
        std::string sourceAddress;
    };

    struct PublishParams {
        const ObjectLifeState lifeState;
        const std::vector<std::string> &nestedObjectKeys;
        bool isRetry = false;
        uint32_t ttlSecond;
        int existence;
    };

    /**
     * @brief The implementation of Publish.
     * @param[in] req The rpc request protobuf.
     * @param[out] resp The rpc response protobuf.
     * @param[in] payloads The rpc request payload.
     * @return K_OK on success; the error code otherwise.
     */
    Status PublishImpl(const PublishReqPb &req, PublishRspPb &resp, std::vector<RpcMessage> &payloads);

    /**
     * @brief Reserve/get and lock a object from ObjectTable and publish it.
     * @param[in] objectKey The object key.
     * @param[in] req Publish request meta.
     * @param[in] clientId Client id.
     * @param[in] shmUnitId Shm id used by client.
     * @param[in] nestedObjectKeys Objects that depend on objectKey.
     * @param[in] payloads The object data to be saved.
     * @param[out] future Async send future if write back to L2 cache, can't get during entry locked.
     * @return Status of the call.
     */
    Status PublishObjectWithLock(const std::string &objectKey, const PublishReqPb &req, const ClientKey &clientId,
                                 const ShmKey &shmUnitId, const std::vector<std::string> &nestedObjectKey,
                                 std::vector<RpcMessage> &payloads, std::future<Status> &future);

    /**
     * @brief Verify the validity of the object release.
     * @param[in] req Publish request meta.
     * @param[in] safeObj The object to be published.
     * @return Status of the call.
     */
    static Status VertifyObjectReleaseValidity(const PublishReqPb &req, const SafeObjType &safeObj);

    /**
     * @brief Prepare entry for immediate PublishObject call. Include set/update object entry,
     * allocate/get shared memory, and set params in entry.
     * @param[in] req Publish request meta.
     * @param[in] clientId Client id.
     * @param[in] shmUnitId Shm id used by client.
     * @param[in/out] objectKV The object to be published and its corresponding objectKey.
     * @return Status of the call.
     */
    Status PrepareForPublish(const PublishReqPb &req, const ClientKey &clientId, const ShmKey &shmUnitId,
                             ObjectKV &objectKV);

    /**
     * @brief Construct the create metadata request sent to master.
     * @param[in] objectKV The object to be published.
     * @param[in] params The publish parameters.
     * @param[out] metaReq The request sent to master.
     */
    void ConstructCreateMetaRequest(const ObjectKV &objectKV, const PublishParams &params,
                                    master::CreateMetaReqPb &metaReq) const;

    void ConstructUpdateMetaRequest(const ObjectKV &objectKV, const PublishParams &params,
                                    master::UpdateMetaReqPb &metaReq) const;

    /**
     * @brief Create a new object metadata to master.
     * @param[in] objectKV The object to be published and its corresponding objectKey.
     * @param[in] params The params of Publish request.
     * @param[out] version The new version from master.
     * @return Status of the call.
     */
    Status CreateMetadataToMaster(const ObjectKV &objectKV, const PublishParams &params, uint64_t &version);

    /**
     * @brief Updates the metadata of a specified object in the master.
     * @param[in] objectKV The object to be published, and its corresponding objectKey.
     * @param[in] params The params of Publish request.
     * @param[out] version The new version from master.
     * @return Status of the call.
     */
    Status UpdateMetadataToMaster(const ObjectKV &objectKV, const PublishParams &params, uint64_t &version);

    Status CheckMasterRpcBudget(const std::string &objectKey);
    Status RequestingToMasterCore(ObjectKV &objectKV, const PublishParams &params);
    void ProbeMetadataOwnerAfterDeadlineGate(const std::string &objectKey);
    bool EnqueueMetadataOwnerProbe(const HostPort &owner, const std::string &objectKey,
                                   std::chrono::steady_clock::time_point now);
    void DrainMetadataOwnerProbes() noexcept;
    static void RunMetadataOwnerProbe(const MetadataOwnerProbe &probe) noexcept;

    /**
     * @brief Finalize latency trace after a worker-to-master RPC call.
     * @param[in] endKey The latency tick key for the RPC end.
     * @param[in] config The server latency trace config.
     * @param[in] traceEnabled Whether latency trace is enabled.
     * @param[in] rsp The master RPC response (for downstream phase merge).
     * @param[in] objectKey The object key for slow log.
     * @param[in] rpcUs The RPC elapsed time in microseconds.
     * @param[in] rc The RPC status code for slow log.
     * @param[in] workerMasterApi The worker-master API for log address.
     * @param[in] operationName The operation name for slow log (e.g. "CreateMeta" or "UpdateMeta").
     */
    template <typename RspPb>
    void FinalizeMasterRpcLatency(LatencyTickKey endKey, const LatencyTraceConfig &config, bool traceEnabled,
                                  const RspPb &rsp, const std::string &objectKey, uint64_t rpcUs, const Status &rc,
                                  const std::shared_ptr<worker::WorkerMasterOCApi> &workerMasterApi,
                                  const std::string &operationName)
    {
        if (traceEnabled) {
            Trace::Instance().AddLatencyTick(endKey);
        }
        SLOW_LOG_IF_OR_VLOG(INFO, config.rpcSlowerThanUs > 0 && rpcUs >= config.rpcSlowerThanUs, 1,
            AppendSrcDstForLog(
                FormatString("[Set] %s RPC done, objectKey: %s, costUs: %zu, rc: %s", operationName,
                             objectKey, rpcUs, rc.ToString()),
                localAddress_.ToString(), workerMasterApi->GetHostPort()));
        if (traceEnabled && rsp.latency_phase_us_size() > 0) {
            std::vector<uint32_t> phases(rsp.latency_phase_us().begin(), rsp.latency_phase_us().end());
            MergeDecodedPhasesToTrace(phases, rsp.latency_tick_dropped_count());
        }
    }

    /**
     * @brief Create or update metadata to master, object will be unlocked during requesting master.
     * @param[in] objectKV Safe object entry and its corresponding objectKey.
     * @param[in] params Publishing parameters.
     * @return Status of the call.
     */
    Status RequestingToMaster(ObjectKV &objectKV, const PublishParams &params);

    /**
     * @brief Rollback after publishing failure
     * @param[in] objectKV Safe object entry and its corresponding objectKey.
     * @return Status of the call.
     */
    Status RollbackPublishFailure(ObjectKV &objectKV);

    /**
     * @brief Publish a newly created or updated object. This function will publish entry and save data to cache.
     * @param[in/out] objectKV The object to be published and its corresponding id.
     * @param[in] params Publish parameters.
     * @param[out] payloads Payloads for non-shared-memory cases.
     * @return Status of the call.
     */
    Status PublishObject(ObjectKV &objectKV, const PublishParams &params, std::vector<RpcMessage> &payloads);

    /**
     * @brief Try to delete Obj from Eviction list and spill file.
     * @param[in] objectKV Safe object entry and its corresponding objectKey.
     * @param[in] isInsert Indicates whether this object were inserted.
     * @return Status of the call.
     */
    Status TryDeleteObjFromEvictionAndSpillFile(ObjectKV &objectKV, bool isInsert);

    std::shared_ptr<ThreadPool> memCpyThreadPool_{ nullptr };

    std::mutex metadataOwnerProbeMutex_;
    std::unordered_map<std::string, std::chrono::steady_clock::time_point> metadataOwnerProbeAt_;
    std::deque<MetadataOwnerProbe> metadataOwnerProbeQueue_;
    std::unordered_set<std::string> metadataOwnerProbesPending_;
    bool metadataOwnerProbeDrainScheduled_{ false };

    std::shared_ptr<const worker::RequestAuthenticator> requestAuthenticator_{ nullptr };

    HostPort &localAddress_;

    ThreadPool metadataOwnerProbeThreadPool_;
};

}  // namespace object_cache
}  // namespace datasystem
#endif  // DATASYSTEM_OBJECT_CACHE_WORKER_SERVICE_PUBLISH_IMPL_H
