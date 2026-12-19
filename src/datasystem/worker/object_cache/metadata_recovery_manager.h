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
 * Description: Manager for worker-side metadata recovery.
 */
#ifndef DATASYSTEM_WORKER_OBJECT_CACHE_METADATA_RECOVERY_MANAGER_H
#define DATASYSTEM_WORKER_OBJECT_CACHE_METADATA_RECOVERY_MANAGER_H

#include <cstddef>
#include <cstdint>
#include <functional>
#include <memory>
#include <sstream>
#include <string>
#include <unordered_map>
#include <vector>

#include "datasystem/common/object_cache/object_append_state.h"
#include "datasystem/common/object_cache/object_base.h"
#include "datasystem/common/util/net_util.h"
#include "datasystem/common/util/status_helper.h"
#include "datasystem/protos/master_object.pb.h"
#include "datasystem/protos/worker_object.pb.h"
#include "datasystem/worker/metadata_route_resolver.h"
#include "datasystem/worker/object_cache/object_kv.h"
#include "datasystem/worker/object_cache/worker_oc_eviction_manager.h"
#include "datasystem/worker/object_cache/worker_master_oc_api.h"
#include "datasystem/worker/worker_master_api_manager_base.h"

namespace datasystem {
namespace object_cache {
class MetaDataRecoveryManager {
public:
    struct RecoverySummary {
        Status status = Status::OK();
        size_t requestedCount{ 0 };
        size_t groupedMasterCount{ 0 };
        size_t recoveredCount{ 0 };
        std::vector<std::string> failedIds;
    };

    struct ClusterAccess {
        std::function<Status(const HostPort &)> checkConnection;
    };

    using RecoveredContentSaver =
        std::function<Status(const ObjectMetaPb &, const std::shared_ptr<std::stringstream> &,
                             const std::shared_ptr<SafeObjType> &)>;

    MetaDataRecoveryManager(
        const HostPort &localAddress, const std::shared_ptr<ObjectTable> &objectTable, ClusterAccess clusterAccess,
        const std::shared_ptr<worker::WorkerMasterApiManagerBase<worker::WorkerMasterOCApi>> &workerMasterApiManager,
        const worker::MetadataRouteResolver &metadataRoute, uint64_t metadataSize = 0,
        const std::shared_ptr<WorkerOcEvictionManager> &evictionManager = nullptr,
        const std::shared_ptr<ThreadPool> &memCpyThreadPool = nullptr,
        RecoveredContentSaver recoveredContentSaver = nullptr);

    ~MetaDataRecoveryManager() = default;

    // The caller holds the entry lock and passes the object's Append state.
    static bool CanReportAppendMeta(const ObjectInterface &object, const ObjectAppendState &append)
    {
        return object.IsPublished() && object.stateInfo.IsPrimaryCopy() && !append.IsFrozen();
    }

    /**
     * @brief Recover metadata for object keys and return aggregated summary for later restart-flow decisions.
     * @param[in] objectKeys Object keys to recover.
     * @return Summary of the recovery attempt.
     */
    RecoverySummary RecoverMetadataWithSummary(const std::vector<std::string> &objectKeys, std::string stanbyAddr,
                                               bool reportRecoveryErrors = false);

    /**
     * @brief Recover metadata for explicit object metas and return aggregated summary.
     * @param[in] metas Object metas to recover.
     * @return Summary of the recovery attempt.
     */
    RecoverySummary RecoverMetadataWithSummary(const std::vector<ObjectMetaPb> &metas);

    /**
     * @brief Rebuild local object-table entries from restart/preload metadata.
     * @param[in] recoverMetas Recovery metadata produced by restart or preload flow.
     * @param[out] recoveredObjectKeys Object keys whose local entries were rebuilt.
     * @return Status of the call.
     */
    Status RecoverLocalEntries(const std::vector<ObjectMetaPb> &recoverMetas,
                               std::vector<std::string> &recoveredObjectKeys) const;

    Status RecoverLocalEntries(
        const std::vector<ObjectMetaPb> &recoverMetas,
        const std::unordered_map<std::string, std::shared_ptr<std::stringstream>> &recoveredContents,
        std::vector<std::string> &recoveredObjectKeys) const;

    /**
     * @brief Recover metadata that is already materialized from slot preload callbacks.
     * @param[in] metas Metadata records to recover.
     * @param[out] failedIds Object keys failed because master is unreachable or the request cannot be built.
     * @param[in] stanbyMasterAddr Optional standby master address used for recovery dispatch.
     * @return Status of the call.
     */
    Status RecoverMetadata(const std::vector<ObjectMetaPb> &metas, std::vector<std::string> &failedIds,
                           std::string stanbyMasterAddr = "");

private:
    struct DispatchResult {
        Status status = Status::OK();
        size_t requestedCount{ 0 };
        size_t recoveredCount{ 0 };
        std::vector<std::string> failedIds;
    };

    using GroupedByMaster = std::unordered_map<HostPort, std::vector<std::string>>;
    using GroupItem = GroupedByMaster::value_type;
    using MetasByMaster = std::unordered_map<HostPort, std::vector<ObjectMetaPb>>;

    GroupedByMaster BuildGroupedByMaster(const std::vector<std::string> &objectKeys,
                                         const std::string &stanbyAddr) const;
    void MergeDispatchResults(const std::vector<DispatchResult> &results, RecoverySummary &summary) const;
    void BuildMetaIndex(const std::vector<ObjectMetaPb> &metas, std::vector<std::string> &objectKeys,
                        std::unordered_map<std::string, std::vector<const ObjectMetaPb *>> &metasByObjectKey,
                        RecoverySummary &summary) const;
    std::vector<ObjectMetaPb> BuildGroupedMetas(
        const std::vector<std::string> &objectKeys,
        const std::unordered_map<std::string, std::vector<const ObjectMetaPb *>> &metasByObjectKey) const;
    void LogRecoverySummary(const RecoverySummary &summary, const std::string &prefix) const;
    void SelectLatestMetas(const std::vector<ObjectMetaPb> &metas, std::vector<std::string> &failedIds,
                           std::unordered_map<std::string, ObjectMetaPb> &latestMetaByKey,
                           std::vector<std::string> &objectKeys) const;
    MetasByMaster GroupRecoveryMetas(const std::vector<std::string> &objectKeys,
                                     const std::unordered_map<std::string, ObjectMetaPb> &latestMetaByKey,
                                     const std::string &stanbyMasterAddr) const;
    Status DispatchRecoveryMetas(const MetasByMaster &groupedMetasByMaster,
                                 std::vector<std::string> &failedIds) const;

    bool FillRecoveredMeta(const std::string &objectKey, ObjectMetaPb &metadata) const;
    bool InitRecoverApi(const HostPort &masterAddr, const std::vector<std::string> &objectKeys, HostPort &addr,
                        std::shared_ptr<worker::WorkerMasterOCApi> &workerMasterApi, DispatchResult &result) const;
    void HandleFillMetaFailure(const std::string &objectKey, DispatchResult &result) const;
    void SendRecoverBatch(const HostPort &masterAddr, const HostPort &addr,
                          const std::shared_ptr<worker::WorkerMasterOCApi> &workerMasterApi,
                          master::PushMetaToMasterReqPb &req, std::vector<std::string> &batchObjectKeys,
                          DispatchResult &result) const;
    static void ApplyRecoverBatchResponse(bool reportRecoveryErrors, const master::PushMetaToMasterRspPb &rsp,
                                          const std::vector<std::string> &batchObjectKeys, DispatchResult &result);
    DispatchResult SendRecoverRequest(const HostPort &masterAddr, const std::vector<std::string> &objectKeys,
                                      bool reportRecoveryErrors = false) const;
    DispatchResult SendRecoverRequest(const HostPort &masterAddr, const std::vector<ObjectMetaPb> &metas) const;

    HostPort localAddress_;
    std::shared_ptr<ObjectTable> objectTable_;
    ClusterAccess clusterAccess_;
    const worker::MetadataRouteResolver &metadataRoute_;
    std::shared_ptr<worker::WorkerMasterApiManagerBase<worker::WorkerMasterOCApi>> workerMasterApiManager_{ nullptr };
    uint64_t metadataSize_{ 0 };
    std::shared_ptr<WorkerOcEvictionManager> evictionManager_{ nullptr };
    std::shared_ptr<ThreadPool> memCpyThreadPool_{ nullptr };
    RecoveredContentSaver recoveredContentSaver_;
};
}  // namespace object_cache
}  // namespace datasystem

#endif  // DATASYSTEM_WORKER_OBJECT_CACHE_METADATA_RECOVERY_MANAGER_H
