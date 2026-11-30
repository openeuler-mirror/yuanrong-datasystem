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
 * Description: Defines the worker service processing multi-publish process.
 */

#ifndef DATASYSTEM_OBJECT_CACHE_WORKER_SERVICE_MULTI_PUBLISH_IMPL_H
#define DATASYSTEM_OBJECT_CACHE_WORKER_SERVICE_MULTI_PUBLISH_IMPL_H

#include <chrono>
#include <unordered_set>

#include "datasystem/worker/authenticate.h"
#include "datasystem/common/rpc/rpc_message.h"
#include "datasystem/common/util/net_util.h"
#include "datasystem/object/object_enum.h"
#include "datasystem/protos/master_object.pb.h"
#include "datasystem/protos/object_posix.pb.h"
#include "datasystem/utils/status.h"
#include "datasystem/worker/object_cache/async_send_manager.h"
#include "datasystem/worker/object_cache/service/worker_oc_service_crud_common_api.h"
#include "datasystem/worker/object_cache/worker_master_oc_api.h"

namespace datasystem {
namespace object_cache {

class WorkerOcServiceMultiPublishImpl : public WorkerOcServiceCrudCommonApi {
public:
    /**
     * @brief Construct WorkerOcServiceMultiPublishImpl.
     * @param[in] initParam The parameter used to init WorkerOcServiceCrudCommonApi.
     * @param[in] memCpyThreadPool Used to copy data to memory.
     * @param[in] threadPool Worker pool used by publish operations.
     * @param[in] requestAuthenticator Used to authenticate worker requests.
     * @param[in] localAddress The local worker address.
     */
    WorkerOcServiceMultiPublishImpl(WorkerOcServiceCrudParam &initParam, std::shared_ptr<ThreadPool> memCpyThreadPool,
                                    std::shared_ptr<ThreadPool> threadPool,
                                    std::shared_ptr<const worker::RequestAuthenticator> requestAuthenticator,
                                    HostPort &localAddress);

    /**
     * @brief Handle multiply set request from the client.
     * @param[in] req The rpc request protobuf.
     * @param[out] resp The rpc response protobuf.
     * @param[in] payloads The rpc request payload.
     * @param[in]  clientId the client id.
     * @return K_OK on success; the error code otherwise.
     */
    Status MultiPublish(const MultiPublishReqPb &req, MultiPublishRspPb &resp, std::vector<RpcMessage> &payloads,
                        const ClientKey &clientId);

#ifdef WITH_TESTS
    void UpdateObjectAfterCreatingMetaForTest(const std::vector<std::string> &objectKeys,
                                              const std::vector<std::shared_ptr<SafeObjType>> &objectEntries,
                                              const std::vector<uint64_t> &versions, uint32_t ttlSecond)
    {
        UpdateObjectAfterCreatingMeta(objectKeys, objectEntries, versions, ttlSecond);
    }

    Status RetryCreateMultiMetaForTest(std::shared_ptr<worker::WorkerMasterOCApi> api,
                                       master::CreateMultiMetaReqPb &req, master::CreateMultiMetaRspPb &rsp,
                                       std::unordered_map<std::string, uint64_t> &versionsByKey)
    {
        return RetryCreateMultiMeta(std::move(api), req, rsp, versionsByKey);
    }

    Status CreateMultiMetaToDistributedMasterNtxForTest(const std::vector<std::string> &objectKeys,
                                                        const std::vector<std::shared_ptr<SafeObjType>> &entries,
                                                        std::vector<size_t> pendingIndexes,
                                                        const MultiPublishReqPb &pubReq,
                                                        master::CreateMultiMetaRspPb &resp,
                                                        std::vector<uint64_t> &versions)
    {
        return CreateMultiMetaToDistributedMasterNtx(objectKeys, entries, std::move(pendingIndexes), pubReq, resp,
                                                     versions);
    }
#endif

private:
    using ObjGroupMap = std::unordered_map<HostPort, std::vector<std::pair<std::string, size_t>>>;

    struct CreateMultiMetaResult {
        Status rc;
        master::CreateMultiMetaRspPb rsp;
        HostPort masterAddr;
        std::unordered_map<std::string, uint64_t> versionsByKey;
    };

    struct CreateMultiMetaAttemptResult {
        std::vector<size_t> retryIndexes;
        Status lastRetryRc;
    };

    /**
     * @brief The implementation of multiple publish.
     * @param[in] req The rpc request protobuf.
     * @param[out] resp The rpc response protobuf.
     * @param[out] payloads The rpc request payload.
     * @param[in]  clientId the client id.
     * @return K_OK on success; the error code otherwise.
     */
    Status MultiPublishImpl(const MultiPublishReqPb &req, MultiPublishRspPb &resp, std::vector<RpcMessage> &payloads,
                            const ClientKey &clientId);

    /**
     * @brief Handle NTX multiply set request from the client.
     * @param[in] namespaceUri Object namespaceUri list that needs to be publish.
     * @param[in] entries Locked entry list
     * @param[in] ifInserts If the object insert to objectTable_.
     * @param[in] req The rpc request protobuf.
     * @param[out] resp The rpc response protobuf.
     * @param[in] payloads The rpc request payload.
     * @return K_OK on success; the error code otherwise.
     */
    Status MultiPublishNtx(std::vector<std::string> &namespaceUri, std::vector<std::shared_ptr<SafeObjType>> &entries,
                           std::vector<bool> &ifInserts, const MultiPublishReqPb &req, MultiPublishRspPb &resp,
                           std::vector<RpcMessage> &payloads);

    /**
     * @brief Publish newly objects. This function will publish entry and save data to cache.
     * @param[in] req The rpc request protobuf.
     * @param[in] objectKeys Object key list.
     * @param[out] entries The object entries.
     * @param[in] payloads Payloads for non-shared-memory cases.
     * @param[out] lastRc status of last failed object
     * @param[out] failedKeys The failed object keys.
     * @param[out] rollbackOnlyKeys Keys that need local rollback but are API-level successes.
     * @return Status of the call.
     */
    Status MultiPublishObjectNtx(const MultiPublishReqPb &req, std::vector<std::string> &objectKeys,
                                 std::vector<std::shared_ptr<SafeObjType>> &entries, std::vector<RpcMessage> &payloads,
                                 Status &lastRc, std::unordered_set<std::string> &failedKeys,
                                 std::unordered_set<std::string> &rollbackOnlyKeys);

    /**
     * @brief Create or update metadata to master, object will be unlocked during requesting master.
     * @param[in] objectKeys Object key list.
     * @param[in] entries The object entries.
     * @param[in] pubReq The request of multipublish.
     * @param[out] versions The versions of objects
     * @return Status of the call.
     */
    Status CreateMultiMetaToCentralMaster(const std::vector<std::string> &objectKeys,
                                          const std::vector<std::shared_ptr<SafeObjType>> &entries,
                                          const MultiPublishReqPb &pubReq, std::vector<uint64_t> &versions);

    /**
     * @brief Create multimeta with Worker->Master RPC retry on transient errors,
     * and loop while meta is moving.
     * @param[in] api The worker master api.
     * @param[in] req The CreateMultiMeta request.
     * @param[out] rsp The response info of CreateMultiMeta.
     * @return Status of the call.
     */
    Status RetryCreateMultiMeta(std::shared_ptr<worker::WorkerMasterOCApi> api, master::CreateMultiMetaReqPb &req,
                                master::CreateMultiMetaRspPb &rsp,
                                std::unordered_map<std::string, uint64_t> &versionsByKey);

    Status FollowCreateMultiMetaRedirects(const std::shared_ptr<worker::WorkerMasterOCApi> &api,
                                          const master::CreateMultiMetaReqPb &req,
                                          const master::CreateMultiMetaRspPb &rsp,
                                          master::CreateMultiMetaRspPb &finalResponse,
                                          std::unordered_map<std::string, uint64_t> &versionsByKey,
                                          size_t redirectHops);

    Status PartitionCreateMultiMetaRedirects(
        const master::CreateMultiMetaReqPb &req, const master::CreateMultiMetaRspPb &rsp,
        master::CreateMultiMetaReqPb &localRequest,
        std::unordered_map<HostPort, master::CreateMultiMetaReqPb> &redirectRequests);

    Status SendCreateMultiMetaSubRequest(const std::shared_ptr<worker::WorkerMasterOCApi> &api,
                                         master::CreateMultiMetaReqPb &req,
                                         master::CreateMultiMetaRspPb &finalResponse,
                                         std::unordered_map<std::string, uint64_t> &versionsByKey,
                                         size_t redirectHops);

    /**
     * @brief Construct the request info for create multiple meta.
     * @param[in] entry The object entry.
     * @param[in] pubReq The request of multipublish.
     * @param[out] req The multimeta request to construct.
     */
    void ConstructCreateReqCommon(SafeObjType &entry, const MultiPublishReqPb &pubReq,
                                  master::CreateMultiMetaReqPb &req);

    /**
     * @brief Construct the request info for create multiple meta.
     * @param[in] objectInfos Object info list.
     * @param[in] entries The object entries.
     * @param[in] originalIndexes Mapping from attempt positions to the original publish request.
     * @param[in] pubReq The request of multipublish.
     * @param[out] req The multimeta request to construct.
     */
    void ConstructCreateReq(const std::vector<std::pair<std::string, size_t>> &objectInfos,
                            const std::vector<std::shared_ptr<SafeObjType>> &entries,
                            const std::vector<size_t> &originalIndexes, const MultiPublishReqPb &pubReq,
                            master::CreateMultiMetaReqPb &req);

    /**
     * @brief Construct the request info for create multiple meta.
     * @param[in] objectKeys Object key list.
     * @param[in] entries The object entries.
     * @param[in] pubReq The request of multipublish.
     * @param[out] req The multimeta request to construct.
     */
    void ConstructCreateReq(const std::vector<std::string> &objectKeys,
                            const std::vector<std::shared_ptr<SafeObjType>> &entries, const MultiPublishReqPb &pubReq,
                            master::CreateMultiMetaReqPb &req);

    /**
     * @brief Create or update metadata to master, object will be unlocked during requesting master.
     * @param[in] objectKeys Object key list.
     * @param[in] entries The object entries.
     * @param[in] pubReq The request of multipublish.
     * @param[in] pendingIndexes Original indexes of objects to publish.
     * @param[out] resp Response info of CreateMultiMeta
     * @param[out] versions The versions of objects.
     * @return Status of the call.
     */
    Status CreateMultiMetaToDistributedMasterNtx(const std::vector<std::string> &objectKeys,
                                                 const std::vector<std::shared_ptr<SafeObjType>> &entries,
                                                 std::vector<size_t> pendingIndexes, const MultiPublishReqPb &pubReq,
                                                 master::CreateMultiMetaRspPb &resp,
                                                 std::vector<uint64_t> &versions);

    Status CreateMultiMetaAttempt(const std::vector<std::string> &objectKeys,
                                  const std::vector<std::shared_ptr<SafeObjType>> &entries,
                                  const std::vector<size_t> &originalIndexes, const MultiPublishReqPb &pubReq,
                                  master::CreateMultiMetaRspPb &totalResp, std::vector<uint64_t> &versions,
                                  CreateMultiMetaAttemptResult &attemptResult);

    void MergeCreateMultiMetaResult(
        const CreateMultiMetaResult &result, const ObjGroupMap &objGroup,
        const std::vector<size_t> &originalIndexes, master::CreateMultiMetaRspPb &totalResp,
        std::vector<uint64_t> &versions, CreateMultiMetaAttemptResult &attemptResult);

    void PreserveConfirmedCreateMultiMetaVersions(const CreateMultiMetaResult &result,
                                                  const std::vector<std::pair<std::string, size_t>> &objects,
                                                  const std::vector<size_t> &originalIndexes,
                                                  std::vector<uint64_t> &versions,
                                                  std::vector<std::pair<std::string, size_t>> &unconfirmed);

    void FinalizeExhaustedCreateMultiMeta(const std::vector<std::string> &objectKeys,
                                          const std::vector<size_t> &retryIndexes, const Status &lastRetryRc,
                                          bool attemptLimitReached, uint32_t attemptCount,
                                          master::CreateMultiMetaRspPb &totalResp);

    void MergeCreateMultiMetaSuccess(const CreateMultiMetaResult &result,
                                     const std::vector<std::pair<std::string, size_t>> &objects,
                                     const std::vector<size_t> &originalIndexes,
                                     master::CreateMultiMetaRspPb &totalResp, std::vector<uint64_t> &versions,
                                     const Status &responseRc, CreateMultiMetaAttemptResult &attemptResult);

    /**
     * @brief Create multimeta request to master in parallel.
     * @param[in] masterAddrs The master addrs.
     * @param[in] reqs The CreateMultiMeta requests.
     * @param[out] respRes The response list of create.
     * @return Status of the call.
     */
    Status CreateMultiMetaParallel(const std::vector<HostPort> &masterAddrs,
                                   std::vector<master::CreateMultiMetaReqPb> &reqs,
                                   std::vector<CreateMultiMetaResult> &respRes);

    CreateMultiMetaResult ExecuteCreateMultiMetaRequest(
        const HostPort &masterAddr, master::CreateMultiMetaReqPb &req, int64_t remainingUs,
        const std::chrono::steady_clock::time_point &dispatchTime, const std::string &traceId);

    /**
     * @brief Create multimeta request to master in parallel.
     * @param[in] objGroup The group of objects.
     * @param[in] addrs The master addrs.
     * @param[in] reqs The CreateMultiMeta requests.
     * @return Status of the call.
     */
    Status CreateMultiMetaParallel(const ObjGroupMap &objGroup, const std::vector<HostPort> &addrs,
                                   std::vector<master::CreateMultiMetaReqPb> &reqs);

    /**
     * @brief Roll back one metadata record when write-through persistence fails.
     * @param[in] status Persistence result.
     * @param[in] objectKey Object key whose metadata must be rolled back.
     * @param[in] version Created metadata version.
     */
    void RollbackPersistenceIfFailed(const Status &status, const std::string &objectKey, uint64_t version);

    /**
     * @brief Fill the entry and save object to L2 cache if success to create meta.
     * @param[in] objectKeys Object key list.
     * @param[in] objectEntries The object entries.
     * @param[in] versions The versions of objects.
     * @return K_OK on success; the error code otherwise.
     */
    void UpdateObjectAfterCreatingMeta(const std::vector<std::string> &objectKeys,
                                       const std::vector<std::shared_ptr<SafeObjType>> &objectEntries,
                                       const std::vector<uint64_t> &versions, uint32_t ttlSecond);

    /**
     * @brief Publish newly objects. This function will publish entry and save data to cache.
     * @param[in] req The rpc request protobuf.
     * @param[in] objectKeys Object key list.
     * @param[in] failedKeys The failed object keys.
     * @param[out] objectEntries The object entries.
     * @param[out] lastRc status of last failed object
     * @param[out] rollbackOnlyKeys Keys that need local rollback but are API-level successes.
     * @return Status of the call.
     */
    Status SendToMasterAndUpdateObject(const MultiPublishReqPb &req, std::vector<std::string> &objectKeys,
                                       std::unordered_set<std::string> &failedKeys,
                                       std::vector<std::shared_ptr<SafeObjType>> &objectEntries, Status &lastRc,
                                       std::unordered_set<std::string> &rollbackOnlyKeys);

    /**
     * @brief Release memory and resource if failing to publish.
     * @param[in] objectKeys Object key list.
     * @param[in] ifInserts If the object insert to objectTable_.
     * @param[out] entries The object entries.
     */
    void BatchRollBackEntries(const std::vector<std::string> &objectKeys, const std::vector<bool> &ifInserts,
                              std::vector<std::shared_ptr<SafeObjType>> &entries);

    /**
     * @brief Release memory and resource for rollback-only keys without reporting them to client.
     * @param[in] objectKeys Object key list.
     * @param[in] ifInserts If the object insert to objectTable_.
     * @param[in] entries The object entries.
     * @param[in] rollbackKeys Keys that need local rollback but are API-level successes.
     */
    void BatchRollBackEntries(const std::vector<std::string> &objectKeys, const std::vector<bool> &ifInserts,
                              std::vector<std::shared_ptr<SafeObjType>> &entries,
                              const std::unordered_set<std::string> &rollbackKeys);

    /**
     * @brief Release memory and resource if failing to publish.
     * @param[in] objectKeys Object key list.
     * @param[in] ifInserts If the object insert to objectTable_.
     * @param[in] entries The object entries.
     * @param[in] failedKeys The failed object keys.
     * @param[out] resp MultiPublishRspPb info.
     */
    void BatchRollBackEntries(const std::vector<std::string> &objectKeys, const std::vector<bool> &ifInserts,
                              std::vector<std::shared_ptr<SafeObjType>> &entries,
                              const std::unordered_set<std::string> &failedKeys, MultiPublishRspPb &resp);

    /**
     * @brief Release memory and resource if failing to publish.
     * @param[in] objectKey Object key.
     * @param[in] ifInsert If the object insert to objectTable_.
     * @param[out] entry The object entries.
     */
    void BatchRollBackEntriesImpl(const std::string &objectKey, bool ifInsert, std::shared_ptr<SafeObjType> &entry);

    /**
     * @brief Batch lock for multiple set via object keys.
     * @param[in] objectKeys Object key list that needs to be locked.
     * @param[in] existence object enable existence or not.
     * @param[out] isInserts If the entry is newly inserted.
     * @param[out] entries Locked entry list
     * @param[out] localExistKeys Object keys that already exist locally.
     * @return Status of the batch lock operation.
     */
    Status BatchLockForSetNtx(const std::vector<std::string> &objectKeys, const ExistenceOptPb &existence,
                              std::vector<bool> &isInserts, std::vector<std::shared_ptr<SafeObjType>> &entries,
                              std::unordered_set<std::string> &localExistKeys);

    /**
     * @brief Verify NTX objects.
     * @param[in] objectKeys Object key list.
     * @param[in] entries The object entries.
     * @param[out] failedKeys The failed object keys.
     * @param[in] localExistKeys Object keys already present locally.
     */
    void VerifyObjectsNtx(const std::vector<std::string> &objectKeys,
                          std::vector<std::shared_ptr<SafeObjType>> &entries,
                          std::unordered_set<std::string> &failedKeys,
                          const std::unordered_set<std::string> &localExistKeys);

    /**
     * @brief Verify objects is valid.
     * @param[in] objectKeys Object key list.
     * @return K_OK on success; the error code otherwise.
     */
    Status VerifyDuplicateKeys(const std::vector<std::string> &objectKeys);

    std::shared_ptr<ThreadPool> memCpyThreadPool_{ nullptr };

    std::shared_ptr<ThreadPool> threadPool_{ nullptr };

    std::shared_ptr<const worker::RequestAuthenticator> requestAuthenticator_{ nullptr };

    HostPort &localAddress_;
};

}  // namespace object_cache
}  // namespace datasystem
#endif  // DATASYSTEM_OBJECT_CACHE_WORKER_SERVICE_MULTI_PUBLISH_IMPL_H
