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
 * Description: Defines the worker service processing create buffer process.
 */

#ifndef DATASYSTEM_OBJECT_CACHE_WORKER_SERVICE_CREATE_IMPL_H
#define DATASYSTEM_OBJECT_CACHE_WORKER_SERVICE_CREATE_IMPL_H

#include <atomic>
#include <cstddef>
#include <cstdint>
#include <memory>
#include <string>
#include <vector>

#include "datasystem/common/string_intern/string_ref.h"
#include "datasystem/object/object_enum.h"
#include "datasystem/utils/status.h"
#include "datasystem/worker/authenticate.h"
#include "datasystem/worker/object_cache/service/worker_oc_service_crud_common_api.h"
#include "datasystem/worker/object_cache/service/worker_oc_service_append_impl.h"

namespace datasystem {
namespace object_cache {

class WorkerOcServiceCreateImpl : public WorkerOcServiceCrudCommonApi {
public:
    WorkerOcServiceCreateImpl(WorkerOcServiceCrudParam &initParam,
                              std::shared_ptr<const worker::RequestAuthenticator> requestAuthenticator,
                              HostPort &localAddress);

    /**
     * @brief Create a new object, allocate memory and return the pointer. for shm use only.
     * @param[in] req The rpc request protobuf
     * @param[out] resp The rpc response protobuf
     * @return K_OK on success; the error code otherwise.
     * K_DUPLICATED: the object already exists, no need to create.
     */
    Status Create(const CreateReqPb &req, CreateRspPb &resp);

    /**
     * @brief Create multiple objects
     * @param[in] req The rpc req protobuf.
     * @param[out] resp The rpc rsp protobuf.
     * @return Status of the call
     */
    Status MultiCreate(const MultiCreateReqPb &req, MultiCreateRspPb &resp);

    // Bind the shared Append service to this handler at worker initialization.
    void SetAppendService(WorkerOcServiceAppendImpl &service)
    {
        appendService_ = &service;
    }

private:
    WorkerOcServiceAppendImpl *appendService_ = nullptr;

    // Claim an ID in this handler's shared table for a single or batch Create.
    Status ReserveAllocationId(const std::string &allocationId, ShmKey &shmId)
    {
        return WorkerOcServiceCrudCommonApi::ReserveAllocationId(creatingAllocations_, allocationId, shmId);
    }

    Status ResolveCreateShmId(const std::string &allocationId, ShmKey &shmId, bool &reserved);

    Status ReserveMultiAllocationIds(const MultiCreateReqPb &req, std::vector<ShmKey> &shmIds,
                                     std::vector<ShmKey> &reservations);

    void ReleaseReservations(const std::vector<ShmKey> &reservations);

    Status AuthenticateCreateRequest(const CreateReqPb &req, std::string &tenantId);

    Status RecheckNXKey(const std::string &objectKey, int index, MultiCreateRspPb &resp);

    Status CheckMultiCreateCapacity(const MultiCreateReqPb &req, const std::vector<std::string> &objectKeys,
                                    MultiCreateRspPb &resp);

    bool IsMultiCreateObjectExisting(const MultiCreateReqPb &req, int index, const std::string &objectKey,
                                     MultiCreateRspPb &resp);

    Status AllocateMultiCreateShmUnit(const MultiCreateReqPb &req, int index, const std::string &objectKey,
                                      const std::vector<std::shared_ptr<ShmOwner>> &shmOwners,
                                      const std::vector<uint32_t> &shmIndexMapping,
                                      std::shared_ptr<ShmUnit> &shmUnit);

    Status FillMultiCreateShmUnits(const MultiCreateReqPb &req, const std::vector<std::string> &objectKeys,
                                   const ClientKey &clientId,
                                   const std::vector<std::shared_ptr<ShmOwner>> &shmOwners,
                                   const std::vector<uint32_t> &shmIndexMapping,
                                   const std::vector<ShmKey> &requestShmIds,
                                   std::vector<std::shared_ptr<ShmUnit>> &shmUnits,
                                   std::vector<CreateRspPb> &subRsp, std::vector<Status> &results,
                                   MultiCreateRspPb &resp);

    /**
     * @brief The implementation of Create.
     * @param[in] tenantId Tenant owning the object.
     * @param[in] clientId Client creating the object.
     * @param[in] rawObjectKey Object key without the tenant prefix.
     * @param[in] dataSize Requested object size.
     * @param[in] requestTimeoutMs Remaining request timeout in milliseconds.
     * @param[in] allocationId Optional client-generated shared-memory allocation UUID.
     * @param[out] resp The rpc response protobuf
     * @return K_OK on success; the error code otherwise.
     * K_DUPLICATED: the object already exists, no need to create.
     */
    Status CreateImpl(const std::string &tenantId, const ClientKey &clientId, const std::string &rawObjectKey,
                      size_t dataSize, int64_t requestTimeoutMs, const std::string &allocationId, bool routed,
                      CreateRspPb &resp);

    /**
     * @brief Helper function to allocate aggregated memory for objects creation.
     * @param[in] req The multi create request.
     * @param[in] resp Existence mask from the pre-allocation lookup.
     * @param[in] firstObjectKey First key in the authenticated namespace.
     * @param[out] shmOwners The allocated shared memory chunks.
     * @param[out] shmIndexMapping The object key to shmOwners index mapping.
     * @return Status of the call.
     */
    Status AggregateAllocateHelper(const MultiCreateReqPb &req, const MultiCreateRspPb &resp,
                                   const std::string &firstObjectKey, std::vector<std::shared_ptr<ShmOwner>> &shmOwners,
                                   std::vector<uint32_t> &shmIndexMapping);

    /**
     * @brief The implementation of MultiCreate.
     * @param[in] req The MultiCreate request.
     * @param[in] objectKeys Keys in the authenticated namespace.
     * @param[out] resp The MultiCreate response.
     * @return Status of the call.
     */
    Status MultiCreateImpl(const MultiCreateReqPb &req, const std::vector<std::string> &objectKeys, MultiCreateRspPb &resp);

    /**
     * @brief Check existence of object.
     * @param[in] objectKeys Keys in the authenticated namespace.
     * @param[in] resp The MultiCreate response.
     */
    void CheckExistence(const std::vector<std::string> &objectKeys, MultiCreateRspPb &resp);

    std::atomic<uint64_t> shmIdCounter{0};
    TbbCreatingAllocationTable creatingAllocations_;
    std::shared_ptr<const worker::RequestAuthenticator> requestAuthenticator_{ nullptr };

    HostPort localAddress_;
};

}  // namespace object_cache
}  // namespace datasystem
#endif  // DATASYSTEM_OBJECT_CACHE_WORKER_SERVICE_CREATE_IMPL_H
