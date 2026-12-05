/**
 * Copyright (c) Huawei Technologies Co., Ltd. 2026. All rights reserved.
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 * http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

/**
 * Description: Append write service of one DataWorker.
 */
#ifndef DATASYSTEM_WORKER_OBJECT_CACHE_SERVICE_WORKER_OC_SERVICE_APPEND_IMPL_H
#define DATASYSTEM_WORKER_OBJECT_CACHE_SERVICE_WORKER_OC_SERVICE_APPEND_IMPL_H

#include <chrono>
#include <memory>
#include <string>
#include <vector>

#include "datasystem/worker/object_cache/service/worker_oc_service_crud_common_api.h"
#include "datasystem/common/object_cache/object_append_state.h"
#include "datasystem/common/rpc/rpc_message.h"
#include "datasystem/protos/object_posix.pb.h"
#include "datasystem/worker/object_cache/object_kv.h"
#include "datasystem/worker/object_cache/worker_oc_eviction_manager.h"
#include "datasystem/worker/object_cache/worker_master_oc_api.h"

namespace datasystem {
namespace object_cache {
class WorkerOcServiceAppendImpl : public WorkerOcServiceCrudCommonApi {
public:
    WorkerOcServiceAppendImpl(WorkerOcServiceCrudParam &param, const HostPort &localAddress);
    ~WorkerOcServiceAppendImpl() = default;

    // Reserve and export a suffix interval using the Create handler's shared allocation ID table.
    Status Create(const CreateReqPb &req, const std::string &tenantId, TbbCreatingAllocationTable &creating,
                  CreateRspPb &resp);
    // Accept one inline TCP suffix or publish an interval uploaded by the client.
    Status Publish(const std::string &objectKey, const PublishReqPb &req, const std::vector<RpcMessage> &payloads,
                   PublishRspPb &rsp);

    // Drain admitted uploads for a versioned expiry notification; ownsLock tracks the caller's write lock.
    static Status DrainNotifiedAppend(SafeObjType &entry, ObjectAppendState &append, bool &ownsLock);

private:
    using Clock = std::chrono::steady_clock;

    struct Reservation {
        std::shared_ptr<SafeObjType> entry;
        std::shared_ptr<ShmUnit> block;
        ShmKey shmId;
        uint64_t offset = 0;
    };

    // Reserve an upload interval for SHM/UB, or return the known data Worker before accepting the write.
    Status Reserve(const CreateReqPb &req, const std::string &objectKey, Clock::time_point deadline,
                   Reservation &reservation, WorkerRedirectPb &redirect);
    // Refund a Create reservation when constructing its response fails.
    void ReleaseReservation(const Reservation &reservation);
    // Fast path: reserve logical quota and physical space under the entry read lock.
    Status ReserveOnBlock(Reservation &reservation, uint64_t size, Clock::time_point deadline);
    // Locate the current primary on a local miss. A missing directory permits local first registration.
    Status Locate(const std::string &key, std::shared_ptr<SafeObjType> &entry, std::string &target);
    // Query metadata without subscribing or adding this Worker as a copy.
    Status QueryDirectory(const std::string &key, ObjectMetaPb &meta);
    // Own an interval on the current block. Initialization and expansion require the entry write lock.
    Status ReserveInterval(const std::string &key, uint64_t size, uint32_t initial, uint64_t limit,
                           Clock::time_point deadline, Reservation &reservation, std::string &target);
    // Reap expired quota, grow an idle block or release the write lock and wait for in-flight suffixes.
    Status PrepareCapacity(const std::string &key, Reservation &reservation, uint64_t size, uint32_t initial,
                           uint64_t limit, bool inserted, Clock::time_point deadline);
    // Trigger the eviction water-mark check without waiting for eviction under the object's write lock.
    Status AllocateAppendBlock(const std::string &key, uint64_t capacity, std::shared_ptr<ShmUnit> &block);
    // Copy the used payload into a larger block while preserving offsets.
    Status AllocateExpandedBlock(const std::string &key, const ShmUnit &source, uint64_t tail, uint64_t suffixSize,
                                 std::shared_ptr<ShmUnit> &expanded);
    // Install an unpublished object with its first block and bind its logical limit.
    Status Initialize(const std::string &key, SafeObjType &entry, uint64_t size, uint32_t initial, uint64_t limit);

    struct Publication {
        uint64_t version = 0;
        uint32_t createTtl = 0;
        WriteMode writeMode = WriteMode::NONE_L2_CACHE;
        bool firstClaim = false;
        bool directoryMayExist = false;
    };
    // Bind the Publish to its reserved physical block and capture the object's registration state.
    Status ClaimReservation(const PublishReqPb &req, Reservation &reservation, Publication &publication);
    // Confirm the object generation or refresh the TTL without holding any object lock.
    Status ResolveGeneration(const std::string &key, const PublishReqPb &req, SafeObjType &entry,
                             Publication &publication, WorkerRedirectPb &redirect);
    // Register the first fragment or redirect to a competing primary.
    Status Register(const std::string &key, SafeObjType &entry, master::CreateMetaReqPb &request,
                    Publication &publication, WorkerRedirectPb &redirect);
    // Refresh only this generation's TTL at Master.
    Status RefreshTtl(const std::string &key, uint64_t version, uint32_t ttl);
    // Publish the fragment in worker commit order and advance the logical length once.
    Status CommitFragment(SafeObjType &entry, const std::string &objectKey, uint64_t offset, uint64_t size,
                          uint64_t version, bool &published);
    // Refund or consume the interval belonging to the original block when Publish finishes.
    static void FinishReservation(const std::shared_ptr<SafeObjType> &entry, const std::shared_ptr<ShmUnit> &block,
                                  uint64_t offset, bool committed, bool directoryMayExist = false);

    const HostPort localAddress_;
    const std::string address_;
};
}  // namespace object_cache
}  // namespace datasystem
#endif  // DATASYSTEM_WORKER_OBJECT_CACHE_SERVICE_WORKER_OC_SERVICE_APPEND_IMPL_H
