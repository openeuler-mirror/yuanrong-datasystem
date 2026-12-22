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
 * Description: Append storage, publication and reads on a DataWorker.
 */
#ifndef DATASYSTEM_WORKER_OBJECT_CACHE_SERVICE_WORKER_OC_SERVICE_APPEND_IMPL_H
#define DATASYSTEM_WORKER_OBJECT_CACHE_SERVICE_WORKER_OC_SERVICE_APPEND_IMPL_H

#include <atomic>
#include <chrono>
#include <cstdint>
#include <memory>
#include <mutex>
#include <optional>
#include <string>
#include <unordered_map>
#include <vector>

#include "datasystem/cluster/executor/topology_phase_callbacks.h"
#include "datasystem/cluster/membership/membership_endpoint_view.h"
#include "datasystem/worker/object_cache/service/worker_oc_service_crud_common_api.h"
#include "datasystem/common/object_cache/object_append_state.h"
#include "datasystem/common/rdma/urma_late_completion_observer.h"
#include "datasystem/common/rpc/rpc_message.h"
#include "datasystem/protos/master_object.pb.h"
#include "datasystem/protos/worker_object.pb.h"
#include "datasystem/worker/object_cache/worker_request_manager.h"
#include "datasystem/protos/object_posix.pb.h"
#include "datasystem/worker/object_cache/object_kv.h"
#include "datasystem/worker/object_cache/worker_oc_eviction_manager.h"
#include "datasystem/worker/object_cache/worker_master_oc_api.h"
#include "datasystem/worker/object_cache/worker_worker_oc_api.h"

namespace datasystem {
struct UrmaWriteFailure;
class UrmaSendLaneLease;

namespace object_cache {

class WorkerOcServiceAppendImpl : public WorkerOcServiceCrudCommonApi {
public:
    WorkerOcServiceAppendImpl(WorkerOcServiceCrudParam &param, const HostPort &localAddress);
    ~WorkerOcServiceAppendImpl() = default;

    Status Migrate(const std::vector<std::string> &keys, WorkerRemoteWorkerOCApi &target, bool useUb,
                   NotifyRemoteGetRspPb &rsp, std::chrono::steady_clock::time_point deadline,
                   const cluster::CancellationToken &cancellation);
    // Call without the entry lock. Both paths take the write lock when updating the local primary.
    Status Activate(const std::string &key, SafeObjType &entry, uint64_t version, bool allowFirstWriter = false);
    Status ResolveStaged(const std::string &key, SafeObjType &entry, bool draining = false);

    void BeginScaleIn(const cluster::MembershipEndpointView &membership);
    Status WaitForMigrationGrace(std::chrono::steady_clock::time_point deadline,
                                 const cluster::CancellationToken &cancellation) const;

    // Reserve and export a suffix interval using the Create handler's shared allocation ID table.
    Status Create(const CreateReqPb &req, const std::string &tenantId, TbbCreatingAllocationTable &creating,
                  CreateRspPb &resp);
    // Accept one inline TCP suffix or publish an interval uploaded by the client.
    Status Publish(const std::string &objectKey, const PublishReqPb &req, const std::vector<RpcMessage> &payloads,
                   PublishRspPb &rsp);

    struct LocalRead {
        std::unique_ptr<GetObjEntryParams> snapshot;
        uint64_t dataSize = 0;
    };

    // A nonzero version must come from this request's directory lookup naming this Worker as primary.
    Status ReadLocalSize(const std::string &key, LocalRead &read, bool tryOnly = false, uint64_t primaryVersion = 0);
    // Takes over the caller's read lock and releases it on every exit.
    Status ReadAppendAndUnlock(const std::string &key, SafeObjType &entry, LocalRead &read, bool sizeOnly = false);
    // The caller already holds the object lock.
    static Status ReadLocalAppendLocked(const std::string &key, SafeObjType &entry, LocalRead &read,
                                        bool sizeOnly = false);
    // Build one logical payload frame and retain the SHM block when referencing a single fragment.
    static Status BuildTcpPayload(const GetObjEntryParams &params, RpcMessage &payload);
    // Write at most capacity logical bytes and retain the block for outstanding DMA.
    static Status WriteToUb(const GetObjEntryParams &params, const UrmaRemoteAddrPb &remote, uint64_t capacity,
                            uint64_t &bytesWritten, UrmaWriteFailure *failure,
                            const std::optional<UrmaLateCompletionContext> &lateCompletionContext,
                            const std::shared_ptr<UrmaSendLaneLease> &lane = nullptr);
    // Use a local readable Append primary when present and return the keys needing directory lookup.
    std::vector<std::string> CollectLocalSizes(const std::vector<std::string> &keys,
                                               std::unordered_map<std::string, uint64_t> &sizes);
    // Group exact Append length queries by DataWorker using the metadata already retrieved.
    Status QuerySizes(const std::vector<master::QueryMetaInfoPb> &queryMetas,
                      std::unordered_map<std::string, uint64_t> &sizes);
    // Encode the TCP response or validate the UB read for this pinned snapshot.
    static Status PrepareRemoteRead(const GetObjEntryParams &params, const GetObjectRemoteReqPb &req,
                                    GetObjectRemoteRspPb &rsp, std::vector<RpcMessage> &payload, bool useTcpFallback);

private:
    // Query the remote primary once for the whole group and retain each successful result.
    static Status QuerySizesFromWorker(const HostPort &local, const std::string &address,
                                       QueryObjectInfoReqPb &request,
                                       std::unordered_map<std::string, uint64_t> &sizes);
    using Clock = std::chrono::steady_clock;

    using MigrationInfo = MigrateDataReqPb::ObjectInfoPb;
    struct MigrationSource {
        std::shared_ptr<SafeObjType> entry;
        uint64_t localVersion = 0;
        LocalRead read;  // Pins the published fragments until the TCP send returns.
    };

    Status PrepareSource(const std::string &key, MigrationSource &source, MigrationInfo &info, bool useUb,
                         Clock::time_point deadline, const cluster::CancellationToken &cancellation);
    Status FreezeForMigration(const std::string &key, SafeObjType &entry, Clock::time_point deadline,
                              const cluster::CancellationToken &cancellation, MigrationInfo &info, LocalRead *read);
    Status RetireSource(const std::string &key, SafeObjType &entry, uint64_t version);
    Status CheckSource(const std::string &key, SafeObjType &entry, MigrationInfo &info);
    static Status PushAppendBatch(WorkerRemoteWorkerOCApi &target, MigrateDataReqPb &req,
                                  const std::vector<MigrationSource> &sources, NotifyRemoteGetRspPb &rsp);

    struct Reservation {
        // Check ownership under the entry lock and select the route for a retry.
        bool CheckPrimary();

        std::shared_ptr<SafeObjType> entry;
        std::shared_ptr<ShmUnit> block;
        ShmKey shmId;
        uint64_t offset = 0;
        bool lookupCreateOwner = false;
    };

    // Reserve an upload interval for SHM/UB, or return the known data Worker before accepting the write.
    Status Reserve(const CreateReqPb &req, const std::string &objectKey, Clock::time_point deadline,
                   Reservation &reservation, WorkerRedirectPb &redirect);
    // Refund a Create reservation when constructing its response fails.
    void ReleaseReservation(const Reservation &reservation);
    // Fast path: reserve logical quota and physical space under the entry read lock.
    Status ReserveOnBlock(Reservation &reservation, uint64_t size, Clock::time_point deadline);
    // Locate the current primary on a local miss. A missing directory permits local first registration.
    Status Locate(const std::string &key, Reservation &reservation, std::string &target);
    // Query metadata without subscribing or adding this Worker as a copy.
    Status QueryDirectory(const std::string &key, ObjectMetaPb &meta,
                          std::shared_ptr<worker::WorkerMasterOCApi> api = nullptr);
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
    // Verify the reserved block after first registration before refreshing TTL. RPCs run outside the object lock.
    Status ResolveGeneration(const std::string &key, const PublishReqPb &req, const Reservation &reservation,
                             Publication &publication, WorkerRedirectPb &redirect);
    // Register the first fragment or redirect to a competing primary.
    Status Register(const std::string &key, SafeObjType &entry, master::CreateMetaReqPb &request,
                    Publication &publication, WorkerRedirectPb &redirect);
    // Refresh only this generation's TTL at Master.
    Status RefreshTtl(const std::string &key, uint64_t version, uint32_t ttl);
    // Publish the fragment in worker commit order and advance the logical length once.
    Status CommitFragment(SafeObjType &entry, const std::string &objectKey, uint64_t offset, const PublishReqPb &req,
                          const Publication &pub, bool &published);
    // Refund or consume the interval belonging to the original block when Publish finishes.
    static void FinishReservation(const std::shared_ptr<SafeObjType> &entry, const std::shared_ptr<ShmUnit> &block,
                                  uint64_t offset, bool committed, bool directoryMayExist = false);

    const HostPort localAddress_;
    const std::string address_;
    std::once_flag scaleInStart_;
    Clock::time_point migrationReadyAt_;
    std::atomic<const cluster::MembershipEndpointView *> scaleInMembership_{ nullptr };
};
}  // namespace object_cache
}  // namespace datasystem
#endif  // DATASYSTEM_WORKER_OBJECT_CACHE_SERVICE_WORKER_OC_SERVICE_APPEND_IMPL_H
