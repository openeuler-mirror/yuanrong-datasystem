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
 * Description: Worker service for Append reservations, publication, reads, expiry and eviction.
 */
#include "datasystem/worker/object_cache/service/worker_oc_service_append_impl.h"

#include <algorithm>
#include <limits>
#include <memory>
#include <new>
#include <optional>
#include <unordered_set>
#include <utility>
#include <vector>

#include "datasystem/cluster/executor/topology_phase_callbacks.h"
#include "datasystem/cluster/membership/membership_endpoint_view.h"
#include "datasystem/common/rdma/rdma_util.h"
#include "datasystem/common/rdma/fast_transport_base.h"
#include "datasystem/common/rdma/fast_transport_manager_wrapper.h"
#include "datasystem/common/shared_memory/delayed_release_shm_manager.h"
#include "datasystem/common/util/numa_util.h"
#include "datasystem/worker/object_cache/worker_worker_oc_api.h"
#include "datasystem/common/constants.h"
#include "datasystem/common/iam/tenant_auth_manager.h"
#include "datasystem/common/eventloop/timer_queue.h"
#include "datasystem/common/rpc/api_deadline.h"
#include "datasystem/common/rpc/mem_view.h"
#include "datasystem/common/rpc/timeout_duration.h"
#include "datasystem/common/inject/inject_point.h"
#include "datasystem/common/log/log.h"
#include "datasystem/common/util/rpc_util.h"
#include "datasystem/common/util/format.h"
#include "datasystem/common/util/memory.h"
#include "datasystem/common/util/raii.h"
#include "datasystem/common/util/request_context.h"
#include "datasystem/common/util/status_helper.h"
#include "datasystem/common/util/uri.h"
#include "datasystem/protos/master_object.pb.h"
#include "datasystem/common/object_cache/object_append_state.h"
#include "datasystem/worker/client_manager/client_manager.h"
#include "datasystem/worker/object_cache/obj_cache_shm_unit.h"
#include "datasystem/worker/object_cache/service/worker_oc_service_crud_common_api.h"

namespace datasystem {
namespace object_cache {
namespace {
// Delay Append data migration from the start of scale-in to give writes to existing keys time to finish.
constexpr auto APPEND_SCALE_IN_GRACE = std::chrono::seconds(2);

bool UseShmForAppend(const ClientKey &clientId)
{
    // Routed SHM uses an auxiliary session. UB fallback reuses the SHM-capable primary client ID.
    const auto client = worker::ClientManager::Instance().GetClientInfo(clientId);
    return client && client->ShmEnabled() && (client->Auxiliary() || !IsUrmaEnabled());
}

// Payload capacity of a block once the suffix is appended. Zero current capacity denotes the first allocation.
Status CalculatePayloadCapacity(uint64_t currentCapacity, uint64_t tail, uint64_t suffixSize,
                                uint32_t initialCapacityBytes, uint64_t &capacity)
{
    constexpr uint64_t maxCapacity = std::numeric_limits<uint64_t>::max();
    CHECK_FAIL_RETURN_STATUS(tail <= maxCapacity - suffixSize, K_OUT_OF_RANGE, "Append payload size overflow");
    const uint64_t required = tail + suffixSize;
    if (required <= currentCapacity) {
        capacity = currentCapacity;
        return Status::OK();
    }
    if (currentCapacity == 0 && initialCapacityBytes != 0) {
        capacity = std::max<uint64_t>(required, initialCapacityBytes);
        return Status::OK();
    }
    // Below 1 MiB the capacity doubles. From 1 MiB on, the larger of 1 MiB and the suffix is added.
    const uint64_t extra = required < MB_TO_BYTES ? required : std::max(MB_TO_BYTES, suffixSize);
    CHECK_FAIL_RETURN_STATUS(required <= maxCapacity - extra, K_OUT_OF_RANGE, "Append capacity overflow");
    capacity = required + extra;
    return Status::OK();
}

// Copy an inline suffix into the interval reserved for it. The offset is relative to the payload.
Status CopySuffix(const std::vector<RpcMessage> &payloads, uint64_t suffixSize, uint64_t offset,
                  uint64_t metadataSize, ShmUnit &block)
{
    uint64_t remaining = suffixSize;
    for (const auto &payload : payloads) {
        const uint64_t size = payload.Size();
        CHECK_FAIL_RETURN_STATUS(size <= remaining && (size == 0 || payload.Data() != nullptr), K_INVALID,
                                 "Invalid Append RPC payload");
        remaining -= size;
    }
    CHECK_FAIL_RETURN_STATUS(remaining == 0, K_INVALID, "Append payload size does not match suffix size");

    auto *destination = static_cast<uint8_t *>(block.GetPointer()) + metadataSize + offset;
    remaining = suffixSize;
    for (const auto &payload : payloads) {
        const uint64_t size = payload.Size();
        if (size == 0) {
            continue;
        }
        RETURN_IF_NOT_OK(HugeMemoryCopy(destination, remaining, static_cast<const uint8_t *>(payload.Data()), size));
        destination += size;
        remaining -= size;
    }
    return Status::OK();
}

int64_t RemainingUs(std::chrono::steady_clock::time_point deadline)
{
    return std::chrono::duration_cast<std::chrono::microseconds>(deadline - std::chrono::steady_clock::now()).count();
}

// Only the first allocation of a key arms this timer. It holds neither the entry nor the payload alive.
struct PlaceholderExpiry {
    std::weak_ptr<ObjectTable> objects;
    std::weak_ptr<SafeObjType> entry;
    std::string key;

    Status Schedule(std::chrono::steady_clock::time_point at) const
    {
        // TimerQueue runs zero-delay callbacks inline, including from callers holding the entry lock.
        const auto delay = std::max<int64_t>(1, TimeoutDuration::CeilUsToMs(RemainingUs(at)));
        TimerQueue::TimerImpl timer;
        return TimerQueue::GetInstance()->AddTimer(delay, [task = *this] { task.Reap(); }, timer);
    }

    void Reap(bool rearm = true) const
    {
        auto table = objects.lock();
        auto current = entry.lock();
        if (table == nullptr || current == nullptr) {
            return;
        }
        // The event-loop thread must not block on a first publication or an active growth operation.
        constexpr auto retry = std::chrono::milliseconds(100);
        auto next = std::chrono::steady_clock::now() + retry;
        auto rc = current->TryWLock();
        if (rc.IsOk()) {
            Raii unlock([&current] { current->WUnlock(); });
            auto *state = (*current)->GetAppendState();
            if (state == nullptr || (*current)->IsPublished()) {
                return;
            }
            auto expiry = state->RemoveExpiredReservations();
            if (!state->HasReservations()) {
                // Keep a possible local primary so the next Publish can retry its directory registration.
                if (!(*current)->stateInfo.IsPrimaryCopy() ||
                    (!state->DirectoryMayExist() && (*current)->GetCreateTime() == 0)) {
                    LOG_IF_ERROR(table->Erase(key, *current), "Erase abandoned Append reservation");
                }
                return;
            }
            if (expiry != std::chrono::steady_clock::time_point::max()) {
                next = expiry;
            }
        } else if (rc.GetCode() != K_TRY_AGAIN) {
            return;
        }
        if (rearm) {
            LOG_IF_ERROR(Schedule(next), "Rearm Append reservation cleanup");
        }
    }
};

void FillRedirect(WorkerRedirectPb &redirect, const std::string &target)
{
    redirect.set_request_not_executed(true);
    if (!target.empty()) {
        redirect.add_candidate_addresses(target);
    }
}

Status DemotePlaceholder(ObjectTable &table, const std::string &key, SafeObjType &entry, bool remoteAppend)
{
    RETURN_IF_NOT_OK(entry.WLock(false, GetRequestContext()->reqTimeoutDuration.CalcRealRemainingTimeUs()));
    Raii unlock([&entry] { entry.WUnlock(); });
    if (!entry->IsPublished()) {
        entry->stateInfo.SetPrimaryCopy(false);
        if (!remoteAppend) {
            // Master chose Set. Release the losing placeholder so an ordinary Set can use the local key.
            return table.Erase(key, entry);
        }
    }
    return Status::OK();
}

}  // namespace

WorkerOcServiceAppendImpl::WorkerOcServiceAppendImpl(WorkerOcServiceCrudParam &param, const HostPort &localAddress)
    : WorkerOcServiceCrudCommonApi(param), localAddress_(localAddress), address_(localAddress.ToString())
{
}

void WorkerOcServiceAppendImpl::BeginScaleIn(const cluster::MembershipEndpointView &membership)
{
    std::call_once(scaleInStart_, [this, &membership] {
        migrationReadyAt_ = Clock::now() + APPEND_SCALE_IN_GRACE;
        scaleInMembership_.store(&membership, std::memory_order_release);
    });
}

Status WorkerOcServiceAppendImpl::WaitForMigrationGrace(Clock::time_point deadline,
                                                        const cluster::CancellationToken &cancellation) const
{
    if (Clock::now() < migrationReadyAt_) {
        (void)cancellation.WaitUntil(std::min(migrationReadyAt_, deadline));
    }
    CHECK_FAIL_RETURN_STATUS(!cancellation.IsCancelled(), K_NOT_READY, "Append scale-in cancelled");
    CHECK_FAIL_RETURN_STATUS(Clock::now() < deadline, K_RPC_DEADLINE_EXCEEDED, "Append scale-in deadline exceeded");
    return Status::OK();
}

Status WorkerOcServiceAppendImpl::Create(const CreateReqPb &req, const std::string &tenantId,
                                         TbbCreatingAllocationTable &creating, CreateRspPb &resp)
{
    const auto clientId = ClientKey::Intern(req.client_id());
    const bool useShm = UseShmForAppend(clientId);
    if (scaleInMembership_.load(std::memory_order_acquire) && useShm) {
        RETURN_STATUS(K_NOT_READY, "Worker is draining for ScaleIn");
    }
    const auto now = std::chrono::steady_clock::now();
    const auto rpcLeft = GetRequestContext()->reqTimeoutDuration.CalcRealRemainingTimeUs();
    const auto rpcLeftMs = TimeoutDuration::CeilUsToMs(rpcLeft);
    const auto deadline = req.request_timeout() < rpcLeftMs ? now + std::chrono::milliseconds(req.request_timeout())
                                                            : now + std::chrono::microseconds(rpcLeft);
    const auto objectKey = TenantAuthManager::ConstructNamespaceUriWithTenantId(tenantId, req.object_key());
    ShmKey referenceId;
    RETURN_IF_NOT_OK(ReserveAllocationId(creating, req.allocation_id(), referenceId));
    Raii removeId([&creating, &referenceId] { (void)creating.erase(referenceId); });
    Reservation reservation;
    WorkerRedirectPb redirect;
    RETURN_IF_NOT_OK(Reserve(req, objectKey, deadline, reservation, redirect));
    if (redirect.request_not_executed()) {
        *resp.mutable_worker_redirect() = std::move(redirect);
        return Status::OK();
    }
    auto rc = FillCreateResponse(localAddress_, clientId, reservation.block, GetMetadataSize(), resp, useShm);
    // The upload deadline accounts for the interval. The allocation ID pins this client's block independently.
    const auto refTimeoutUs = std::chrono::duration_cast<std::chrono::microseconds>(
        deadline - std::chrono::steady_clock::now()).count();
    if (rc.IsOk() && refTimeoutUs <= 0) {
        rc = Status(K_RPC_DEADLINE_EXCEEDED, "Append reservation deadline exceeded");
    }
    if (rc.IsError()) {
        ReleaseReservation(reservation);
        return rc;
    }
    memoryRefTable_->AddWriteReference(clientId, referenceId, reservation.block,
                                       TimeoutDuration::CeilUsToMs(refTimeoutUs), !useShm);
    if (std::chrono::steady_clock::now() >= deadline) {
        LOG_IF_ERROR(memoryRefTable_->RemoveShmUnit(clientId, referenceId), "Release expired Append upload reference");
        ReleaseReservation(reservation);
        RETURN_STATUS(K_RPC_DEADLINE_EXCEEDED, "Append reservation deadline exceeded");
    }
    resp.set_append_offset(reservation.offset);
    return Status::OK();
}

Status WorkerOcServiceAppendImpl::QueryDirectory(const std::string &key, ObjectMetaPb &meta,
                                                 std::shared_ptr<worker::WorkerMasterOCApi> api)
{
    master::PureQueryMetaReqPb request;
    request.add_object_keys(key);
    request.set_address(address_);
    request.set_redirect(true);
    master::PureQueryMetaRspPb response;
    if (api == nullptr) {
        RETURN_IF_NOT_OK(workerMasterApiManager_->GetWorkerMasterApi(key, api));
    }
    auto send = [&api](auto &req, auto &rsp) { return api->PureQueryMeta(req, rsp); };
    RETURN_IF_NOT_OK((RedirectRetryWhenMetasMoving<decltype(request), decltype(response)>(
        request, response, send)));
    if (!response.info().empty()) {
        HostPort owner;
        RETURN_IF_NOT_OK(owner.ParseString(response.info(0).redirect_meta_address()));
        api = workerMasterApiManager_->GetWorkerMasterApi(owner);
        CHECK_FAIL_RETURN_STATUS(api != nullptr, K_NO_AVAILABLE_WORKER, "Append metadata owner is unavailable");
        request.set_redirect(false);
        response.Clear();
        RETURN_IF_NOT_OK((RedirectRetryWhenMetasMoving<decltype(request), decltype(response)>(
            request, response, send)));
    }
    if (!response.query_metas().empty()) {
        meta.Swap(response.mutable_query_metas(0)->mutable_meta());
    }
    return Status::OK();
}

Status WorkerOcServiceAppendImpl::Locate(const std::string &key, Reservation &reservation, std::string &target)
{
    std::shared_ptr<worker::WorkerMasterOCApi> api;
    if (std::exchange(reservation.lookupCreateOwner, false)) {
        RETURN_IF_NOT_OK(workerMasterApiManager_->GetWorkerMasterApiForCreate(key, api));
    }
    ObjectMetaPb meta;
    RETURN_IF_NOT_OK(QueryDirectory(key, meta, std::move(api)));
    if (meta.object_key().empty()) {
        if (auto *membership = scaleInMembership_.load(std::memory_order_acquire)) {
            auto candidates = membership->GetWriteCandidates(address_, key, 1);
            CHECK_FAIL_RETURN_STATUS(!candidates.empty(), K_NO_AVAILABLE_WORKER, "No Append creation target");
            target = std::move(candidates.front());
        }
        return Status::OK();
    }
    CHECK_FAIL_RETURN_STATUS(meta.is_append(), K_INVALID, "Append cannot overwrite a Set object");
    CHECK_FAIL_RETURN_STATUS(!meta.primary_address().empty(), K_NO_AVAILABLE_WORKER, "Append has no data Worker");
    if (meta.primary_address() != address_) {
        target = meta.primary_address();
        return Status::OK();
    }
    // Another first writer can install the entry while this request queries the directory.
    auto &entry = reservation.entry;
    auto rc = objectTable_->Get(key, entry);
    CHECK_FAIL_RETURN_STATUS(rc.GetCode() != K_NOT_FOUND, K_TRY_AGAIN, "Append data is no longer local");
    RETURN_IF_NOT_OK(rc);
    return Activate(key, *entry, meta.version(), true);
}

Status WorkerOcServiceAppendImpl::Reserve(const CreateReqPb &req, const std::string &objectKey,
                                          Clock::time_point deadline, Reservation &reservation,
                                          WorkerRedirectPb &redirect)
{
    CHECK_FAIL_RETURN_STATUS(req.is_routed() && req.data_size() != 0, K_INVALID,
                             "Invalid Append reservation request");
    std::string target;
    RETURN_IF_NOT_OK(ReserveInterval(objectKey, req.data_size(), req.initial_capacity_bytes(),
                                     req.max_append_total_bytes(), deadline, reservation, target));
    if (!target.empty()) {
        FillRedirect(redirect, target);
    }
    return Status::OK();
}

bool WorkerOcServiceAppendImpl::Reservation::CheckPrimary()
{
    const auto &object = **entry;
    const bool primary = object.stateInfo.IsPrimaryCopy();
    // Only a demoted first-write placeholder should follow the CreateMeta route.
    lookupCreateOwner = !primary && object.GetCreateTime() == 0 && !object.stateInfo.IsMigrationUnconfirmed();
    return primary;
}

Status WorkerOcServiceAppendImpl::ReserveOnBlock(Reservation &reservation, uint64_t size, Clock::time_point deadline)
{
    auto &entry = *reservation.entry;
    std::shared_ptr<ObjectAppendWaiter> handoff;
    uint64_t observed;
    Status rc;
    {
        RETURN_IF_NOT_OK(entry.RLock(true, RemainingUs(deadline)));
        Raii unlock([&entry] { entry.RUnlock(); });
        CHECK_FAIL_RETURN_STATUS(entry.Get() != nullptr, K_NO_SPACE, "Append entry is awaiting initialization");
        auto *state = entry->GetAppendState();
        CHECK_FAIL_RETURN_STATUS(state != nullptr, K_INVALID, "Append cannot overwrite a Set object");
        CHECK_FAIL_RETURN_STATUS(reservation.CheckPrimary(), K_NOT_OWNER, "Append is no longer primary");
        auto block = entry->GetShmUnit();
        rc = state->Reserve(size, deadline, block->GetSize() - metadataSize_, reservation.offset);
        if (rc.IsOk()) {
            reservation.shmId = block->GetId();
            reservation.block = std::move(block);
            return rc;
        }
        handoff = state->GetHandoffWaiter();
        if (!handoff) {
            return rc;
        }
        observed = handoff->Observe();
    }
    INJECT_POINT_NO_RETURN("worker.Append.waitForHandoff");
    handoff->WaitForChange(observed, deadline);
    return rc;
}

Status WorkerOcServiceAppendImpl::ReserveInterval(const std::string &key, uint64_t size, uint32_t initial,
                                                  uint64_t limit, Clock::time_point deadline, Reservation &reservation,
                                                  std::string &target)
{
    RETURN_IF_NOT_OK_EXCEPT(objectTable_->Get(key, reservation.entry), K_NOT_FOUND);
    bool retriedOwnerLookup = false;
    for (auto remaining = RemainingUs(deadline); remaining > 0; remaining = RemainingUs(deadline)) {
        bool inserted = false;
        if (reservation.entry == nullptr) {
            RETURN_IF_NOT_OK(Locate(key, reservation, target));
            RETURN_OK_IF_TRUE(!target.empty());
            if (reservation.entry == nullptr) {
                // ReserveGetAndLock returns a new entry write-locked and an existing entry unlocked.
                const auto lockUs = RemainingUs(deadline);
                CHECK_FAIL_RETURN_STATUS(lockUs > 0, K_RPC_DEADLINE_EXCEEDED, "Append reservation deadline exceeded");
                RETURN_IF_NOT_OK(
                    objectTable_->ReserveGetAndLock(key, reservation.entry, inserted, lockUs, false, false));
            }
        }
        Status rc;
        if (!inserted) {
            rc = ReserveOnBlock(reservation, size, deadline);
            RETURN_OK_IF_TRUE(rc.IsOk());
            if (rc.GetCode() == K_TRY_AGAIN && rc.GetExtra() == APPEND_FROZEN) {
                reservation.entry.reset();
                continue;
            }
        }
        if (inserted || rc.GetCode() == K_NO_SPACE || rc.GetExtra() == APPEND_QUOTA_BUSY) {
            rc = PrepareCapacity(key, reservation, size, initial, limit, inserted, deadline);
        }
        if (rc.GetCode() == K_NOT_OWNER || rc.GetCode() == K_NOT_FOUND) {
            CHECK_FAIL_RETURN_STATUS(!retriedOwnerLookup, K_TRY_AGAIN,
                                     "Local Append primary changed during reservation");
            retriedOwnerLookup = true;
            reservation.entry.reset();
            continue;
        }
        RETURN_IF_NOT_OK(rc);
    }
    RETURN_STATUS(K_RPC_DEADLINE_EXCEEDED, "Append reservation deadline exceeded");
}

Status WorkerOcServiceAppendImpl::AllocateAppendBlock(const std::string &key, uint64_t capacity,
                                                      std::shared_ptr<ShmUnit> &block)
{
    CHECK_FAIL_RETURN_STATUS(capacity <= std::numeric_limits<uint64_t>::max() - metadataSize_, K_OUT_OF_RANGE,
                             "Append block size overflow");
    return AllocateNewShmUnit(key, capacity, metadataSize_, false, evictionManager_, block);
}

Status WorkerOcServiceAppendImpl::AllocateExpandedBlock(const std::string &key, const ShmUnit &source, uint64_t tail,
                                                        uint64_t suffixSize, std::shared_ptr<ShmUnit> &expanded)
{
    const uint64_t oldCapacity = source.GetSize() - metadataSize_;
    uint64_t capacity = 0;
    RETURN_IF_NOT_OK(CalculatePayloadCapacity(oldCapacity, tail, suffixSize, 0, capacity));
    std::shared_ptr<ShmUnit> candidate;
    RETURN_IF_NOT_OK(AllocateAppendBlock(key, capacity, candidate));
    const auto *sourcePayload = static_cast<const uint8_t *>(source.GetPointer()) + metadataSize_;
    auto *newPayload = static_cast<uint8_t *>(candidate->GetPointer()) + metadataSize_;
    RETURN_IF_NOT_OK(HugeMemoryCopy(newPayload, capacity, sourcePayload, tail));
    expanded = std::move(candidate);
    return Status::OK();
}

Status WorkerOcServiceAppendImpl::Initialize(const std::string &key, SafeObjType &entry, uint64_t size,
                                             uint32_t initial, uint64_t limit)
{
    CHECK_FAIL_RETURN_STATUS(size <= EffectiveAppendTotalBytes(limit), K_OUT_OF_RANGE, "Append total size exceeded");
    uint64_t capacity = 0;
    RETURN_IF_NOT_OK(CalculatePayloadCapacity(0, 0, size, initial, capacity));
    std::shared_ptr<ShmUnit> block;
    RETURN_IF_NOT_OK(AllocateAppendBlock(key, capacity, block));
    auto object = std::make_unique<ObjCacheShmUnit>();
    object->SetAppend();
    object->GetAppendState()->SetLimit(limit);
    object->SetMetadataSize(metadataSize_);
    object->SetShmUnit(block);
    object->stateInfo.SetDataFormat(DataFormat::BINARY);
    object->stateInfo.SetEmpty(true);
    object->stateInfo.SetCacheInvalid(true);
    object->stateInfo.SetPrimaryCopy(true);
    entry.SetRealObject(std::move(object));
    return Status::OK();
}

Status WorkerOcServiceAppendImpl::PrepareCapacity(const std::string &key, Reservation &reservation, uint64_t size,
                                                  uint32_t initial, uint64_t limit, bool inserted,
                                                  Clock::time_point deadline)
{
    auto &entry = *reservation.entry;
    if (!inserted) {
        RETURN_IF_NOT_OK(entry.WLock(true, RemainingUs(deadline)));
    }
    std::shared_ptr<ObjectAppendWaiter> waiter;
    uint64_t sequence = 0;
    auto wake = deadline;
    {
        Raii unlock([&entry] { entry.WUnlock(); });
        if (entry.Get() == nullptr) {
            auto rc = Initialize(key, entry, size, initial, limit);
            if (rc.IsOk()) {
                rc = PlaceholderExpiry{ objectTable_, reservation.entry, key }.Schedule(deadline);
            }
            if (rc.IsError()) {
                LOG_IF_ERROR(objectTable_->Erase(key, entry), "Erase uninitialized Append entry");
            }
            return rc;
        }
        auto *state = entry->GetAppendState();
        CHECK_FAIL_RETURN_STATUS(state != nullptr, K_INVALID, "Append cannot overwrite a Set object");
        CHECK_FAIL_RETURN_STATUS(reservation.CheckPrimary(), K_NOT_OWNER, "Append primary is retiring");
        RETURN_OK_IF_TRUE(state->IsFrozen());
        wake = std::min(deadline, state->RemoveExpiredReservations());
        RETURN_IF_NOT_OK(state->CheckLimit(size));
        CHECK_FAIL_RETURN_STATUS(state->HasQuotaFor(size), K_TRY_AGAIN, "Append quota is reserved by in-flight writes");
        const auto block = entry->GetShmUnit();
        const auto tail = state->Tail();
        RETURN_OK_IF_TRUE(size <= block->GetSize() - metadataSize_ - tail);
        if (!state->HasReservations()) {
            std::shared_ptr<ShmUnit> expanded;
            RETURN_IF_NOT_OK(AllocateExpandedBlock(key, *block, tail, size, expanded));
            entry->SetShmUnit(expanded);
            return Status::OK();
        }
        waiter = state->GetWaiter();
        sequence = waiter->Observe();
    }
    waiter->WaitForChange(sequence, wake);
    return Status::OK();
}

void WorkerOcServiceAppendImpl::ReleaseReservation(const Reservation &reservation)
{
    FinishReservation(reservation.entry, reservation.block, reservation.offset, false);
}

Status WorkerOcServiceAppendImpl::Publish(const std::string &objectKey, const PublishReqPb &req,
                                          const std::vector<RpcMessage> &payloads, PublishRspPb &rsp)
{
    const bool uploaded = req.has_append_offset();
    CHECK_FAIL_RETURN_STATUS(req.is_routed() && req.data_size() != 0 && uploaded == !req.shm_id().empty() &&
                                 uploaded == payloads.empty(),
                             K_INVALID, "Append requires an uploaded interval or an inline suffix");
    Reservation reservation;
    if (uploaded) {
        RETURN_IF_NOT_OK(objectTable_->Get(objectKey, reservation.entry));
        reservation.shmId = ShmKey::Intern(req.shm_id());
        reservation.offset = req.append_offset();
    } else {
        std::string target;
        const auto remaining = GetRequestContext()->reqTimeoutDuration.CalcRealRemainingTimeUs();
        auto deadline = Clock::now() + std::chrono::microseconds(remaining);
        RETURN_IF_NOT_OK(ReserveInterval(objectKey, req.data_size(), req.initial_capacity_bytes(),
                                         req.max_append_total_bytes(), deadline, reservation, target));
        if (!target.empty()) {
            FillRedirect(*rsp.mutable_worker_redirect(), target);
            return Status::OK();
        }
    }
    Publication publication;
    auto rc = ClaimReservation(req, reservation, publication);
    if (rc.IsError() && !uploaded) {
        ReleaseReservation(reservation);
    }
    RETURN_IF_NOT_OK(rc);
    bool published = false;
    Raii finish([&] {
        FinishReservation(reservation.entry, reservation.block, reservation.offset, published,
                          !published && publication.directoryMayExist);
        if (!published) {
            PlaceholderExpiry{ objectTable_, reservation.entry, objectKey }.Reap(false);
        }
    });
    if (!uploaded) {
        RETURN_IF_NOT_OK(CopySuffix(payloads, req.data_size(), reservation.offset, metadataSize_, *reservation.block));
    }
    WorkerRedirectPb redirect;
    RETURN_IF_NOT_OK(ResolveGeneration(objectKey, req, reservation, publication, redirect));
    if (redirect.request_not_executed()) {
        *rsp.mutable_worker_redirect() = std::move(redirect);
        return Status::OK();
    }
    return CommitFragment(*reservation.entry, objectKey, reservation.offset, req, publication, published);
}

Status WorkerOcServiceAppendImpl::ClaimReservation(const PublishReqPb &req, Reservation &reservation,
                                                   Publication &publication)
{
    auto &entry = *reservation.entry;
    auto claim = [&](ObjectInterface &object) {
        auto *state = object.GetAppendState();
        CHECK_FAIL_RETURN_STATUS(state != nullptr, K_NOT_FOUND, "Append reservation block is not current");
        auto current = object.GetShmUnit();
        RETURN_IF_NOT_OK(state->BeginPublish(current, reservation.shmId, reservation.offset, req.data_size()));
        reservation.block = std::move(current);
        publication.version = object.GetCreateTime();
        publication.createTtl = object.GetTtlSecond();
        publication.writeMode = object.modeInfo.GetWriteMode();
        return Status::OK();
    };
    {
        RETURN_IF_NOT_OK(entry.RLock(false, GetRequestContext()->reqTimeoutDuration.CalcRealRemainingTimeUs()));
        Raii unlock([&entry] { entry.RUnlock(); });
        if (!entry->IsEmpty()) {
            return claim(*entry);
        }
    }
    RETURN_IF_NOT_OK(entry.WLock(false, GetRequestContext()->reqTimeoutDuration.CalcRealRemainingTimeUs()));
    Raii unlock([&entry] { entry.WUnlock(); });
    RETURN_IF_NOT_OK(claim(*entry));
    if (entry->IsEmpty()) {
        publication.firstClaim = true;
        publication.writeMode = static_cast<WriteMode>(req.write_mode());
        publication.createTtl = req.ttl_second();
        UpdateObjectEntry(ConsistencyType::CAUSAL, publication.writeMode, metadataSize_, entry);
        entry->SetTtlSecond(publication.createTtl);
        entry->stateInfo.SetEmpty(false);
    }
    return Status::OK();
}

Status WorkerOcServiceAppendImpl::ResolveGeneration(const std::string &key, const PublishReqPb &req,
                                                    const Reservation &reservation,
                                                    Publication &publication, WorkerRedirectPb &redirect)
{
    if (publication.version == 0) {
        auto &entry = *reservation.entry;
        master::CreateMetaReqPb request;
        auto *meta = request.mutable_meta();
        meta->set_object_key(key);
        meta->set_data_size(req.data_size());
        meta->set_is_append(true);
        meta->set_life_state(static_cast<uint32_t>(ObjectLifeState::OBJECT_PUBLISHED));
        meta->set_ttl_second(publication.createTtl);
        auto *config = meta->mutable_config();
        config->set_write_mode(static_cast<uint32_t>(publication.writeMode));
        config->set_data_format(static_cast<uint32_t>(DataFormat::BINARY));
        config->set_consistency_type(static_cast<uint32_t>(ConsistencyType::CAUSAL));
        request.set_address(address_);
        request.set_redirect(true);
        RETURN_IF_NOT_OK(Register(key, entry, request, publication, redirect));
        RETURN_OK_IF_TRUE(redirect.request_not_executed() || publication.firstClaim || !req.is_update_ttl());

        // CreateMeta can return a replacement's version when the key was recreated on this Worker.
        RETURN_IF_NOT_OK(entry.RLock(false, GetRequestContext()->reqTimeoutDuration.CalcRealRemainingTimeUs()));
        Raii unlock([&entry] { entry.RUnlock(); });
        const auto localVersion = entry->GetCreateTime();
        CHECK_FAIL_RETURN_STATUS(entry->GetShmUnit() == reservation.block &&
                                     (localVersion == 0 || localVersion == publication.version),
                                 K_NOT_FOUND, "Append generation changed before TTL refresh");
    }
    // A concurrent Publish can get the original version back from CreateMeta before the first local commit.
    // Honor this caller's explicit TTL refresh even in that interval.
    return req.is_update_ttl() ? RefreshTtl(key, publication.version, req.ttl_second()) : Status::OK();
}

Status WorkerOcServiceAppendImpl::Register(const std::string &key, SafeObjType &entry, master::CreateMetaReqPb &request,
                                           Publication &publication, WorkerRedirectPb &redirect)
{
    std::shared_ptr<worker::WorkerMasterOCApi> api;
    RETURN_IF_NOT_OK(workerMasterApiManager_->GetWorkerMasterApiForCreate(key, api));
    master::CreateMetaRspPb response;
    auto send = [&api](auto &req, auto &rsp) { return api->CreateMeta(req, rsp); };
    auto rc = RedirectRetryWhenMetaMoving<master::CreateMetaReqPb, master::CreateMetaRspPb>(
        request, response, api, send);
    publication.directoryMayExist = rc.IsOk() || IsRetryableRpcError(rc) || IsNonRetryableRpcError(rc);
    if (rc.IsOk()) {
        CHECK_FAIL_RETURN_STATUS(response.version() != 0, K_TRY_AGAIN,
                                 "Append directory registration could not be confirmed");
        publication.version = response.version();
        return Status::OK();
    }
    const bool conflict = rc.GetCode() == K_NOT_OWNER;
    if (!publication.directoryMayExist && !conflict && rc.GetCode() != K_INVALID) {
        return rc;
    }
    ObjectMetaPb meta;
    // Query the Master that rejected CreateMeta as the committed owner may still be leaving.
    if (QueryDirectory(key, meta, conflict ? api : nullptr).IsError() || meta.object_key().empty()) {
        return rc;
    }
    const bool localAppend = meta.is_append() && meta.primary_address() == address_;
    if (publication.directoryMayExist) {
        if (localAppend && meta.version() != 0) {
            publication.version = meta.version();
            return Status::OK();
        }
        return rc;
    }
    if (localAppend) {
        return rc;
    }
    RETURN_IF_NOT_OK(DemotePlaceholder(*objectTable_, key, entry, meta.is_append()));
    if (conflict && meta.is_append() && !meta.primary_address().empty()) {
        FillRedirect(redirect, meta.primary_address());
        return Status::OK();
    }
    return rc;
}

Status WorkerOcServiceAppendImpl::RefreshTtl(const std::string &key, uint64_t version, uint32_t ttl)
{
    master::UpdateMetaReqPb request;
    request.set_object_key(key);
    request.set_address(address_);
    request.set_redirect(true);
    request.set_ttl_second(ttl);
    request.set_append_version(version);
    master::UpdateMetaRspPb response;
    std::shared_ptr<worker::WorkerMasterOCApi> api;
    RETURN_IF_NOT_OK(workerMasterApiManager_->GetWorkerMasterApi(key, api));
    auto send = [&api](auto &req, auto &rsp) { return api->UpdateMeta(req, rsp); };
    RETURN_IF_NOT_OK((RedirectRetryWhenMetaMoving<decltype(request), decltype(response)>(
        request, response, api, send)));
    CHECK_FAIL_RETURN_STATUS(response.version() == version, K_TRY_AGAIN, "Append TTL refresh was not confirmed");
    return Status::OK();
}

Status WorkerOcServiceAppendImpl::CommitFragment(SafeObjType &entry, const std::string &objectKey, uint64_t offset,
                                                 const PublishReqPb &req, const Publication &pub, bool &published)
{
    const auto version = pub.version;
    bool updateTtl = false;
    AppendRecordPb record;
    record.set_offset(offset);
    record.set_data_size(req.data_size());
    auto applyCommit = [&]() -> Status {
        auto &object = *entry;
        const auto localVersion = object.GetCreateTime();
        auto *append = object.GetAppendState();
        CHECK_FAIL_RETURN_STATUS(append != nullptr && object.stateInfo.IsPrimaryCopy() &&
                                 (localVersion == version || (localVersion == 0 && !object.IsPublished())),
                                 K_NOT_FOUND, "Append primary changed before local publication");
        if (updateTtl) {
            object.SetTtlSecond(AppendRecoveryTtl(version, req.ttl_second()));
        }
        RETURN_IF_NOT_OK(append->PublishRecord(record));
        published = true;
        if (!object.IsPublished()) {
            object.SetCreateTime(version);
            object.SetLifeState(ObjectLifeState::OBJECT_PUBLISHED);
            object.stateInfo.SetCacheInvalid(false);
            object.stateInfo.SetIncompleted(false);
            object.stateInfo.SetNeedToDelete(false);
        }
        evictionManager_->OnRefill(objectKey, object.GetShmUnit()->GetMigratableSize());
        return Status::OK();
    };
    {
        RETURN_IF_NOT_OK(entry.RLock());
        Raii unlock([&entry]() { entry.RUnlock(); });
        if (req.is_update_ttl() && !pub.firstClaim) {
            const auto ttl = AppendRecoveryTtl(version, req.ttl_second());
            updateTtl = entry->GetTtlSecond() != ttl;
        }
        if (entry->IsPublished() && !updateTtl) {
            return applyCommit();
        }
    }
    // Recompute a changed TTL under the write lock in case another renewal committed in the meantime.
    RETURN_IF_NOT_OK(entry.WLock());
    Raii unlock([&entry]() { entry.WUnlock(); });
    return applyCommit();
}

void WorkerOcServiceAppendImpl::FinishReservation(const std::shared_ptr<SafeObjType> &entry,
                                                  const std::shared_ptr<ShmUnit> &block, uint64_t offset,
                                                  bool committed, bool directoryMayExist)
{
    if (entry == nullptr || block == nullptr) {
        return;
    }
    if (entry->RLock().IsOk()) {
        Raii unlock([&entry]() { entry->RUnlock(); });
        auto &object = **entry;
        // The reservation belongs to the block it was made on. A replaced object has none to retire.
        if (auto *append = object.GetAppendState(); append != nullptr && object.GetShmUnit() == block) {
            append->FinishReservation(offset, committed, directoryMayExist);
        }
    }
}

namespace {
// Write one contiguous SHM range to a UB receive buffer and wait for the completion.
Status WriteUbRange(const UrmaRemoteAddrPb &remote, const LocalSgeInfo &source,
                    const std::optional<UrmaLateCompletionContext> &lateCompletionContext,
                    std::vector<uint64_t> &eventKeys, UrmaWriteFailure *failure,
                    const std::shared_ptr<UrmaSendLaneLease> &lane, const std::shared_ptr<void> &localBufferOwner)
{
    const uint8_t dstChipId = remote.has_chip_id() ? static_cast<uint8_t>(remote.chip_id()) : INVALID_CHIP_ID;
    if (lane != nullptr) {
        return UrmaWritePayloadWithLane(remote, source.segAddr, source.segSize, source.sgeAddr, source.readOffset,
                                        source.writeSize, source.metaDataSize, source.srcChipId, dstChipId, true,
                                        eventKeys, lane, nullptr, failure, lateCompletionContext, localBufferOwner);
    }
    return UrmaWritePayload(remote, source.segAddr, source.segSize, source.sgeAddr, source.readOffset,
                            source.writeSize, source.metaDataSize, source.srcChipId, dstChipId, true, eventKeys,
                            nullptr, failure, lateCompletionContext, localBufferOwner);
}

void RecordGatherPostFailure(Status &status, UrmaWriteFailure *failure)
{
    int providerStatus = 0;
    if (status.GetCode() == K_URMA_ERROR && status.HasExtra() &&
        Uri::StrToInt(status.GetExtra().c_str(), providerStatus)) {
        if (failure != nullptr) {
            failure->providerStatus = providerStatus;
        }
        status.WithExtra("");
    }
}

std::optional<Status> TryWriteAppendUbGather(
    const GetObjEntryParams &params, const UrmaRemoteAddrPb &remote, uint64_t capacity, LocalSgeInfo source,
    uint64_t &bytesWritten, UrmaWriteFailure *failure,
    const std::optional<UrmaLateCompletionContext> &lateCompletionContext,
    const std::shared_ptr<UrmaSendLaneLease> &lane)
{
    const auto &records = params.appendRecords;
    std::vector<LocalSgeInfo> sources;
    sources.reserve(records.size());
    source.metaDataSize = params.metaSize;
    uint64_t remaining = capacity;
    for (const auto &record : records) {
        source.readOffset = record.offset();
        source.writeSize = std::min(record.data_size(), remaining);
        if (source.writeSize == 0) {
            break;
        }
        sources.push_back(source);
        remaining -= source.writeSize;
    }
    const auto &address = remote.request_address();
    const RemoteSegInfo target{ remote.seg_va(), remote.seg_data_offset(), address.host(), address.port(),
                                remote.has_chip_id() ? static_cast<uint8_t>(remote.chip_id()) : INVALID_CHIP_ID };
    if (failure != nullptr) {
        *failure = {};
    }
    std::vector<uint64_t> eventKeys;
    auto rc = lane != nullptr
                  ? UrmaGatherWriteWithLane(target, sources, false, eventKeys, lane, lateCompletionContext,
                                            params.shmUnit)
                  : UrmaGatherWrite(target, sources, false, eventKeys, lateCompletionContext, &remote,
                                    params.shmUnit);
    if (rc.IsError()) {
        RecordGatherPostFailure(rc, failure);
        return rc.GetCode() == K_OUT_OF_RANGE ? std::nullopt : std::optional<Status>(std::move(rc));
    }
    auto remainingTime = [] { return GetRequestContext()->reqTimeoutDuration.CalcRemainingTime(); };
    rc = WaitFastTransportEventWithFailure(eventKeys, remainingTime, [](Status &status) { return status; }, failure);
    if (rc.IsOk()) {
        bytesWritten = capacity - remaining;
    } else if (!NeedDelayReleaseShmUnit(rc)) {
        return Status(K_URMA_ERROR, rc.ToString());
    }
    return rc;
}
}  // namespace

Status WorkerOcServiceAppendImpl::Activate(const std::string &key, SafeObjType &entry, uint64_t version,
                                           bool allowFirstWriter)
{
    RETURN_IF_NOT_OK(entry.WLock());
    Raii unlock([&entry] { entry.WUnlock(); });
    RETURN_OK_IF_TRUE(allowFirstWriter && entry->stateInfo.IsPrimaryCopy() && entry->GetCreateTime() == 0);
    CHECK_FAIL_RETURN_STATUS(entry->IsAppend() && entry->GetCreateTime() == version, K_TRY_AGAIN,
                             "Append generation changed during handoff");
    RETURN_OK_IF_TRUE(entry->stateInfo.IsPrimaryCopy());
    CHECK_FAIL_RETURN_STATUS(entry->stateInfo.IsMigrationUnconfirmed(), K_TRY_AGAIN, "Append handoff is not staged");
    entry->stateInfo.SetPrimaryCopy(true);
    entry->SetAddress(address_);
    if (entry->IsPublished()) {
        evictionManager_->OnRefill(key, entry->GetShmUnit()->GetMigratableSize());
    }
    return Status::OK();
}

Status WorkerOcServiceAppendImpl::ResolveStaged(const std::string &key, SafeObjType &entry, bool draining)
{
    ObjectMetaPb meta;
    RETURN_IF_NOT_OK(QueryDirectory(key, meta));
    if (meta.is_append() && meta.primary_address() == address_) {
        return Activate(key, entry, meta.version());
    }
    RETURN_IF_NOT_OK(entry.WLock());
    Raii unlock([&entry] { entry.WUnlock(); });
    // During scale-in drain, discard the staged copy even if the original source is still primary.
    if (entry->stateInfo.IsMigrationUnconfirmed() &&
        (draining || meta.version() != entry->GetCreateTime() || meta.primary_address() != entry->GetAddress())) {
        RETURN_IF_NOT_OK(objectTable_->Erase(key, entry));
        RETURN_STATUS(K_NOT_FOUND, "Append handoff is obsolete");
    }
    RETURN_STATUS(K_NO_AVAILABLE_WORKER, "Append primary is not local");
}

Status WorkerOcServiceAppendImpl::FreezeForMigration(const std::string &key, SafeObjType &entry,
                                                     Clock::time_point deadline,
                                                     const cluster::CancellationToken &cancellation,
                                                     MigrationInfo &info, LocalRead *read)
{
    for (auto remaining = RemainingUs(deadline); remaining > 0; remaining = RemainingUs(deadline)) {
        CHECK_FAIL_RETURN_STATUS(!cancellation.IsCancelled(), K_NOT_READY, "Append handoff cancelled");
        RETURN_IF_NOT_OK(entry.WLock(false, remaining));
        std::shared_ptr<ObjectAppendWaiter> waiter;
        uint64_t observed;
        auto wake = deadline;
        {
            Raii unlock([&entry] { entry.WUnlock(); });
            auto *state = entry->GetAppendState();
            CHECK_FAIL_RETURN_STATUS(state != nullptr && entry->stateInfo.IsPrimaryCopy(), K_NOT_OWNER,
                                     "Append source changed before migration");
            RETURN_IF_NOT_OK(state->Freeze());
            wake = std::min(deadline, state->RemoveExpiredReservations());
            if (!state->HasReservations()) {
                if (!entry->IsPublished() && !state->DirectoryMayExist() && entry->GetCreateTime() == 0) {
                    return objectTable_->Erase(key, entry);
                }
                info.set_object_key(key);
                info.set_version(entry->GetCreateTime());
                info.set_data_size(entry->GetDataSize());
                info.set_max_append_total_bytes(state->Limit());
                if (read != nullptr && info.data_size() > 0) {
                    return ReadLocalAppendLocked(key, entry, *read);
                }
                return Status::OK();
            }
            waiter = state->GetWaiter();
            observed = waiter->Observe();
        }
        INJECT_POINT_NO_RETURN("worker.Append.drainingReservations");
        waiter->WaitForChange(observed, wake);
    }
    RETURN_STATUS(K_RPC_DEADLINE_EXCEEDED, "Append handoff timed out draining reservations");
}

Status WorkerOcServiceAppendImpl::RetireSource(const std::string &key, SafeObjType &entry, uint64_t version)
{
    RETURN_IF_NOT_OK(entry.WLock());
    Raii unlock([&entry] { entry.WUnlock(); });
    auto *state = entry->GetAppendState();
    CHECK_FAIL_RETURN_STATUS(state && state->IsFrozen() && entry->GetCreateTime() == version, K_TRY_AGAIN,
                             "Append source changed during handoff");
    ObjectKV object(key, entry);
    return ClearObject(object);
}

Status WorkerOcServiceAppendImpl::CheckSource(const std::string &key, SafeObjType &entry, MigrationInfo &info)
{
    ObjectMetaPb meta;
    RETURN_IF_NOT_OK(QueryDirectory(key, meta));
    const uint64_t version = info.version();
    if (meta.object_key().empty() || !meta.is_append() || meta.primary_address() != address_ ||
        (version != 0 && version != meta.version())) {
        info.Clear();
        return RetireSource(key, entry, version);
    }
    // The first CreateMeta may have committed without a local publication.
    info.set_version(meta.version());
    return Status::OK();
}

Status WorkerOcServiceAppendImpl::PrepareSource(const std::string &key, MigrationSource &source, MigrationInfo &info,
                                                bool useUb, Clock::time_point deadline,
                                                const cluster::CancellationToken &cancellation)
{
    const auto remaining = RemainingUs(deadline);
    CHECK_FAIL_RETURN_STATUS(remaining > 0, K_RPC_DEADLINE_EXCEEDED, "Append migration deadline exceeded");
    auto &entry = source.entry;
    auto rc = objectTable_->Get(key, entry);
    RETURN_OK_IF_TRUE(rc.GetCode() == K_NOT_FOUND);
    RETURN_IF_NOT_OK(rc);
    bool retry;
    bool staged;
    {
        RETURN_IF_NOT_OK(entry->RLock(false, remaining));
        Raii unlock([&entry] { entry->RUnlock(); });
        const auto *state = (*entry)->GetAppendState();
        RETURN_OK_IF_TRUE(state == nullptr);
        retry = state->IsFrozen();
        staged = (*entry)->stateInfo.IsMigrationUnconfirmed();
    }
    if (staged) {
        rc = ResolveStaged(key, *entry, true);
        RETURN_OK_IF_TRUE(rc.GetCode() == K_NOT_FOUND);
        RETURN_IF_NOT_OK(rc);
    }
    RETURN_IF_NOT_OK(FreezeForMigration(key, *entry, deadline, cancellation, info, useUb ? nullptr : &source.read));
    RETURN_OK_IF_TRUE(info.object_key().empty());
    source.localVersion = info.version();
    if (retry || source.localVersion == 0) {
        RETURN_IF_NOT_OK(CheckSource(key, *entry, info));
    }
    return Status::OK();
}

namespace {
Status NotifyAppendBatch(WorkerRemoteWorkerOCApi &target, const MigrateDataReqPb &batch, NotifyRemoteGetRspPb &rsp)
{
    NotifyRemoteGetReqPb req;
    req.set_addr(batch.worker_addr());
    for (const auto &info : batch.objects()) {
        req.add_object_keys(info.object_key());
        req.add_versions(info.version());
        auto *snapshot = req.add_append_migration();
        snapshot->set_data_size(info.data_size());
        snapshot->set_max_total_bytes(info.max_append_total_bytes());
    }
    return target.NotifyRemoteGet(req, rsp);
}
}  // namespace

Status WorkerOcServiceAppendImpl::PushAppendBatch(WorkerRemoteWorkerOCApi &target, MigrateDataReqPb &req,
                                                  const std::vector<MigrationSource> &sources,
                                                  NotifyRemoteGetRspPb &rsp)
{
    std::vector<MemView> payloads;
    for (int i = 0; i < req.objects_size(); ++i) {
        const auto &snapshot = sources[i].read.snapshot;
        if (!snapshot) {
            continue;  // Unpublished directory entry.
        }
        auto *info = req.mutable_objects(i);
        auto *base = static_cast<uint8_t *>(snapshot->shmUnit->GetPointer()) + snapshot->metaSize;
        for (const auto &record : snapshot->appendRecords) {
            info->add_part_index(static_cast<uint32_t>(payloads.size()));
            payloads.emplace_back(base + record.offset(), record.data_size());
        }
        req.set_bytes_send(req.bytes_send() + snapshot->dataSize);
    }
    MigrateDataRspPb result;
    auto rc = target.MigrateData(req, payloads, result);
    if (result.has_ub_health_summary()) {
        rsp.mutable_ub_health_summary()->Swap(result.mutable_ub_health_summary());
    }
    RETURN_IF_NOT_OK(rc);
    rsp.set_limit_rate(result.limit_rate());
    rsp.set_remain_bytes(result.remain_bytes());
    std::unordered_set<std::string> confirmed(result.success_ids().begin(), result.success_ids().end());
    for (const auto &info : req.objects()) {
        if (confirmed.count(info.object_key()) == 0) {
            rsp.add_failed_object_keys(info.object_key());
        }
    }
    return Status::OK();
}

Status WorkerOcServiceAppendImpl::Migrate(const std::vector<std::string> &keys, WorkerRemoteWorkerOCApi &target,
                                          bool useUb, NotifyRemoteGetRspPb &rsp, Clock::time_point deadline,
                                          const cluster::CancellationToken &cancellation)
{
    ScopedRequestContext ctx;
    const auto remaining = RemainingUs(deadline);
    CHECK_FAIL_RETURN_STATUS(remaining > 0, K_RPC_DEADLINE_EXCEEDED, "Append migration deadline exceeded");
    ApiDeadlineGuard guard(remaining, InUs{});
    GetRequestContext()->reqTimeoutDuration.InitUs(remaining);
    MigrateDataReqPb batch;
    batch.set_worker_addr(address_);
    batch.set_type(MigrateType::SCALE_DOWN);
    std::vector<MigrationSource> sources;
    std::vector<std::string> failed;
    for (const auto &key : keys) {
        MigrationSource source;
        MigrationInfo info;
        auto rc = PrepareSource(key, source, info, useUb, deadline, cancellation);
        if (rc.IsError()) {
            failed.push_back(key);
        } else if (!info.object_key().empty()) {
            batch.add_objects()->Swap(&info);
            sources.emplace_back(std::move(source));
        }
    }
    if (!sources.empty()) {
        CHECK_FAIL_RETURN_STATUS(!cancellation.IsCancelled(), K_NOT_READY, "Append handoff cancelled");
        INJECT_POINT_NO_RETURN("worker.Append.beforeHandoff");
        RETURN_IF_NOT_OK(useUb ? NotifyAppendBatch(target, batch, rsp) : PushAppendBatch(target, batch, sources, rsp));
        INJECT_POINT("worker.Append.afterHandoff");
    } else {
        rsp.set_remain_bytes(UINT64_MAX);  // No RPC was sent, so there is no capacity or rate feedback.
    }
    std::unordered_set<std::string> pending(rsp.failed_object_keys().begin(), rsp.failed_object_keys().end());
    for (int i = 0; i < batch.objects_size(); ++i) {
        const auto &key = batch.objects(i).object_key();
        const auto &source = sources[i];
        if (pending.count(key) == 0 && RetireSource(key, *source.entry, source.localVersion).IsError()) {
            failed.push_back(key);
        }
    }
    rsp.mutable_failed_object_keys()->Add(failed.begin(), failed.end());
    return Status::OK();
}

Status WorkerOcServiceAppendImpl::ReadLocalSize(const std::string &key, LocalRead &read, bool tryOnly,
                                                uint64_t primaryVersion)
{
    read.snapshot.reset();
    std::shared_ptr<SafeObjType> entry;
    auto rc = objectTable_->Get(key, entry);
    CHECK_FAIL_RETURN_STATUS(rc.GetCode() != K_NOT_FOUND, K_NO_AVAILABLE_WORKER, "Append primary is no longer local");
    RETURN_IF_NOT_OK(rc);
    rc = tryOnly ? entry->TryRLock()
                 : entry->RLock(false, GetRequestContext()->reqTimeoutDuration.CalcRealRemainingTimeUs());
    CHECK_FAIL_RETURN_STATUS(rc.GetCode() != K_NOT_FOUND, K_NO_AVAILABLE_WORKER, "Append primary is gone");
    RETURN_IF_NOT_OK(rc);
    if (!tryOnly && primaryVersion == 0) {
        return ReadAppendAndUnlock(key, *entry, read, true);
    }
    Raii unlock([&entry] { entry->RUnlock(); });
    const auto &object = **entry;
    // Only this size query may use the directory result. The staged entry stays non-primary.
    if (!tryOnly && primaryVersion != 0 && object.HasCompleteUnconfirmedPayload() &&
        object.GetCreateTime() == primaryVersion && object.IsAppend() && object.IsPublished() &&
        !object.stateInfo.IsNeedToDelete()) {
        read.dataSize = object.GetDataSize();
        return Status::OK();
    }
    return ReadLocalAppendLocked(key, *entry, read, true);
}

Status WorkerOcServiceAppendImpl::ReadAppendAndUnlock(const std::string &key, SafeObjType &entry,
                                                      LocalRead &read, bool sizeOnly)
{
    if (entry->stateInfo.IsMigrationUnconfirmed()) {
        entry.RUnlock();
        RETURN_IF_NOT_OK(ResolveStaged(key, entry));
        RETURN_IF_NOT_OK(entry.RLock(false, GetRequestContext()->reqTimeoutDuration.CalcRealRemainingTimeUs()));
    }
    Raii unlock([&entry] { entry.RUnlock(); });
    return ReadLocalAppendLocked(key, entry, read, sizeOnly);
}

Status WorkerOcServiceAppendImpl::ReadLocalAppendLocked(const std::string &key, SafeObjType &entry, LocalRead &read,
                                                        bool sizeOnly)
{
    const auto &object = *entry;
    const auto *state = object.GetAppendState();
    CHECK_FAIL_RETURN_STATUS(state != nullptr && object.IsPublished() && object.stateInfo.IsPrimaryCopy() &&
                                 !object.stateInfo.IsCacheInvalid() && object.IsShmUnitExistsAndComplete(),
                             K_NO_AVAILABLE_WORKER, "Append object has no readable local primary");
    if (sizeOnly) {
        read.dataSize = object.GetDataSize();
        return Status::OK();
    }
    auto snapshot = GetObjEntryParams::Create(key, entry);
    RETURN_IF_NOT_OK(state->ReadSnapshot(snapshot->appendRecords, snapshot->dataSize));
    read.snapshot = std::move(snapshot);
    return Status::OK();
}

Status WorkerOcServiceAppendImpl::BuildTcpPayload(const GetObjEntryParams &params, RpcMessage &payload)
{
    const auto dataSize = params.dataSize;
    CHECK_FAIL_RETURN_STATUS(dataSize <= std::numeric_limits<size_t>::max(), K_RUNTIME_ERROR,
                            "Append payload size exceeds addressable memory");
    auto *source = static_cast<uint8_t *>(params.shmUnit->GetPointer()) + params.metaSize;
    if (params.appendRecords.size() == 1) {
        const auto &record = params.appendRecords.front();
        std::unique_ptr<std::shared_ptr<ShmUnit>> owner(new (std::nothrow) std::shared_ptr<ShmUnit>(params.shmUnit));
        CHECK_FAIL_RETURN_STATUS(owner != nullptr, K_OUT_OF_MEMORY, "Cannot retain Append TCP payload block");
        auto release = [](void *, void *hint) { delete static_cast<std::shared_ptr<ShmUnit> *>(hint); };
        RETURN_IF_NOT_OK(payload.TransferOwnership(source + record.offset(), static_cast<size_t>(dataSize),
                                                   release, owner.get()));
        (void)owner.release();
        return Status::OK();
    }

    RETURN_IF_NOT_OK(payload.AllocMem(static_cast<size_t>(dataSize)));

    auto *destination = static_cast<uint8_t *>(payload.Data());
    uint64_t copied = 0;
    for (const auto &record : params.appendRecords) {
        RETURN_IF_NOT_OK(HugeMemoryCopy(destination + copied, dataSize - copied, source + record.offset(),
                                        record.data_size()));
        copied += record.data_size();
    }
    return Status::OK();
}

Status WorkerOcServiceAppendImpl::WriteToUb(const GetObjEntryParams &params, const UrmaRemoteAddrPb &remote,
                                            uint64_t capacity, uint64_t &bytesWritten, UrmaWriteFailure *failure,
                                            const std::optional<UrmaLateCompletionContext> &lateCompletionContext,
                                            const std::shared_ptr<UrmaSendLaneLease> &lane)
{
    bytesWritten = 0;
    CHECK_FAIL_RETURN_STATUS(IsUrmaEnabled() && !remote.has_pipeline_rh2d_req_id(), K_NOT_SUPPORTED,
                             "Append requires standard UB transfer");
    CHECK_FAIL_RETURN_STATUS(remote.seg_data_offset() <= UINT64_MAX - remote.seg_va() &&
                                 capacity <= UINT64_MAX - remote.seg_va() - remote.seg_data_offset(),
                             K_INVALID, "Append UB destination range overflows");

    const auto &block = params.shmUnit;
    const auto base = reinterpret_cast<uint64_t>(block->GetPointer());
    LocalSgeInfo source{};
    GetSegmentInfoFromShmUnit(block, base, source.segAddr, source.segSize);
    source.srcChipId = NumaIdToChipId(block->GetNumaId());
    source.sgeAddr = base;
    const auto gather = TryWriteAppendUbGather(params, remote, capacity, source, bytesWritten, failure,
                                               lateCompletionContext, lane);
    if (gather.has_value()) {
        if (NeedDelayReleaseShmUnit(*gather)) {
            DelayedReleaseShmManager::Instance().Add(block, std::chrono::milliseconds(DEFAULT_SHM_DELAY_RELEASE_MS));
        }
        return *gather;
    }
    UrmaRemoteAddrPb destination = remote;
    for (const auto &record : params.appendRecords) {
        // A fixed capacity is an earlier committed length. It may end inside a merged fragment.
        const auto writeSize = std::min(record.data_size(), capacity - bytesWritten);
        if (writeSize == 0) {
            break;
        }
        destination.set_seg_data_offset(remote.seg_data_offset() + bytesWritten);
        source.sgeAddr = base + params.metaSize + record.offset();
        source.writeSize = writeSize;
        std::vector<uint64_t> eventKeys;
        auto rc = WriteUbRange(destination, source, lateCompletionContext, eventKeys, failure, lane, params.shmUnit);
        if (rc.IsError()) {
            if (NeedDelayReleaseShmUnit(rc) || !eventKeys.empty()) {
                // The transport may still read the block. Keep it until it has stopped.
                DelayedReleaseShmManager::Instance().Add(block,
                                                        std::chrono::milliseconds(DEFAULT_SHM_DELAY_RELEASE_MS));
            }
            return rc;
        }
        bytesWritten += writeSize;
        if (bytesWritten == capacity) {
            break;
        }
    }
    return Status::OK();
}

std::vector<std::string> WorkerOcServiceAppendImpl::CollectLocalSizes(
    const std::vector<std::string> &keys, std::unordered_map<std::string, uint64_t> &sizes)
{
    std::vector<std::string> unresolved;
    for (const auto &key : keys) {
        LocalRead read;
        if (ReadLocalSize(key, read, true).IsOk()) {
            sizes.emplace(key, read.dataSize);
        } else {
            unresolved.emplace_back(key);
        }
    }
    return unresolved;
}

Status WorkerOcServiceAppendImpl::QuerySizes(const std::vector<master::QueryMetaInfoPb> &queryMetas,
                                             std::unordered_map<std::string, uint64_t> &sizes)
{
    sizes.reserve(sizes.size() + queryMetas.size());
    Status lastRc;
    std::unordered_map<std::string, QueryObjectInfoReqPb> groups;
    for (const auto &queryMeta : queryMetas) {
        const auto &meta = queryMeta.meta();
        const auto &key = meta.object_key();
        if (!meta.is_append()) {
            sizes.emplace(key, meta.data_size());
            continue;
        }
        sizes.erase(key);
        const auto &primary = meta.primary_address();
        if (primary.empty()) {
            lastRc = Status(K_NO_AVAILABLE_WORKER, "Append object has no data worker");
        } else if (primary == address_) {
            LocalRead read;
            const auto rc = ReadLocalSize(key, read, false, meta.version());
            if (rc.IsError()) {
                lastRc = rc;
            } else {
                sizes.insert_or_assign(key, read.dataSize);
            }
        } else {
            groups[primary].add_object_keys(key);
        }
    }
    for (auto &[address, request] : groups) {
        const auto rc = QuerySizesFromWorker(localAddress_, address, request, sizes);
        if (rc.IsError()) {
            lastRc = rc;
        }
    }
    return lastRc;
}

Status WorkerOcServiceAppendImpl::QuerySizesFromWorker(const HostPort &local, const std::string &address,
                                                       QueryObjectInfoReqPb &request,
                                                       std::unordered_map<std::string, uint64_t> &sizes)
{
    std::shared_ptr<WorkerRemoteWorkerOCApi> workerApi;
    RETURN_IF_NOT_OK(CreateRemoteWorkerApi(address, local, workerApi));
    QueryObjectInfoRspPb response;
    RETURN_IF_NOT_OK(workerApi->QueryObjectInfo(request, response));
    CHECK_FAIL_RETURN_STATUS(response.results_size() == request.object_keys_size(), K_RUNTIME_ERROR,
                             "Object info query response count does not match");

    Status lastRc;
    for (int i = 0; i < response.results_size(); ++i) {
        const auto &item = response.results(i);
        const Status rc(static_cast<StatusCode>(item.error().error_code()), item.error().error_msg());
        if (rc.IsError()) {
            lastRc = rc;
            continue;
        }
        sizes.insert_or_assign(request.object_keys(i), item.data_size());
    }
    return lastRc;
}

Status WorkerOcServiceAppendImpl::PrepareRemoteRead(const GetObjEntryParams &params, const GetObjectRemoteReqPb &req,
                                                    GetObjectRemoteRspPb &rsp, std::vector<RpcMessage> &payload,
                                                    bool useTcpFallback)
{
    CHECK_FAIL_RETURN_STATUS(req.read_offset() == 0 && !req.has_ucp_info() && !req.has_hixl_reader() &&
                                 req.comm_id().empty(), K_NOT_SUPPORTED,
                             "Append remote Get requires a whole-object TCP or UB read");
    CHECK_FAIL_RETURN_STATUS(req.version() == 0 || req.version() == params.version, K_NO_AVAILABLE_WORKER,
                             "Append object version changed");
    CHECK_FAIL_RETURN_STATUS(params.dataSize <= static_cast<uint64_t>(std::numeric_limits<int64_t>::max()),
                             K_OUT_OF_RANGE, "Append result size exceeds the wire range");
    rsp.set_data_size(static_cast<int64_t>(params.dataSize));
    rsp.set_create_time(static_cast<int64_t>(params.version));
    rsp.set_life_state(static_cast<uint32_t>(params.lifeState));

    if (!req.has_urma_info()) {
        // TCP returns the complete published value.
        RpcMessage message;
        RETURN_IF_NOT_OK(BuildTcpPayload(params, message));
        payload.emplace_back(std::move(message));
        rsp.set_data_source(DATA_IN_PAYLOAD);
        return Status::OK();
    }

    if (req.data_size() == 0) {
        rsp.mutable_error()->set_error_code(K_OC_REMOTE_GET_NOT_ENOUGH);
        return Status(K_OC_REMOTE_GET_NOT_ENOUGH, "Append UB read requires the committed length");
    }
    RETURN_OK_IF_TRUE(useTcpFallback);
    CHECK_FAIL_RETURN_STATUS(IsUrmaEnabled(), K_NOT_SUPPORTED, "UB transport is unavailable");
    return Status::OK();
}
}  // namespace object_cache
}  // namespace datasystem
