/**
 * Copyright (c) Huawei Technologies Co., Ltd. 2022. All rights reserved.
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
 * Description: Defines object reference info class ObjectMemoryRefTable class and ObjectGlobalRefTable.
 */
#include "datasystem/common/object_cache/object_ref_info.h"

#include <algorithm>
#include <chrono>
#include <cmath>

#include "datasystem/common/immutable_string/immutable_string.h"
#include "datasystem/common/inject/inject_point.h"
#include "datasystem/common/log/log.h"
#include "datasystem/common/log/trace.h"
#include "datasystem/common/metrics/kv_metrics.h"
#include "datasystem/common/constants.h"
#include "datasystem/common/flags/flags.h"
#include "datasystem/common/rpc/rpc_constants.h"
#include "datasystem/common/shared_memory/allocator.h"
#include "datasystem/common/shared_memory/delayed_release_shm_manager.h"
#include "datasystem/common/string_intern/string_ref.h"
#include "datasystem/common/util/format.h"
#include "datasystem/common/util/raii.h"
#include "datasystem/common/util/strings_util.h"
#include "datasystem/common/util/thread_local.h"
#include "datasystem/common/util/timer.h"
#include "datasystem/common/util/uuid_generator.h"
#include "datasystem/utils/status.h"

DS_DECLARE_uint64(shm_ref_hard_reclaim_timeout_ms);

namespace datasystem {
namespace object_cache {
namespace {
constexpr uint64_t SHM_REF_RECONCILE_MIN_EXPIRE_MS = 1000UL;
constexpr uint64_t SHM_REF_RECONCILE_MAX_EXPIRE_MS = RPC_TIMEOUT;
constexpr uint64_t SHM_REF_FLUSH_INTERVAL_MS = 1000UL;
constexpr size_t MAX_MAYBE_EXPIRED_SHM_IDS_PER_RECONCILE = 1024;
uint64_t GetCurrentTimeMs()
{
    INJECT_POINT("shm_ref.GetCurrentTimeMs", [](uint64_t value) { return value; });
    return static_cast<uint64_t>(GetSteadyClockTimeStampMs());
}
uint64_t GetMaybeExpiredDeadlineMs(int64_t requestTimeoutMs)
{
    auto expireMs = std::min<uint64_t>(std::max<int64_t>(requestTimeoutMs, SHM_REF_RECONCILE_MIN_EXPIRE_MS),
                                       SHM_REF_RECONCILE_MAX_EXPIRE_MS);
    return GetCurrentTimeMs() + expireMs;
}
void DelayHixlWriteRelease(const std::shared_ptr<ShmUnit> &unit)
{
    DelayedReleaseShmManager::Instance().Add(unit, std::chrono::milliseconds(DEFAULT_SHM_DELAY_RELEASE_MS));
}

// Return the count before decrementing so the caller can identify the 1 -> 0 transition.
int32_t DecrementShmRefCount(ShmUnit &unit, const ShmKey &referenceId)
{
    auto count = unit.GetRefCount();
    for (auto expected = count; count > 0; count = expected) {
        if (unit.refCount.compare_exchange_weak(expected, count - 1)) {
            return count;
        }
    }
    LOG(WARNING) << "Cannot decrease SHM reference count " << count << ", referenceId: " << referenceId
                 << ", shmId: " << unit.GetId();
    return 0;
}
}  // namespace

SharedMemoryRefTable::SharedMemoryRefTable()
{
    if (maybeExpiredFlushThread_ != nullptr) {
        return;
    }
    maybeExpiredFlushExit_ = false;
    maybeExpiredFlushPost_.Clear();
    maybeExpiredFlushThread_ = std::make_unique<Thread>([this]() {
        auto traceGuard = Trace::Instance().SetTraceNewID(Trace::GenerateComponentTraceId("ShmRefFlush"));
        while (!maybeExpiredFlushExit_) {
            (void)maybeExpiredFlushPost_.WaitFor(SHM_REF_FLUSH_INTERVAL_MS);
            if (maybeExpiredFlushExit_) {
                break;
            }
            FlushMaybeExpiredQueue(GetCurrentTimeMs());
        }
    });
}

SharedMemoryRefTable::~SharedMemoryRefTable()
{
    if (maybeExpiredFlushThread_ == nullptr) {
        return;
    }
    maybeExpiredFlushExit_ = true;
    maybeExpiredFlushPost_.Set();
    maybeExpiredFlushThread_->join();
}

Status SharedMemoryRefTable::GetShmUnit(const ShmKey &shmId, std::shared_ptr<ShmUnit> &shmUnit)
{
    TbbMemoryObjectRefTable::const_accessor shmAccessor;
    auto found = shmRefTable_.find(shmAccessor, shmId);
    // A reservation release ID is not a physical allocation for ordinary Publish.
    if (!found || shmAccessor->second.first->GetId() != shmId) {
        RETURN_STATUS(K_NOT_FOUND, FormatString("Get a not found shm: %s ", shmId));
    }
    shmUnit = shmAccessor->second.first;
    return Status::OK();
}

bool SharedMemoryRefTable::ContainsShmUnit(const ShmKey &shmId) const
{
    TbbMemoryObjectRefTable::const_accessor accessor;
    return shmRefTable_.find(accessor, shmId);
}

void SharedMemoryRefTable::ClientTableGetOrInsert(const ClientKey &clientId,
                                                  TbbMemoryClientRefTable::const_accessor &accessor,
                                                  bool countEachReference)
{
    // return read lock until the end of scope.
    while (!clientRefTable_.find(accessor, clientId)) {
        TbbMemoryClientRefTable::accessor writeAccessor;
        // Add write lock to avoid multiple insertions.
        if (clientRefTable_.insert(writeAccessor, clientId)) {
            auto clientInfo = std::make_shared<MemoryClientRefs>(countEachReference, countEachReference);
            writeAccessor->second = std::move(clientInfo);
        }
    }
}

void SharedMemoryRefTable::InitShmRefForClient(const ClientKey &clientId, bool supportMultiShmRefCount)
{
    LOG(INFO) << "Initializing shared memory reference for client " << clientId
              << ", supportMultiShmRefCount: " << supportMultiShmRefCount;
    TbbMemoryClientRefTable::accessor accessor;
    if (clientRefTable_.insert(accessor, clientId)) {
        // Set isUniqueCnt to false if the client supports multiple shared memory reference counts,
        auto clientInfo = std::make_shared<MemoryClientRefs>(supportMultiShmRefCount, false);
        accessor->second = std::move(clientInfo);
    } else if (accessor->second->transient) {
        accessor->second->transient = false;
    } else {
        LOG(WARNING) << "Client " << clientId << " already exists";
    }
    accessor->second->registered = true;
}

void SharedMemoryRefTable::AddShmUnit(const ClientKey &clientId, std::shared_ptr<ShmUnit> &shmUnit,
                                      int64_t requestTimeoutMs, bool reclaimable)
{
    TbbMemoryClientRefTable::const_accessor clientAccessor;
    ClientTableGetOrInsert(clientId, clientAccessor);
    AddShmUnit(clientAccessor, shmUnit->GetId(), shmUnit, requestTimeoutMs, reclaimable);
}

void SharedMemoryRefTable::AddWriteReference(const ClientKey &clientId, const ShmKey &referenceId,
                                             std::shared_ptr<ShmUnit> &unit, int64_t requestTimeoutMs, bool reclaimable)
{
    TbbMemoryClientRefTable::const_accessor client;
    ClientTableGetOrInsert(clientId, client, true);
    AddShmUnit(client, referenceId, unit, requestTimeoutMs, reclaimable);
}

Status SharedMemoryRefTable::PinHixlWrites(const TbbMemoryClientRefTable::const_accessor &writer,
                                           const std::vector<std::shared_ptr<ShmUnit>> &units,
                                           uint64_t requestTimeoutMs)
{
    const auto &client = writer->first;
    const uint64_t deadlineMs = writer->second->registered ? 0 : GetCurrentTimeMs() + requestTimeoutMs;
    std::lock_guard<std::mutex> lock(hixlWriteMutex_);
    size_t inserted = 0;
    Raii rollback([&] {
        for (size_t i = 0; i < inserted; ++i) {
            if (units[i]) {
                TakeHixlWriteLocked(hixlWrites_.find(units[i]->GetId()));
            }
        }
    });
    auto insertPins = [&] {
        for (const auto &unit : units) {
            if (!unit) {
                ++inserted;
                continue;
            }
            auto pin = hixlWrites_.emplace(unit->GetId(),
                                           PendingHixlWrite{ writerAllocations_.end(), unit, deadlineMs });
            if (!pin.second) {
                return;
            }
            ++inserted;
            pin.first->second.owner = writerAllocations_.emplace(client, unit->GetId());
            if (deadlineMs) {
                maybeExpiredShmStagingQueue_.push({ 0, deadlineMs, client, unit->GetId(), ExpiryAction::HIXL_WRITE });
            }
        }
    };
    RETURN_IF_EXCEPTION_OCCURS(insertPins());
    CHECK_FAIL_RETURN_STATUS(inserted == units.size(), K_DUPLICATED, "HIXL allocation is already in use");
    inserted = 0;
    return Status::OK();
}

Status SharedMemoryRefTable::CompleteHixlWrites(const std::string &tenant, const ClientKey &client,
                                                const std::vector<ShmKey> &ids, const std::function<Status()> &publish,
                                                bool delayRelease)
{
    std::vector<std::shared_ptr<ShmUnit>> completed;
    RETURN_IF_EXCEPTION_OCCURS(completed.reserve(ids.size()));
    {
        std::lock_guard<std::mutex> lock(hixlWriteMutex_);
        for (const auto &id : ids) {
            auto it = hixlWrites_.find(id);
            CHECK_FAIL_RETURN_STATUS(!publish || it != hixlWrites_.end(), K_NOT_FOUND,
                                     "No pending HIXL write for this allocation");
            if (it != hixlWrites_.end()) {
                CHECK_FAIL_RETURN_STATUS(it->second.owner->first == client && it->second.unit->GetTenantId() == tenant,
                                         K_NOT_AUTHORIZED, "HIXL allocation belongs to another writer");
            }
        }
        for (const auto &id : ids) {
            auto it = hixlWrites_.find(id);
            if (it != hixlWrites_.end()) {
                completed.emplace_back(TakeHixlWriteLocked(it));
            }
        }
    }
    // Keep the allocation and reference through publication. Object-table work runs outside the pin lock.
    Raii release([&] {
        for (const auto &unit : completed) {
            if (delayRelease) {
                DelayHixlWriteRelease(unit);
            }
            LOG_IF_ERROR(RemoveShmUnit(client, unit->GetId()), "Return HIXL allocation");
        }
    });
    return publish ? publish() : Status::OK();
}

Status SharedMemoryRefTable::AddReadReference(const ClientKey &clientId, std::shared_ptr<ShmUnit> &unit,
                                              int64_t requestTimeoutMs)
{
    CHECK_FAIL_RETURN_STATUS(unit && !unit->GetId().Empty(), K_INVALID, "Read allocation has no shm_id");
    TbbMemoryClientRefTable::const_accessor client;
    // A forwarded reader may not have registered on this data Worker. Concurrent Gets need one ref per read.
    ClientTableGetOrInsert(clientId, client, true);
    CHECK_FAIL_RETURN_STATUS(client->second->CountsEachReference(), K_NOT_SUPPORTED,
                             "Counted read references required");
    AddShmUnit(client, unit->GetId(), unit, requestTimeoutMs, false);
    return Status::OK();
}

void SharedMemoryRefTable::AddShmUnit(const TbbMemoryClientRefTable::const_accessor &clientAccessor,
                                      const ShmKey &shmId, std::shared_ptr<ShmUnit> &shmUnit, int64_t requestTimeoutMs,
                                      bool reclaimable)
{
    const auto &clientId = clientAccessor->first;
    TbbMemoryObjectRefTable::accessor objectAccessor;
    const bool firstRef = clientAccessor->second->AddRef(shmId) && ++shmUnit->refCount == 1;
    if (!shmRefTable_.find(objectAccessor, shmId)) {
        shmRefTable_.emplace(objectAccessor, shmId, std::make_pair(shmUnit, std::unordered_set<ClientKey>()));
    }

    objectAccessor->second.second.emplace(clientId);

    if (firstRef) {
        datasystem::memory::Allocator::Instance()->ChangeNoRefPageCount(-1);
        datasystem::memory::Allocator::Instance()->ChangeRefPageCount(1);
        metrics::GetGauge(static_cast<uint16_t>(metrics::KvMetricId::WORKER_SHM_REF_TABLE_BYTES))
            .Inc(static_cast<int64_t>(shmUnit->size));
    }
    RecordMaybeExpiredShm(clientId, shmId, requestTimeoutMs, reclaimable);
    METRIC_INC(metrics::KvMetricId::WORKER_SHM_REF_ADD_TOTAL);
    metrics::GetGauge(static_cast<uint16_t>(metrics::KvMetricId::WORKER_SHM_REF_TABLE_SIZE))
        .Set(static_cast<int64_t>(shmRefTable_.size()));
    VLOG(1) << "AddShmUnit for shmid: " << shmUnit->id << " client id: " << clientId;
}

void SharedMemoryRefTable::AddShmUnits(TbbMemoryClientRefTable::const_accessor &clientAccessor,
                                       std::vector<std::shared_ptr<ShmUnit>> &shmUnits, int64_t requestTimeoutMs,
                                       ExpiryAction action)
{
    TbbMemoryObjectRefTable::accessor objectAccessor;
    const ClientKey &clientId = clientAccessor->first;
    uint64_t addedCount = 0;
    uint64_t firstRefBytes = 0;
    for (auto &shmUnit : shmUnits) {
        if (shmUnit == nullptr) {
            continue;
        }
        const auto &shmId = shmUnit->GetId();
        const bool firstRef = clientAccessor->second->AddRef(shmId) && ++shmUnit->refCount == 1;
        if (!shmRefTable_.find(objectAccessor, shmId)) {
            shmRefTable_.emplace(objectAccessor, shmId,
                                 std::make_pair(shmUnit, std::unordered_set<ClientKey>{ clientId }));
        } else {
            objectAccessor->second.second.emplace(clientId);
        }
        objectAccessor.release();

        if (firstRef) {
            datasystem::memory::Allocator::Instance()->ChangeNoRefPageCount(-1);
            datasystem::memory::Allocator::Instance()->ChangeRefPageCount(1);
            firstRefBytes += shmUnit->size;
        }
        if (action != ExpiryAction::HIXL_WRITE) {
            RecordMaybeExpiredShm(clientId, shmId, requestTimeoutMs, action == ExpiryAction::HARD_RECLAIM);
        }
        ++addedCount;
        VLOG(1) << "AddShmUnit for shmid: " << shmUnit->id << " client id: " << clientId;
    }
    if (addedCount > 0) {
        METRIC_ADD(metrics::KvMetricId::WORKER_SHM_REF_ADD_TOTAL, addedCount);
        metrics::GetGauge(static_cast<uint16_t>(metrics::KvMetricId::WORKER_SHM_REF_TABLE_SIZE))
            .Set(static_cast<int64_t>(shmRefTable_.size()));
    }
    if (firstRefBytes > 0) {
        metrics::GetGauge(static_cast<uint16_t>(metrics::KvMetricId::WORKER_SHM_REF_TABLE_BYTES))
            .Inc(static_cast<int64_t>(firstRefBytes));
    }
}

Status SharedMemoryRefTable::RemoveShmUnit(const ClientKey &clientId, const ShmKey &shmId,
                                           std::shared_ptr<ShmUnit> *removedShmUnit)
{
    TbbMemoryClientRefTable::accessor clientAccessor;
    TbbMemoryObjectRefTable::accessor shmAccessor;

#ifdef WITH_TESTS
    INJECT_POINT("RemoveShmUnit.BeforeLookup");
#endif
    // first lock clientAccessor, then lock shmAccessor.
    auto found = clientRefTable_.find(clientAccessor, clientId);
    if (!found) {
        LOG(WARNING) << FormatString("The clientId not exists in clientRefTable_, clientId: %s, shmId: %s", clientId,
                                     shmId);
        return Status::OK();
    }
    if (!shmRefTable_.find(shmAccessor, shmId)) {
        VLOG(1) << FormatString("The shmId not exists in shmRefTable_, clientId: %s, shmId: %s", clientId, shmId);
        return Status::OK();
    }
    auto shmUnit = shmAccessor->second.first;
    if (removedShmUnit != nullptr) {
        // Retain ownership before table removal so delayed release can outlive the last client reference.
        *removedShmUnit = shmUnit;
    }
#ifdef WITH_TESTS
    INJECT_POINT("RemoveShmUnit");
#endif
    RemoveShmUnitDetail(clientId, false, shmAccessor, clientAccessor);
    if (clientAccessor->second->transient && clientAccessor->second->CheckIsRefIdsEmpty()) {
        clientRefTable_.erase(clientAccessor);
    }
    ClearMaybeExpiredShmIds(clientId, { shmId });
    METRIC_INC(metrics::KvMetricId::WORKER_SHM_REF_REMOVE_TOTAL);
    metrics::GetGauge(static_cast<uint16_t>(metrics::KvMetricId::WORKER_SHM_REF_TABLE_SIZE))
        .Set(static_cast<int64_t>(shmRefTable_.size()));
    VLOG(1) << "RemoveShmUnit for shmid: " << shmId << " client id: " << clientId;
    return Status::OK();
}

void SharedMemoryRefTable::RemoveShmUnitDetail(const ClientKey &clientId, bool forceRemoveClient,
                                               TbbMemoryObjectRefTable::accessor &shmAccessor,
                                               TbbMemoryClientRefTable::accessor &clientAccessor)
{
    const auto &shmUnit = shmAccessor->second.first;
    const auto &shmId = shmAccessor->first;
    // Step 1: Update Client Table.
    uint32_t refCount = 0;
    if (clientAccessor->second->RemoveAndGetRefCnt(shmId, refCount) &&
        DecrementShmRefCount(*shmUnit, shmId) == 1) {
        datasystem::memory::Allocator::Instance()->ChangeNoRefPageCount(1);
        datasystem::memory::Allocator::Instance()->ChangeRefPageCount(-1);
        metrics::GetGauge(static_cast<uint16_t>(metrics::KvMetricId::WORKER_SHM_REF_TABLE_BYTES))
            .Dec(static_cast<int64_t>(shmUnit->size));
    }

    // skip if the ref count for shmId is not zero.
    if (!forceRemoveClient && refCount > 0) {
        return;
    }
    auto &clientIds = shmAccessor->second.second;
    (void)clientIds.erase(clientId);
    if (clientIds.empty()) {
        VLOG(1) << FormatString("Erase shmId: %s", shmAccessor->first);
        if (!shmRefTable_.erase(shmAccessor)) {
            LOG(ERROR) << FormatString("Fail to erase shmId: %s", shmAccessor->first);
        }
    }
}

#ifdef WITH_TESTS
bool SharedMemoryRefTable::Contains(const ClientKey &clientId, const ShmKey &shmId) const
{
    TbbMemoryClientRefTable::accessor accessor;
    if (clientRefTable_.find(accessor, clientId)) {
        return accessor->second->Contains(shmId);
    }
    return false;
}
#endif

void SharedMemoryRefTable::GetClientRefIds(const ClientKey &clientId, std::vector<ShmKey> &shmIds) const
{
    TbbMemoryClientRefTable::accessor accessor;
    if (clientRefTable_.find(accessor, clientId)) {
        accessor->second->GetRefIds(shmIds);
    }
}

void SharedMemoryRefTable::RecordMaybeExpiredShm(const ClientKey &clientId, const ShmKey &shmId,
                                                 int64_t requestTimeoutMs, bool reclaimable)
{
    auto expireTimeMs = GetMaybeExpiredDeadlineMs(requestTimeoutMs);
    // Reclaimable items (create-未-publish orphans) use the hard reclaim deadline as their queue
    // pop time, so the background flush reclaims them directly when it fires (they never enter the
    // per-client maybeExpired table, which the client will not reconcile). Non-reclaimable items use
    // the soft deadline and follow the original table path for client reconciliation.
    if (reclaimable && FLAGS_shm_ref_hard_reclaim_timeout_ms > 0) {
        expireTimeMs += FLAGS_shm_ref_hard_reclaim_timeout_ms;
    }
    maybeExpiredShmStagingQueue_.push({ requestTimeoutMs, expireTimeMs, clientId, shmId,
                                       reclaimable ? ExpiryAction::HARD_RECLAIM : ExpiryAction::RECONCILE });
    VLOG(1) << "RecordMaybeExpiredShm: clientId=" << clientId << " shmId=" << shmId
               << " requestTimeoutMs=" << requestTimeoutMs << " expireTimeMs=" << expireTimeMs
               << " reclaimable=" << reclaimable;
}

void SharedMemoryRefTable::GetMaybeExpiredShmIds(const ClientKey &clientId, std::vector<ShmKey> &shmIds)
{
    shmIds.clear();
    std::shared_lock<std::shared_mutex> lock(maybeExpiredShmTableMutex_);
    auto iter = maybeExpiredShmTable_.find(clientId);
    if (iter == maybeExpiredShmTable_.end()) {
        return;
    }
    auto count = std::min(iter->second.size(), MAX_MAYBE_EXPIRED_SHM_IDS_PER_RECONCILE);
    shmIds.reserve(count);
    auto shmIter = iter->second.begin();
    for (size_t i = 0; i < count; ++i, ++shmIter) {
        shmIds.emplace_back(*shmIter);
    }
}

void SharedMemoryRefTable::ClearMaybeExpiredShmIds(const ClientKey &clientId, const std::vector<ShmKey> &shmIds)
{
    if (shmIds.empty()) {
        return;
    }
    std::lock_guard<std::shared_mutex> lock(maybeExpiredShmTableMutex_);
    auto iter = maybeExpiredShmTable_.find(clientId);
    if (iter == maybeExpiredShmTable_.end()) {
        return;
    }
    for (const auto &shmId : shmIds) {
        (void)iter->second.erase(shmId);
    }
    if (iter->second.empty()) {
        maybeExpiredShmTable_.erase(iter);
    }
}

void SharedMemoryRefTable::ReleaseConfirmedHixlWrites(const ClientKey &clientId, const std::vector<ShmKey> &ids)
{
    std::vector<std::shared_ptr<ShmUnit>> abandoned;
    {
        std::lock_guard<std::mutex> lock(hixlWriteMutex_);
        if (writerAllocations_.find(clientId) != writerAllocations_.end()) {
            abandoned.reserve(ids.size());
            for (const auto &id : ids) {
                auto it = hixlWrites_.find(id);
                if (it != hixlWrites_.end() && it->second.owner->first == clientId) {
                    abandoned.emplace_back(TakeHixlWriteLocked(it));
                }
            }
        }
    }
    for (const auto &unit : abandoned) {
        DelayHixlWriteRelease(unit);
    }
}

void SharedMemoryRefTable::ReconcileClientShmRefs(const ClientKey &clientId,
                                                  const std::vector<ShmKey> &confirmedExpiredShmIds,
                                                  std::vector<ShmKey> &maybeExpiredShmIds)
{
    // clear confirmed expired shm ids.
    for (const auto &shmId : confirmedExpiredShmIds) {
        LOG(INFO) << "confirmed expired, try decreasing ref count for " << shmId << ", client: " << clientId;
        Status rc = RemoveShmUnit(clientId, shmId);
        if (rc.IsError()) {
            LOG(WARNING) << FormatString("[ObjectKey %s] DoDecrease failed, error: %s", shmId, rc.ToString());
        }
    }

    ClearMaybeExpiredShmIds(clientId, confirmedExpiredShmIds);
    GetMaybeExpiredShmIds(clientId, maybeExpiredShmIds);
}

Status SharedMemoryRefTable::RemoveClient(const ClientKey &clientId)
{
    TbbMemoryClientRefTable::accessor clientAccessor;
    const bool found = clientRefTable_.find(clientAccessor, clientId);
    // MultiCreate holds the client accessor until it pins the targets.
    std::vector<std::shared_ptr<ShmUnit>> abandoned;
    {
        std::lock_guard<std::mutex> lock(hixlWriteMutex_);
        auto range = writerAllocations_.equal_range(clientId);
        for (auto it = range.first; it != range.second;) {
            auto write = hixlWrites_.find((it++)->second);
            abandoned.emplace_back(TakeHixlWriteLocked(write));
        }
    }
    for (const auto &unit : abandoned) {
        DelayHixlWriteRelease(unit);
    }
    if (!found) {
        return Status::OK();
    }
    std::vector<ShmKey> shmIds;
    clientAccessor->second->GetRefIds(shmIds);
    uint64_t removedCount = 0;
    for (const auto &shmId : shmIds) {
        TbbMemoryObjectRefTable::accessor shmAccessor;
        if (!shmRefTable_.find(shmAccessor, shmId)) {
            continue;
        }
        RemoveShmUnitDetail(clientId, true, shmAccessor, clientAccessor);
        ++removedCount;
    }
    if (removedCount > 0) {
        METRIC_ADD(metrics::KvMetricId::WORKER_SHM_REF_REMOVE_TOTAL, removedCount);
        METRIC_ADD(metrics::KvMetricId::WORKER_REMOVE_CLIENT_REFS_TOTAL, removedCount);
        metrics::GetGauge(static_cast<uint16_t>(metrics::KvMetricId::WORKER_SHM_REF_TABLE_SIZE))
            .Set(static_cast<int64_t>(shmRefTable_.size()));
    }
    clientRefTable_.erase(clientAccessor);
    std::lock_guard<std::shared_mutex> lock(maybeExpiredShmTableMutex_);
    maybeExpiredShmTable_.erase(clientId);
    return Status::OK();
}

std::shared_ptr<ShmUnit> SharedMemoryRefTable::TakeHixlWriteLocked(HixlWrites::iterator write)
{
    auto unit = std::move(write->second.unit);
    if (write->second.owner != writerAllocations_.end()) {
        writerAllocations_.erase(write->second.owner);
    }
    hixlWrites_.erase(write);
    return unit;
}

void SharedMemoryRefTable::ExpireHixlWrite(const MaybeExpiredShmItem &item)
{
    std::shared_ptr<ShmUnit> unit;
    {
        std::lock_guard<std::mutex> lock(hixlWriteMutex_);
        auto it = hixlWrites_.find(item.shmId);
        if (it == hixlWrites_.end() || it->second.owner->first != item.clientId
            || it->second.deadlineMs != item.expireTimeMs) {
            return;
        }
        unit = TakeHixlWriteLocked(it);
    }
    DelayHixlWriteRelease(unit);
    LOG_IF_ERROR(RemoveShmUnit(item.clientId, item.shmId), "Return expired HIXL allocation");
}

void SharedMemoryRefTable::FlushMaybeExpiredQueue(uint64_t nowMs)
{
    std::vector<MaybeExpiredShmItem> hixlItems;
    std::vector<MaybeExpiredShmItem> expiredItems;
    std::vector<MaybeExpiredShmItem> hardReclaimItems;
    size_t queueSize = 0;
    {
        std::lock_guard<std::shared_mutex> lockForQueue(maybeExpiredShmQueueMutex_);
        MaybeExpiredShmItem staged;
        while (maybeExpiredShmStagingQueue_.try_pop(staged)) {
            maybeExpiredShmQueue_.push(std::move(staged));
        }
        queueSize = maybeExpiredShmQueue_.size();
        while (!maybeExpiredShmQueue_.empty() && maybeExpiredShmQueue_.top().expireTimeMs <= nowMs) {
            auto item = maybeExpiredShmQueue_.top();
            // Reclaimable items carry the hard-reclaim deadline as their expireTimeMs (set in
            // RecordMaybeExpiredShm), so a pop here means the hard timeout fired -> reclaim.
            // Non-reclaimable items carry the soft deadline -> move to the per-client table.
            if (item.action == ExpiryAction::HIXL_WRITE) {
                hixlItems.push_back(item);
            } else if (item.action == ExpiryAction::HARD_RECLAIM && FLAGS_shm_ref_hard_reclaim_timeout_ms > 0) {
                hardReclaimItems.push_back(item);
            } else {
                expiredItems.push_back(item);
            }
            maybeExpiredShmQueue_.pop();
        }
    }

    constexpr int logIntervalSec = 120;
    LOG_EVERY_T(INFO, logIntervalSec) << "The size of maybeExpiredShmQueue_ is " << queueSize
                                      << ", the size of shmRefTable_ is " << shmRefTable_.size();

    for (const auto &item : hixlItems) {
        ExpireHixlWrite(item);
    }
    MoveExpiredToMaybeTable(expiredItems);

    HardReclaimExpiredShmUnits(hardReclaimItems);
}

void SharedMemoryRefTable::MoveExpiredToMaybeTable(const std::vector<MaybeExpiredShmItem> &expiredItems)
{
    std::vector<MaybeExpiredShmItem> failedItems;
    for (const auto &item : expiredItems) {
        if (!ClientContainsShm(item.clientId, item.shmId)) {
            continue;
        }
        std::lock_guard<std::shared_mutex> lockForTable(maybeExpiredShmTableMutex_);
        auto &shmIds = maybeExpiredShmTable_[item.clientId];
        if (!shmIds.emplace(item.shmId).second) {
            failedItems.emplace_back(item);
        }
    }
    // delay if already expired, re-insert into queue
    for (const auto &item : failedItems) {
        RecordMaybeExpiredShm(item.clientId, item.shmId, item.requestTimeoutMs,
                              item.action == ExpiryAction::HARD_RECLAIM);
    }
}

void SharedMemoryRefTable::HardReclaimExpiredShmUnits(const std::vector<MaybeExpiredShmItem> &hardReclaimItems)
{
    // Proactively reclaim hard-expired shm units that the client never came back to reconcile.
    // Safe because PublishImpl removes the client ref whenever a publish RPC is issued under
    // ClientShmEnabled=false, so anything still in shmRefTable_ here was never published (no
    // ObjectMeta bound). RemoveShmUnit currently always returns OK (not-found is OK); if a future
    // change makes it return an error, re-arm so the next tick retries instead of dropping the item.
    // Reclaim outside the queue/table locks (caller collected items) to keep the client->shm lock order.
    if (hardReclaimItems.empty()) {
        return;
    }
    size_t reclaimedThisTick = 0;
    size_t requeuedThisTick = 0;
    for (const auto &item : hardReclaimItems) {
        if (!ClientContainsShm(item.clientId, item.shmId)) {
            continue;  // already released via Reconcile/RemoveClient/destructor
        }
        VLOG(1) << "[SHM_REF_HARD_RECLAIM] remove shm " << item.shmId << " for client " << item.clientId
                << ", soft deadline " << item.expireTimeMs << " passed hard timeout "
                << FLAGS_shm_ref_hard_reclaim_timeout_ms << "ms";
        Status rc = RemoveShmUnit(item.clientId, item.shmId);
        if (rc.IsError()) {
            RecordMaybeExpiredShm(item.clientId, item.shmId, item.requestTimeoutMs,
                                  item.action == ExpiryAction::HARD_RECLAIM);
            ++requeuedThisTick;
        } else {
            METRIC_INC(metrics::KvMetricId::WORKER_SHM_REF_HARD_RECLAIM_TOTAL);
            ++reclaimedThisTick;
        }
        ClearMaybeExpiredShmIds(item.clientId, { item.shmId });
    }
    if (reclaimedThisTick == 0 && requeuedThisTick == 0) {
        return;
    }
    LOG_EVERY_T(WARNING, LOG_TIME_LIMIT_LEVEL2)
        << "[SHM_REF_HARD_RECLAIM] tick reclaimed=" << reclaimedThisTick
        << ", requeued=" << requeuedThisTick
        << ", hardCandidates=" << hardReclaimItems.size()
        << ", shmRefTableSize=" << shmRefTable_.size();
}

bool SharedMemoryRefTable::ClientContainsShm(const ClientKey &clientId, const ShmKey &shmId) const
{
    TbbMemoryClientRefTable::const_accessor accessor;
    if (!clientRefTable_.find(accessor, clientId)) {
        return false;
    }
    return accessor->second->Contains(shmId);
}
}  // namespace object_cache
}  // namespace datasystem
