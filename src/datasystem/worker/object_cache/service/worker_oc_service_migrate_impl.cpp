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

#include "datasystem/common/util/uuid_generator.h"
#include "datasystem/worker/object_cache/service/worker_oc_service_migrate_impl.h"

#include <algorithm>
#include <cstdint>
#include <iterator>
#include <memory>
#include <sstream>
#include <unordered_map>
#include <unordered_set>
#include <utility>
#include <vector>

#include <google/protobuf/repeated_field.h>

#include "datasystem/common/iam/tenant_auth_manager.h"
#include "datasystem/common/inject/inject_point.h"
#include "datasystem/common/log/log.h"
#include "datasystem/common/object_cache/object_append_state.h"
#include "datasystem/common/rpc/rpc_message.h"
#include "datasystem/common/string_intern/string_ref.h"
#include "datasystem/common/util/request_context.h"
#include "datasystem/common/util/format.h"
#include "datasystem/common/util/rpc_util.h"
#include "datasystem/common/util/status_helper.h"
#include "datasystem/common/util/strings_util.h"
#include "datasystem/object/object_enum.h"
#include "datasystem/protos/master_object.pb.h"
#include "datasystem/protos/master_object.service.rpc.pb.h"
#include "datasystem/utils/status.h"
#include "datasystem/worker/object_cache/object_kv.h"
#include "datasystem/worker/object_cache/obj_cache_shm_unit.h"
#include "datasystem/worker/object_cache/service/worker_oc_service_append_impl.h"
#include "datasystem/worker/object_cache/service/worker_oc_service_get_impl.h"
#include "datasystem/worker/object_cache/worker_master_oc_api.h"
#include "datasystem/worker/object_cache/worker_oc_eviction_manager.h"
#include "datasystem/worker/object_cache/spill/worker_oc_spill.h"

DS_DECLARE_uint32(data_migrate_rate_limit_mb);

using datasystem::worker::WorkerMasterOCApi;

constexpr double MIGRATE_SCALE_DOWN_HIGH_WATER_FACTOR = 0.95;

namespace datasystem {
namespace object_cache {

namespace {
template <typename ObjectList>
std::unordered_set<std::string> CollectRequestObjectKeys(const ObjectList &objects)
{
    std::unordered_set<std::string> objectKeys;
    std::transform(objects.begin(), objects.end(), std::inserter(objectKeys, objectKeys.end()),
                   [](const auto &info) { return info.object_key(); });
    return objectKeys;
}

bool IsAppendMigration(const MigrateDataReqPb &req)
{
    return !req.objects().empty() && req.objects(0).max_append_total_bytes() != 0;
}

using PayloadParts = std::vector<std::pair<const uint8_t *, uint64_t>>;

Status CollectPayloadParts(const MigrateDataReqPb::ObjectInfoPb &info, const std::vector<RpcMessage> &payloads,
                           PayloadParts &parts)
{
    const auto &indices = info.part_index();
    CHECK_FAIL_RETURN_STATUS_PRINT_ERROR(!indices.empty(), K_RUNTIME_ERROR,
                                         FormatString("[Migrate Data] [%s] Missing part index", info.object_key()));
    parts.reserve(indices.size());
    for (const auto index : indices) {
        CHECK_FAIL_RETURN_STATUS_PRINT_ERROR(
            index < payloads.size(), K_RUNTIME_ERROR,
            FormatString("[Migrate Data] [%s] Payload index %u out of range, count: %zu", info.object_key(), index,
                         payloads.size()));
        const auto &payload = payloads[index];
        parts.emplace_back(static_cast<const uint8_t *>(payload.Data()), payload.Size());
    }
    return Status::OK();
}
}  // namespace

WorkerOcServiceMigrateImpl::WorkerOcServiceMigrateImpl(WorkerOcServiceCrudParam &initParam,
                                                       std::shared_ptr<ThreadPool> memcpyThreadPool,
                                                       const std::string &localAddr,
                                                       std::shared_ptr<MigrateDataRateController> rateController,
                                                       WorkerOcServiceAppendImpl *appendService)
    : WorkerOcServiceCrudCommonApi(initParam),
      memcpyThreadPool_(std::move(memcpyThreadPool)),
      localAddr_(localAddr),
      rateController_(std::move(rateController)),
      appendService_(appendService)
{
}

Status WorkerOcServiceMigrateImpl::CheckResource(const MigrateDataReqPb &req, MigrateDataRspPb &rsp)
{
    bool oom = false;
    switch (req.type()) {
        case MigrateType::SCALE_DOWN:
            oom = !IsMemoryAvailable(0, req.type()) && (IsAppendMigration(req) || !IsSpillAvaialble());
            break;
        case MigrateType::SPILL:
        case MigrateType::REBALANCE_KEEP_LOCAL:
            // A rebalance target can already be at the high water mark while still containing evictable objects.
            // Defer the exact-size decision to SaveDataWithObjectLocked, which uses the regular
            // allocate-evict-retry path. Rejecting here prevents heat eviction from recycling cold migrated data.
            oom = false;
            break;
        default:
            RETURN_STATUS(StatusCode::K_INVALID, "Invalid migrate type");
    }
    RETURN_OK_IF_TRUE(!oom);

    std::unordered_set<std::string> failedIds;
    std::transform(req.objects().begin(), req.objects().end(), std::inserter(failedIds, failedIds.end()),
                   [](const auto &info) { return info.object_key(); });
    FillMigrateDataResponse(req, {}, {}, failedIds, true, rsp);
    LOG(INFO) << "[Migrate Data] OOM";
    RETURN_STATUS(StatusCode::K_OUT_OF_MEMORY, "OOM");
}

Status WorkerOcServiceMigrateImpl::CheckMigrateDataAdmission(const MigrateDataReqPb &req, MigrateDataRspPb &rsp)
{
    auto fenceRc = ValidateRebalancePolicyFence(req.has_rebalance_policy_fence(), req.target_eviction_policy(),
                                                req.target_eviction_policy_epoch());
    if (fenceRc.IsError()) {
        std::unordered_set<std::string> failedIds;
        std::transform(req.objects().begin(), req.objects().end(), std::inserter(failedIds, failedIds.end()),
                       [](const auto &info) { return info.object_key(); });
        FillMigrateDataResponse(req, {}, {}, failedIds, false, rsp);
        return fenceRc;
    }
    auto rc = AcquireIncomingMigrationAdmission();
    if (rc.IsOk()) {
        return Status::OK();
    }
    std::unordered_set<std::string> failedIds;
    std::transform(req.objects().begin(), req.objects().end(), std::inserter(failedIds, failedIds.end()),
                   [](const auto &info) { return info.object_key(); });
    FillMigrateDataResponse(req, {}, {}, failedIds, false, rsp);
    rsp.set_scale_down_state(MigrateDataRspPb::DATA_MIGRATION_STARTED);
    return rc;
}

Status WorkerOcServiceMigrateImpl::ValidateRebalancePolicyFence(bool enabled, uint32_t targetPolicy,
                                                                uint64_t targetEpoch) const
{
    RETURN_OK_IF_TRUE(!enabled);
    CHECK_FAIL_RETURN_STATUS(evictionManager_ != nullptr, StatusCode::K_NOT_READY,
                             "Target eviction manager is not initialized");
    return evictionManager_->ValidateRebalancePolicy(targetPolicy, targetEpoch);
}

Status WorkerOcServiceMigrateImpl::AcquireIncomingMigrationAdmission()
{
    HostPort local;
    RETURN_IF_NOT_OK(local.ParseString(localAddr_));
    if (endpointPolicy_ != nullptr) {
        RETURN_IF_NOT_OK(endpointPolicy_->CheckDataPlaneAdmission(local, DataPlaneAdmissionRole::INCOMING_TARGET));
    }
    std::lock_guard<std::mutex> lock(incomingMigrationMutex_);
    const bool localExiting = exitRequested_ != nullptr && exitRequested_->load(std::memory_order_relaxed);
    CHECK_FAIL_RETURN_STATUS(!incomingMigrationAdmissionClosed_ && !incomingMigrationAdmissionPaused_ && !localExiting,
                             StatusCode::K_NOT_READY,
                             "Target Worker is exiting or migration admission is paused");
    ++incomingMigrationCount_;
    return Status::OK();
}

void WorkerOcServiceMigrateImpl::ReleaseIncomingMigrationAdmission()
{
    std::lock_guard<std::mutex> lock(incomingMigrationMutex_);
    if (incomingMigrationCount_ == 0) {
        LOG(ERROR) << "Incoming migration admission counter is already zero.";
        return;
    }
    --incomingMigrationCount_;
    if (incomingMigrationCount_ == 0) {
        incomingMigrationCv_.notify_all();
    }
}

Status WorkerOcServiceMigrateImpl::CloseIncomingMigrationAdmissionAndWait(
    std::chrono::steady_clock::time_point deadline)
{
    std::unique_lock<std::mutex> lock(incomingMigrationMutex_);
    incomingMigrationAdmissionClosed_.store(true, std::memory_order_release);
    INJECT_POINT_NO_RETURN("WorkerOcServiceMigrateImpl.CloseIncomingMigrationAdmissionAndWait.closed");
    if (incomingMigrationCount_ > 0) {
        LOG(INFO) << "[Graceful exit] Waiting for " << incomingMigrationCount_
                  << " admitted incoming migration request(s) to finish.";
    }
    const bool drained =
        incomingMigrationCv_.wait_until(lock, deadline, [this] { return incomingMigrationCount_ == 0; });
    if (!drained) {
        incomingMigrationDrainTimedOut_.store(true, std::memory_order_release);
        INJECT_POINT_NO_RETURN("WorkerOcServiceMigrateImpl.CloseIncomingMigrationAdmissionAndWait.timedOut");
        LOG(ERROR) << "[Graceful exit] Timed out with " << incomingMigrationCount_
                   << " incoming migration request(s) still running; admission remains closed.";
        RETURN_STATUS(StatusCode::K_RPC_DEADLINE_EXCEEDED,
                      "Timed out waiting for admitted incoming migrations to finish");
    }
    return Status::OK();
}

void WorkerOcServiceMigrateImpl::ReopenIncomingMigrationAdmissionAfterRejoin(
    const std::atomic<bool> &scaleInDataDrainStarted, const std::atomic<bool> &shutdownRequested)
{
    std::lock_guard<std::mutex> lock(incomingMigrationMutex_);
    const bool localExiting = exitRequested_ != nullptr && exitRequested_->load(std::memory_order_acquire);
    if (localExiting || shutdownRequested.load(std::memory_order_acquire)
        || scaleInDataDrainStarted.load(std::memory_order_acquire) || incomingMigrationCount_ != 0) {
        return;
    }
    incomingMigrationDrainTimedOut_.store(false, std::memory_order_release);
    incomingMigrationAdmissionClosed_.store(false, std::memory_order_release);
}

Status WorkerOcServiceMigrateImpl::PauseIncomingMigrationAdmissionAndCheckDrained()
{
    std::lock_guard<std::mutex> lock(incomingMigrationMutex_);
    CHECK_FAIL_RETURN_STATUS(!incomingMigrationAdmissionClosed_, StatusCode::K_NOT_READY,
                             "Incoming migration admission is closed");
    incomingMigrationAdmissionPaused_ = true;
    INJECT_POINT_NO_RETURN("WorkerOcServiceMigrateImpl.PauseIncomingMigrationAdmissionAndCheckDrained.afterPaused");
    RETURN_OK_IF_TRUE(incomingMigrationCount_ == 0);
    RETURN_STATUS(K_TRY_AGAIN, "Incoming migrations are still draining");
}

void WorkerOcServiceMigrateImpl::ResumeIncomingMigrationAdmission()
{
    std::lock_guard<std::mutex> lock(incomingMigrationMutex_);
    if (!incomingMigrationAdmissionClosed_.load(std::memory_order_acquire)) {
        incomingMigrationAdmissionPaused_ = false;
    }
}

Status WorkerOcServiceMigrateImpl::MigrateData(const MigrateDataReqPb &req, MigrateDataRspPb &rsp,
                                               std::vector<RpcMessage> payloads)
{
    LOG(INFO) << FormatString("[Migrate Data] Type: %d, Count: %d, Objects: %s",
                              static_cast<int>(req.type()), req.objects_size(), VectorToString(GetObjects(req)));
    INJECT_POINT("worker.migrate_service.return");
    RETURN_IF_NOT_OK(CheckMigrateDataAdmission(req, rsp));
    Raii admission([this] { ReleaseIncomingMigrationAdmission(); });
    INJECT_POINT_NO_RETURN("WorkerOcServiceMigrateImpl.MigrateData.afterAdmission");
    if (IsIncomingMigrationAdmissionClosed()) {
        std::unordered_set<std::string> failedIds;
        std::transform(req.objects().begin(), req.objects().end(), std::inserter(failedIds, failedIds.end()),
                       [](const auto &info) { return info.object_key(); });
        FillMigrateDataResponse(req, {}, {}, failedIds, false, rsp);
        rsp.set_scale_down_state(MigrateDataRspPb::DATA_MIGRATION_STARTED);
        return Status(StatusCode::K_NOT_READY, "admission closed before data processing");
    }
    auto rc = MigrateDataImpl(req, rsp, std::move(payloads));
    if (rc.IsOk() && IsIncomingMigrationDrainTimedOut()) {
        // Data may already be written to target; intentionally return failure so Source
        // keeps its local copy, accepting a transient double-write rather than data loss.
        LOG(WARNING) << "[Migrate Data] Drain timed out during processing; "
                     << "returning K_NOT_READY so Source keeps its local copy "
                     << "(target may already have the data; transient double-write is expected)";
        return Status(StatusCode::K_NOT_READY, "admission drain timed out during processing");
    }
    return rc;
}

Status WorkerOcServiceMigrateImpl::PrepareAppend(AppendTarget &target, const AppendBatch &batch)
{
    const auto it = batch.metas.find(target.key);
    CHECK_FAIL_RETURN_STATUS(it != batch.metas.end() && batch.failed.count(target.key) == 0, K_TRY_AGAIN,
                             "Append directory unavailable");
    const auto &meta = it->second.meta();
    CHECK_FAIL_RETURN_STATUS(meta.is_append() && meta.version() == target.version, K_NOT_OWNER,
                             "Append generation changed");
    auto &entry = target.entry;
    auto rc = objectTable_->Get(target.key, entry);
    if (meta.primary_address() == localAddr_) {
        RETURN_IF_NOT_OK(rc);
        RETURN_IF_NOT_OK(appendService_->Activate(target.key, *entry, target.version));
        entry.reset();  // A retried handoff must not overwrite subsequent appends.
        return Status::OK();
    }
    CHECK_FAIL_RETURN_STATUS(meta.primary_address() == batch.source, K_NOT_OWNER, "Append primary changed");
    target.insert = rc.GetCode() == K_NOT_FOUND;
    if (!target.insert) {
        RETURN_IF_NOT_OK(rc);
        RETURN_IF_NOT_OK(entry->RLock());
        Raii unlock([&entry] { entry->RUnlock(); });
        const auto &obj = **entry;
        CHECK_FAIL_RETURN_STATUS(obj.IsAppend() && obj.stateInfo.IsMigrationUnconfirmed() &&
                                     obj.GetCreateTime() == target.version && obj.GetAddress() == batch.source &&
                                     obj.GetDataSize() == target.size,
                                 K_TRY_AGAIN, "Append target is busy");
        return Status::OK();
    }

    CHECK_FAIL_RETURN_STATUS(IsMemoryAvailable(target.size, MigrateType::SCALE_DOWN), K_OUT_OF_MEMORY,
                             "Insufficient memory for Append migration");
    CHECK_FAIL_RETURN_STATUS(target.size <= EffectiveAppendTotalBytes(target.limit), K_OUT_OF_RANGE,
                             "Invalid Append migration size");
    entry = std::make_shared<SafeObjType>();
    RETURN_IF_NOT_OK(SetObjectEntryAccordingToMeta(meta, GetMetadataSize(), *entry));
    auto *object = SafeObjType::GetDerived<ObjCacheShmUnit>(*entry);
    object->SetDataSize(target.size);
    object->SetAppend();
    object->SetAddress(batch.source);
    object->stateInfo.SetMigrationUnconfirmed(true);
    RETURN_OK_IF_TRUE(target.size != 0);

    // CreateMeta succeeded without a publication. The directory still carries the initial capacity.
    object->GetAppendState()->SetLimit(target.limit);
    object->SetLifeState(ObjectLifeState::OBJECT_INVALID);
    object->stateInfo.SetCacheInvalid(true);
    std::shared_ptr<ShmUnit> block;
    RETURN_IF_NOT_OK(AllocateNewShmUnit(target.key, meta.data_size(), metadataSize_, false, evictionManager_, block));
    object->SetShmUnit(block);
    return Status::OK();
}

void WorkerOcServiceMigrateImpl::CompleteAppendBatch(const std::vector<AppendTarget> &targets,
                                                     const AppendBatch &batch)
{
    PrimaryVersions versions;
    versions.reserve(targets.size());
    for (const auto &target : targets) {
        if (!target.entry || batch.failed.count(target.key) != 0) {
            continue;
        }
        if (target.insert) {
            auto *state = (*target.entry)->GetAppendState();
            if (target.size != 0 && state->RestoreCompacted(target.size, target.limit).IsError()) {
                batch.failed.insert(target.key);
                continue;
            }
            if (objectTable_->Insert(target.key, target.entry).IsError()) {
                batch.failed.insert(target.key);
                continue;
            }
        }
        versions.emplace(target.key, target.version);
    }
    if (versions.empty()) {
        return;
    }
    PrimarySwitchOutcome outcome;
    LOG_IF_ERROR(ReplacePrimaryBatch(batch.source, versions, true, outcome), "Append primary switch incomplete");
    for (const auto &target : targets) {
        if (!target.entry || batch.failed.count(target.key) != 0) {
            continue;
        }
        if (FinishAppend(target, outcome).IsError()) {
            batch.failed.insert(target.key);
        }
    }
}

Status WorkerOcServiceMigrateImpl::FinishAppend(const AppendTarget &target, const PrimarySwitchOutcome &outcome)
{
    const auto &key = target.key;
    auto &entry = *target.entry;
    if (outcome.confirmedIds.count(key) != 0) {
        return appendService_->Activate(key, entry, target.version);
    }
    if (outcome.expiredIds.count(key) == 0 && outcome.failedIds.count(key) == 0) {
        return appendService_->ResolveStaged(key, entry);
    }
    RETURN_IF_NOT_OK(entry.WLock());
    Raii unlock([&entry] { entry.WUnlock(); });
    if (entry->GetCreateTime() == target.version && entry->stateInfo.IsMigrationUnconfirmed()) {
        RETURN_IF_NOT_OK(objectTable_->Erase(key, entry));
    }
    RETURN_STATUS(K_NOT_OWNER, "Master rejected Append handoff");
}

Status WorkerOcServiceMigrateImpl::ReceiveUbAppend(const NotifyRemoteGetReqPb &req, NotifyRemoteGetRspPb &rsp,
                                                   WorkerOcServiceGetImpl &reader, AppendBatch batch)
{
    const int total = req.object_keys_size();
    CHECK_FAIL_RETURN_STATUS(!req.is_spill() && total > 0 && req.versions_size() == total &&
                                 req.append_migration_size() == total,
                             K_INVALID, "Incomplete Append migration batch");
    bool oom = false;
    uint64_t bytes = 0;
    int i = 0;
    while (i < total && !oom) {
        const int end = std::min(i + WorkerOcServiceGetImpl::MIGRATION_GET_BATCH_SIZE, total);
        std::vector<AppendTarget> targets;
        WorkerOcServiceGetImpl::StagedReads staged;
        targets.reserve(end - i);
        staged.reserve(end - i);
        for (; i < end && !oom; ++i) {
            const auto &key = req.object_keys(i);
            const auto &snapshot = req.append_migration(i);
            targets.push_back({ key, req.versions(i), snapshot.data_size(), snapshot.max_total_bytes() });
            auto &target = targets.back();
            auto rc = PrepareAppend(target, batch);
            if (rc.IsError()) {
                oom = IsNoSpace(rc);
                batch.failed.insert(key);
            } else if (target.insert && target.size > 0) {
                staged.emplace_back(ReadKey(key, 0, target.size),
                                    WorkerOcServiceGetImpl::LockedEntity{ target.entry, target.insert });
            }
        }
        if (!staged.empty() && reader.PullAppendBatch(batch.source, staged, batch.failed, rsp, oom).IsError()) {
            for (const auto &item : staged) {
                batch.failed.insert(item.first.objectKey);
            }
        }
        CompleteAppendBatch(targets, batch);
        for (const auto &target : targets) {
            if (batch.failed.count(target.key) == 0) {
                bytes += target.size;
            }
        }
    }
    batch.failed.insert(req.object_keys().begin() + i, req.object_keys().end());
    rateController_->SlidingWindowUpdateRate(bytes);
    rsp.set_remain_bytes(oom ? 0 : memory::Allocator::Instance()->GetMemoryAvailToHighWater());
    rsp.set_limit_rate(oom ? 0 : rateController_->CalculateNewRate(batch.source));
    CHECK_FAIL_RETURN_STATUS(!oom || batch.failed.size() < static_cast<size_t>(total), K_OUT_OF_MEMORY,
                             "Append target is out of memory");
    return Status::OK();
}

Status WorkerOcServiceMigrateImpl::ReceiveTcpAppend(const MigrateDataReqPb &req, MigrateDataRspPb &rsp,
                                                    std::vector<RpcMessage> &payloads, AppendBatch batch)
{
    INJECT_POINT_NO_RETURN("worker.Append.pushedByTcp");
    auto receiveOne = [this, &batch, &payloads](AppendTarget &target, const MigrateDataReqPb::ObjectInfoPb &info) {
        RETURN_IF_NOT_OK(PrepareAppend(target, batch));
        RETURN_OK_IF_TRUE(!target.insert || target.size == 0);
        PayloadParts parts;
        RETURN_IF_NOT_OK(CollectPayloadParts(info, payloads, parts));
        uint64_t size = 0;
        for (const auto &part : parts) {
            size += part.second;
        }
        CHECK_FAIL_RETURN_STATUS(size == target.size, K_INVALID, "Append payload length mismatch");
        return AllocateAndAssignData(target.key, target.entry, parts, size, nullptr);
    };
    Status lastRc;
    std::vector<AppendTarget> targets;
    targets.reserve(req.objects_size());
    for (const auto &info : req.objects()) {
        if (!IsNoSpace(lastRc)) {
            targets.push_back({ info.object_key(), info.version(), info.data_size(), info.max_append_total_bytes() });
            lastRc = receiveOne(targets.back(), info);
        }
        if (lastRc.IsError()) {
            batch.failed.insert(info.object_key());
        }
    }
    const bool oom = IsNoSpace(lastRc);
    CompleteAppendBatch(targets, batch);
    std::unordered_set<std::string> success;
    for (const auto &target : targets) {
        if (batch.failed.count(target.key) == 0) {
            success.insert(target.key);
        }
    }
    FillMigrateDataResponse(req, success, {}, batch.failed, oom, rsp);
    CHECK_FAIL_RETURN_STATUS(!oom || !success.empty(), K_OUT_OF_MEMORY, "Append target is out of memory");
    return Status::OK();
}

Status WorkerOcServiceMigrateImpl::MigrateDataImpl(const MigrateDataReqPb &req, MigrateDataRspPb &rsp,
                                                   std::vector<RpcMessage> payloads)
{
    RETURN_IF_NOT_OK(CheckResource(req, rsp));
    std::unordered_map<std::string, std::shared_ptr<ShmUnit>> units;

    // Query master metadata before taking target object locks. Master RPC retries and redirects can take seconds;
    // holding a whole migration batch WLocked across that network path stalls foreground access to hot targets.
    std::unordered_set<std::string> needQueryIds = CollectRequestObjectKeys(req.objects());
    QueryMetaMap metas;
    std::unordered_set<std::string> failedIds;
    Status rc = QueryMasterMetadata(needQueryIds, metas, failedIds);
    if (rc.IsError()) {
        FillMigrateDataResponse(req, {}, {}, failedIds, false, rsp);
        return rc;
    }
    if (IsAppendMigration(req)) {
        CHECK_FAIL_RETURN_STATUS(appendService_ && req.type() == MigrateType::SCALE_DOWN, K_INVALID,
                                 "Invalid Append batch");
        return ReceiveTcpAppend(req, rsp, payloads, { req.worker_addr(), metas, failedIds });
    }

    // Lock only objects whose metadata query did not fail. FillObjectsLocked revalidates the requested version under
    // each WLock, so a concurrent target update between the query and lock is handled by the existing version rules.
    LockedEntryMap lockedEntries;
    std::unordered_set<std::string> successIds;
    std::unordered_set<std::string> expiredIds;
    std::unordered_set<std::string> skippedIds;
    LockedEntryMap needModifyPrimary;
    BatchLockForMigrateData(req.objects(), lockedEntries, successIds, failedIds, needModifyPrimary);
    Raii raii([this, &lockedEntries, &needModifyPrimary]() {
        BatchUnlock(lockedEntries);
        BatchUnlock(needModifyPrimary);
    });
    // Fill data and metadata to object entry.
    ObjectInfoMap stagedObjectInfos;
    Status status = FillObjectsLocked(req, lockedEntries, metas, payloads, failedIds, stagedObjectInfos, units,
                                      skippedIds);
    bool oom = IsNoSpace(status);

    ObjectInfoMap needSendMasterIds = BuildPrimarySwitchInputs(stagedObjectInfos, needModifyPrimary, metas,
                                                               needQueryIds, failedIds, successIds, skippedIds);
    // 4. Send replace primary copy to master.
    if (!needSendMasterIds.empty()) {
        PrimarySwitchOutcome outcome;
        status = ReplacePrimaryImpl(req.worker_addr(), needSendMasterIds, req.type(), outcome);
        FinalizePrimarySwitch(needSendMasterIds, stagedObjectInfos, outcome, successIds, failedIds);
        expiredIds = outcome.expiredIds;
        ApplyConfirmedMigratedHeats(req, needSendMasterIds, stagedObjectInfos, outcome);
    }

    // 5. Fill response.
    FillMigrateDataResponse(req, successIds, expiredIds, failedIds, oom, rsp, skippedIds);
    LOG(INFO) << "[Migrate Data] Migrate finish, success size: " << successIds.size()
              << ", expired size: " << expiredIds.size() << ", skipped size: " << skippedIds.size()
              << ", failed size: " << failedIds.size()
              << ", last status: " << status.ToString();
    return successIds.empty() && expiredIds.empty() ? status : Status::OK();
}

ObjectInfoMap WorkerOcServiceMigrateImpl::BuildPrimarySwitchInputs(
    const ObjectInfoMap &stagedObjectInfos, const LockedEntryMap &needModifyPrimary, const QueryMetaMap &metas,
    const std::unordered_set<std::string> &needQueryIds, const std::unordered_set<std::string> &failedIds,
    std::unordered_set<std::string> &successIds, std::unordered_set<std::string> &skippedIds) const
{
    // A target-side newer copy can be classified as successful without entering lockedEntries. If authoritative
    // metadata does not contain that key, keep the source copy just like the ordinary fill path.
    for (const auto &objectKey : needQueryIds) {
        if (failedIds.count(objectKey) == 0 && metas.count(objectKey) == 0) {
            (void)skippedIds.emplace(objectKey);
            (void)successIds.erase(objectKey);
        }
    }
    ObjectInfoMap needSendMasterIds = stagedObjectInfos;
    for (const auto &[objectKey, entry] : needModifyPrimary) {
        if (metas.count(objectKey) == 0) {
            (void)skippedIds.emplace(objectKey);
            (void)successIds.erase(objectKey);
            continue;
        }
        needSendMasterIds.emplace(objectKey, std::make_pair(entry.first, false));
    }
    return needSendMasterIds;
}

void WorkerOcServiceMigrateImpl::BatchLock(const std::map<std::string, uint64_t> &toLockIds,
                                           LockedEntryMap &lockedEntries, std::unordered_set<std::string> &successIds,
                                           std::unordered_set<std::string> &failedIds,
                                           LockedEntryMap &needModifyPrimary)
{
    for (const auto &[objectKey, version] : toLockIds) {
        if (failedIds.count(objectKey) > 0 || successIds.count(objectKey) > 0) {
            continue;
        }
        std::shared_ptr<SafeObjType> entry;
        bool isInsert = false;

        Status s = objectTable_->ReserveGetAndLock(objectKey, entry, isInsert, false, false);
        if (!s.IsOk()) {
            LOG(ERROR) << FormatString("[Migrate Data] %s get failed, would not be process this time.", objectKey);
            (void)failedIds.emplace(objectKey);
            continue;
        }
        if (isInsert) {
            SetEmptyObjectEntry(objectKey, *entry);
            (void)lockedEntries.emplace(objectKey, std::make_pair(std::move(entry), version));
        } else {
            HandleExistingLockedEntry(objectKey, version, std::move(entry), lockedEntries, successIds, failedIds,
                                      needModifyPrimary);
        }
    }
}

void WorkerOcServiceMigrateImpl::HandleExistingLockedEntry(
    const std::string &objectKey, uint64_t version, std::shared_ptr<SafeObjType> entry, LockedEntryMap &lockedEntries,
    std::unordered_set<std::string> &successIds, std::unordered_set<std::string> &failedIds,
    LockedEntryMap &needModifyPrimary)
{
    Status rc = TryLockWithRetry(objectKey, entry, true);
    if (rc.IsError()) {
        LOG(ERROR) << FormatString("[Migrate Data] %s try lock failed, would not be process this time.", objectKey);
        (void)failedIds.emplace(objectKey);
        return;
    }
    if (entry->Get() == nullptr) {
        SetEmptyObjectEntry(objectKey, *entry);
    }
    if (!IsNewerVersion(entry, version)) {
        (void)lockedEntries.emplace(objectKey, std::make_pair(std::move(entry), version));
        return;
    }
    std::stringstream ss;
    ss << FormatString(
        "[Migrate Data] %s version [%ld >= %ld] is newer, cache invalid: %s, primary copy: %s, not need to migrate "
        "data.",
        objectKey, (*entry)->GetCreateTime(), version, (*entry)->stateInfo.IsCacheInvalid() ? "true" : "false",
        (*entry)->GetAddress());
    if (IsEqualVersion(entry, version)) {
        ss << " And need modify primary copy.";
        (void)needModifyPrimary.emplace(objectKey, std::make_pair(entry, version));
        if (entry->Get()->IsWriteBackMode()) {
            ss << " Would add to l2 queue.";
            std::future<Status> future;
            LOG_IF_ERROR(asyncSendManager_->Add(objectKey, entry, future),
                         FormatString("[Migrate Data] [%s] add to async queue failed", objectKey));
        }
    } else {
        // A valid newer local copy still needs master confirmation before it is returned as a successful migration.
        (void)successIds.emplace(objectKey);
    }
    LOG(INFO) << ss.str();
}

void WorkerOcServiceMigrateImpl::QueryMasterMetadataForGroup(
    const HostPort &masterAddr, const std::vector<std::string> &ids, QueryMetaMap &queryMetas,
    std::unordered_map<std::string, std::unordered_set<std::string>> &redirectIds,
    std::unordered_set<std::string> &tmpFailedIds, Status &lastRc)
{
    auto workerMasterApi = workerMasterApiManager_->GetWorkerMasterApi(masterAddr);
    if (workerMasterApi == nullptr) {
        std::stringstream ss;
        ss << "[Migrate Data] hash master get failed, Replace primary copy failed: " << masterAddr.ToString();
        LOG(ERROR) << ss.str();
        lastRc = Status(StatusCode::K_RUNTIME_ERROR, ss.str());
        tmpFailedIds.insert(ids.begin(), ids.end());
        return;
    }
    master::PureQueryMetaReqPb req;
    req.set_redirect(true);
    for (const auto &id : ids) {
        req.add_object_keys(id);
    }
    master::PureQueryMetaRspPb rsp;
    Status rc = PureQueryMetaRetry(workerMasterApi, req, rsp);
    if (rc.IsError()) {
        LOG(ERROR) << "[Migrate Data] Pure query meta failed: " << rc.ToString();
        tmpFailedIds.insert(ids.begin(), ids.end());
        lastRc = rc;
        return;
    }
    for (const auto &meta : rsp.query_metas()) {
        (void)queryMetas.emplace(meta.meta().object_key(), meta);
    }
    for (const auto &info : rsp.info()) {
        auto &objectList = redirectIds[info.redirect_meta_address()];
        objectList.insert(info.change_meta_ids().begin(), info.change_meta_ids().end());
    }
}

Status WorkerOcServiceMigrateImpl::QueryMasterMetadata(const std::unordered_set<std::string> &objectKeys,
                                                       QueryMetaMap &queryMetas,
                                                       std::unordered_set<std::string> &failedIds)
{
    std::vector<std::string> objectKeyList(objectKeys.begin(), objectKeys.end());
    CHECK_FAIL_RETURN_STATUS(metadataRouteResolver_ != nullptr, K_NOT_READY, "Metadata route resolver is unavailable");
    auto grouped = metadataRouteResolver_->GroupOwners(objectKeyList);
    AppendRouteFailures(grouped);
    auto &objKeysGrpByMaster = grouped.groups;
    Status lastRc;
    std::unordered_map<std::string, std::unordered_set<std::string>> redirectIds;
    std::unordered_set<std::string> tmpFailedIds;
    for (auto &item : objKeysGrpByMaster) {
        QueryMasterMetadataForGroup(item.first, item.second, queryMetas, redirectIds, tmpFailedIds, lastRc);
    }

    Status rc = PureQueryMetaToRedirectMaster(redirectIds, queryMetas, tmpFailedIds);
    lastRc = rc.IsError() ? rc : lastRc;

    size_t failedSize = tmpFailedIds.size();
    failedIds.insert(tmpFailedIds.begin(), tmpFailedIds.end());
    INJECT_POINT("WorkerOcServiceMigrateImpl.QueryMasterMetadata.notFound",
                 [&queryMetas]() -> Status {
                     queryMetas.clear();
                     return Status::OK();
                 });
    return failedSize == objectKeys.size() ? lastRc : Status::OK();
}

Status WorkerOcServiceMigrateImpl::FillObjectsLocked(
    const MigrateDataReqPb &req, LockedEntryMap &lockedEntries, const QueryMetaMap &metas,
    std::vector<RpcMessage> &payloads,
    std::unordered_set<std::string> &failedIds, ObjectInfoMap &needSendMasterIds,
    const std::unordered_map<std::string, std::shared_ptr<ShmUnit>> &units,
    std::unordered_set<std::string> &skippedIds)
{
    Status lastRc;
    const auto &infoList = req.objects();
    auto iter = infoList.begin();
    for (auto it = infoList.begin(); it != infoList.end(); ++it) {
        const auto &objectKey = it->object_key();
        auto lockedIt = lockedEntries.find(objectKey);
        if (lockedIt == lockedEntries.end()) {
            LOG(INFO) << FormatString("[Migrate Data] %s lock failed, would not be process this time.", objectKey);
            continue;
        }
        const auto &metaIt = metas.find(objectKey);
        if (metaIt == metas.end()) {
            LOG(INFO) << FormatString("[Migrate Data] %s has been deleted, not need to be process.", objectKey);
            // The object is gone from master. If BatchLock just inserted a placeholder here, it has no
            // metaTable entry (so TTL never targets it) and was never added to the eviction list, so it
            // would leak. Erase the placeholder now; entries that already existed keep their own lifecycle.
            auto &entry = lockedIt->second.first;
            if (entry != nullptr && entry->Get() != nullptr && IsNewCreatedObject(entry)) {
                (void)objectTable_->Erase(objectKey, *entry);
            }
            if (failedIds.find(objectKey) == failedIds.end()) {
                (void)skippedIds.emplace(objectKey);
            }
            continue;
        }
        const auto &unitIter = units.find(objectKey);
        std::shared_ptr<ShmUnit> unit = unitIter == units.end() ? nullptr : unitIter->second;
        Status status = FillOneObjectLocked(lockedIt->second.first, *it, metaIt->second, payloads, req.type(),
                                            needSendMasterIds, unit);
        if (IsNoSpace(status)) {
            std::transform(it, infoList.end(), std::inserter(failedIds, failedIds.end()),
                           [](const MigrateDataReqPb::ObjectInfoPb &info) { return info.object_key(); });
            lastRc = status;
            iter = it;
            break;
        }
        if (status.IsError()) {
            (void)failedIds.emplace(objectKey);
            lastRc = status;
        }
    }

    if (IsNoSpace(lastRc)) {
        for (auto it = iter; it != infoList.end(); ++it) {
            const auto &objectKey = it->object_key();
            auto lockedIt = lockedEntries.find(objectKey);
            if (lockedIt == lockedEntries.end()) {
                continue;
            }
            VLOG(1) << "[Migrate Data] " << objectKey << " Set cache invalid";
            lockedIt->second.first->Get()->stateInfo.SetCacheInvalid(true);
        }
    }
    return lastRc;
}

Status WorkerOcServiceMigrateImpl::ReplacePrimaryImpl(const std::string &originAddr,
                                                      const ObjectInfoMap &needSendMasterIds, const MigrateType &type,
                                                      PrimarySwitchOutcome &outcome)
{
    PrimaryVersions versions;
    versions.reserve(needSendMasterIds.size());
    for (const auto &[key, item] : needSendMasterIds) {
        versions.emplace(key, (*item.first)->GetCreateTime());
    }
    auto lastRc = ReplacePrimaryBatch(originAddr, versions, type == MigrateType::SPILL, outcome);

    // A key omitted from every master response is not safe to release at the source. Treat it as failed explicitly.
    for (const auto &item : versions) {
        const auto &objectKey = item.first;
        if (outcome.confirmedIds.count(objectKey) == 0 && outcome.expiredIds.count(objectKey) == 0
            && outcome.failedIds.count(objectKey) == 0) {
            outcome.failedIds.emplace(objectKey);
        }
    }
    // A confirmed switch is authoritative if retries or redirects produced duplicate classifications.
    for (const auto &objectKey : outcome.confirmedIds) {
        outcome.expiredIds.erase(objectKey);
        outcome.failedIds.erase(objectKey);
    }
    for (const auto &objectKey : outcome.expiredIds) {
        outcome.failedIds.erase(objectKey);
    }
    return lastRc;
}

Status WorkerOcServiceMigrateImpl::ReplacePrimaryBatch(const std::string &originAddr, const PrimaryVersions &versions,
                                                       bool removeLocation, PrimarySwitchOutcome &outcome)
{
    CHECK_FAIL_RETURN_STATUS(metadataRouteResolver_ != nullptr, K_NOT_READY, "Metadata route resolver is unavailable");
    std::vector<std::string> keys;
    keys.reserve(versions.size());
    for (const auto &item : versions) {
        keys.push_back(item.first);
    }
    auto grouped = metadataRouteResolver_->GroupOwners(keys);
    AppendRouteFailures(grouped);
    RedirectMap redirects;
    Status lastRc;
    for (const auto &[owner, ids] : grouped.groups) {
        auto rc = ReplacePrimaryForMaster(originAddr, owner, ids, versions, removeLocation, outcome, &redirects);
        if (rc.IsError()) {
            lastRc = std::move(rc);
        }
    }
    for (const auto &[address, ids] : redirects) {
        HostPort owner;
        auto rc = owner.ParseString(address);
        if (rc.IsOk()) {
            rc = ReplacePrimaryForMaster(originAddr, owner, ids, versions, removeLocation, outcome, nullptr);
        }
        if (rc.IsError()) {
            LOG(WARNING) << "[Migrate Data] Redirect ReplacePrimary failed for " << address << ": " << rc.ToString();
            lastRc = std::move(rc);
        }
    }
    return lastRc;
}

Status WorkerOcServiceMigrateImpl::ReplacePrimaryForMaster(
    const std::string &originAddr, const HostPort &masterAddr, const std::vector<std::string> &ids,
    const PrimaryVersions &versions, bool removeLocation, PrimarySwitchOutcome &outcome, RedirectMap *redirects)
{
    master::ReplacePrimaryReqPb req;
    req.set_redirect(redirects != nullptr);
    req.set_origin_primary_addr(originAddr);
    req.set_new_primary_addr(localAddr_);
    req.set_remove_location(removeLocation);
    for (const auto &id : ids) {
        auto *info = req.add_object_infos();
        info->set_object_key(id);
        info->set_version(versions.at(id));
    }
    VLOG(1) << FormatString("[Migrate Data] Replace %ld objects primary location from %s to %s, master address: %s",
                            ids.size(), originAddr, localAddr_, masterAddr.ToString());
    auto workerMasterApi = workerMasterApiManager_->GetWorkerMasterApi(masterAddr);
    if (workerMasterApi == nullptr) {
        std::stringstream ss;
        ss << "[Migrate Data] hash master get failed, Replace primary copy failed: " << masterAddr.ToString();
        LOG(ERROR) << ss.str();
        return Status(StatusCode::K_RUNTIME_ERROR, ss.str());
    }
    master::ReplacePrimaryRspPb rsp;
    // Retry can synthesize failed_ids on RPC errors. Only a successful reply is authoritative for these keys.
    RETURN_IF_NOT_OK(ReplacePrimaryRetry(workerMasterApi, req, rsp));
    outcome.expiredIds.insert(rsp.expired_ids().begin(), rsp.expired_ids().end());
    outcome.confirmedIds.insert(rsp.success_ids().begin(), rsp.success_ids().end());
    outcome.failedIds.insert(rsp.failed_ids().begin(), rsp.failed_ids().end());
    if (redirects == nullptr) {
        LOG_IF(WARNING, !rsp.info().empty()) << "[Migrate Data] Unexpected second ReplacePrimary redirect";
        return Status::OK();
    }
    for (const auto &redirect : rsp.info()) {
        for (const auto &id : redirect.change_meta_ids()) {
            if (versions.count(id) != 0) {
                (*redirects)[redirect.redirect_meta_address()].push_back(id);
            }
        }
    }
    return Status::OK();
}

uint64_t WorkerOcServiceMigrateImpl::CalcRemainBytes(const MigrateType &type)
{
    switch (type) {
        case MigrateType::SPILL:
        case MigrateType::REBALANCE_KEEP_LOCAL:
            return memory::Allocator::Instance()->GetMemoryAvailToHighWater();
        case MigrateType::SCALE_DOWN:
        default: {
            constexpr double remainThreshold = 0.8;
            uint64_t remainBytes = memory::Allocator::Instance()->GetTotalRealMemoryFree();
            if (WorkerOcSpill::Instance()->IsEnabled()) {
                remainBytes += WorkerOcSpill::Instance()->GetRemainActiveSpillSize();
            }
            return static_cast<uint64_t>(remainBytes * remainThreshold);
        }
    }
}

void WorkerOcServiceMigrateImpl::FillMigrateDataResponse(const MigrateDataReqPb &req,
                                                         const std::unordered_set<std::string> &successIds,
                                                         const std::unordered_set<std::string> &expiredIds,
                                                         const std::unordered_set<std::string> &failedIds, bool oom,
                                                         MigrateDataRspPb &rsp,
                                                         const std::unordered_set<std::string> &skipIds)
{
    for (const auto &id : successIds) {
        rsp.add_success_ids(id);
    }
    for (const auto &id : expiredIds) {
        // Legacy SPILL sources already release every success id, so preserve their wire contract during rolling
        // upgrades. Keep-local needs an explicit classification because confirmed ids are retained as replicas while
        // expired versions must be erased.
        if (req.type() == MigrateType::REBALANCE_KEEP_LOCAL) {
            rsp.add_expired_ids(id);
        } else {
            rsp.add_success_ids(id);
        }
    }
    for (const auto &id : failedIds) {
        rsp.add_fail_ids(id);
    }
    for (const auto &id : skipIds) {
        rsp.add_skipped_object_keys(id);
    }
    if (oom) {
        rsp.set_remain_bytes(0);
        rsp.set_limit_rate(0);
    } else {
        if (req.bytes_send() > 0) {
            rateController_->SlidingWindowUpdateRate(req.bytes_send());
        }
        const auto remain = IsAppendMigration(req) ? memory::Allocator::Instance()->GetMemoryAvailToHighWater() :
                                                     CalcRemainBytes(req.type());
        rsp.set_remain_bytes(remain);
        rsp.set_available_ratio(memory::Allocator::Instance()->GetMemoryAvailableRatio());
        if (req.worker_addr().empty()) {
            rsp.set_limit_rate(rateController_->PeekAvailableRate());
        } else {
            rsp.set_limit_rate(rateController_->CalculateNewRate(req.worker_addr()));
        }
    }
    rsp.set_scale_down_state(MigrateDataRspPb::NONE);
}

Status WorkerOcServiceMigrateImpl::PureQueryMetaOnce(const std::shared_ptr<worker::WorkerMasterOCApi> &api,
                                                     master::PureQueryMetaReqPb &req, master::PureQueryMetaRspPb &rsp)
{
    return api->PureQueryMeta(req, rsp);
}

Status WorkerOcServiceMigrateImpl::PureQueryMetaRetry(const std::shared_ptr<worker::WorkerMasterOCApi> &api,
                                                      master::PureQueryMetaReqPb &req, master::PureQueryMetaRspPb &rsp)
{
    const int maxRetryCount = 3;
    int count = 0;
    Status status;
    do {
        count++;
        status = PureQueryMetaOnce(api, req, rsp);
        if (IsRpcError(status)) {
            continue;
        }
        if (MetaMovingDone(rsp)) {
            break;
        }
        rsp.Clear();
    } while (count <= maxRetryCount);
    return status;
}

Status WorkerOcServiceMigrateImpl::PureQueryMetaToRedirectMaster(
    const std::unordered_map<std::string, std::unordered_set<std::string>> &redirectIds, QueryMetaMap &queryMetas,
    std::unordered_set<std::string> &failedIds)
{
    Status lastRc;
    for (const auto &info : redirectIds) {
        const auto &addr = info.first;
        const auto &objects = info.second;

        // 1. Fill redirect request.
        master::PureQueryMetaReqPb req;
        master::PureQueryMetaRspPb rsp;
        req.set_redirect(false);
        for (const auto &objectKey : objects) {
            req.add_object_keys(objectKey);
        }

        // 2. Get redirect master api.
        HostPort masterAddr;
        Status rc = masterAddr.ParseString(addr);
        if (!rc.IsOk()) {
            lastRc = rc;
            LOG(WARNING) << "[Migrate Data] Get redirect master address failed: " << rc.ToString();
            failedIds.insert(objects.begin(), objects.end());
            continue;
        }
        auto masterApi = workerMasterApiManager_->GetWorkerMasterApi(masterAddr);
        if (masterApi == nullptr) {
            LOG(ERROR) << "[Migrate Data] Failed to get redirect WorkerMasterApi, masterAddr: " << addr;
            failedIds.insert(objects.begin(), objects.end());
            continue;
        }

        // 3. Send request to redirect master.
        rc = PureQueryMetaRetry(masterApi, req, rsp);
        if (rc.IsError()) {
            lastRc = rc;
            LOG(WARNING) << "remove meta failed: " << rc.ToString();
        }

        for (const auto &meta : rsp.query_metas()) {
            (void)queryMetas.emplace(meta.meta().object_key(), meta);
        }
    }
    return lastRc;
}

Status WorkerOcServiceMigrateImpl::FillOneObjectLocked(std::shared_ptr<SafeObjType> &entry,
                                                       const MigrateDataReqPb::ObjectInfoPb &info,
                                                       const master::QueryMetaInfoPb &meta,
                                                       std::vector<RpcMessage> &payloads, const MigrateType &type,
                                                       ObjectInfoMap &needSendMasterIds, std::shared_ptr<ShmUnit> &unit)
{
    const auto &objectKey = info.object_key();
    if (meta.meta().version() != info.version()) {
        VLOG(1) << FormatString("[ObjectKey %s] Version %ld != %ld", objectKey, info.version(), meta.meta().version());
        // Version mismatch means the object has been update, we will no need to update.
        return Status::OK();
    }
    if ((*entry)->IsSpilled()) {
        LOG_IF_ERROR(WorkerOcSpill::Instance()->Delete(objectKey),
                     FormatString("[Migrate Data] Delete elder object %s failed", objectKey));
    }
    bool isNewCreate = IsNewCreatedObject(entry);
    RETURN_IF_NOT_OK_PRINT_ERROR_MSG(SetObjectEntryAccordingToMeta(meta.meta(), GetMetadataSize(), *entry),
                                     FormatString("[ObjectKey %s] Set object entry failed", objectKey.c_str()));
    RETURN_IF_NOT_OK(SaveDataWithObjectLocked(entry, info, payloads, type, unit));
    if ((*entry)->GetShmUnit() == nullptr) {
        (*entry)->stateInfo.SetSpillState(true);
    }
    // Keep the staged object non-primary until master confirms ReplacePrimary. The object WLock remains held across
    // the RPC, so eviction cannot delete the pending copy before the local state is committed or rolled back.
    (*entry)->stateInfo.SetPrimaryCopy(false);
    needSendMasterIds.emplace(objectKey, std::make_pair(entry, isNewCreate));
    if ((*entry).Get()->IsWriteBackMode()) {
        std::future<Status> future;
        LOG_IF_ERROR(asyncSendManager_->Add(objectKey, entry, future),
                     FormatString("[Migrate Data] [%s] add to async queue failed", objectKey));
    }
    return Status::OK();
}

Status WorkerOcServiceMigrateImpl::SaveDataWithObjectLocked(std::shared_ptr<SafeObjType> &entry,
                                                            const MigrateDataReqPb::ObjectInfoPb &info,
                                                            std::vector<RpcMessage> &payloads, const MigrateType &type,
                                                            std::shared_ptr<ShmUnit> unit)
{
    const auto &objectKey = info.object_key();
    PayloadParts pairs;
    RETURN_IF_NOT_OK(CollectPayloadParts(info, payloads, pairs));

    Status rc = Status(StatusCode::K_OUT_OF_MEMORY, "OOM");
    const bool memoryRebalance = (type == MigrateType::SPILL || type == MigrateType::REBALANCE_KEEP_LOCAL);
    if (unit != nullptr || memoryRebalance || IsResourceAvailable(type, info.data_size())) {
        rc = AllocateAndAssignData(objectKey, entry, pairs, info.data_size(), unit,
                                   memoryRebalance && evictionManager_ != nullptr);
        if (rc.IsOk()) {
            evictionManager_->Add(objectKey);
        }
        VLOG(1) << FormatString("[ObjectKey %s] Save data to memory, result: %s", objectKey, rc.ToString());
    }
    if (type == MigrateType::SCALE_DOWN && rc.IsError() && IsSpillAvaialble(info.data_size())) {
        rc = WorkerOcSpill::Instance()->Spill(objectKey, pairs, info.data_size());
        VLOG(1) << FormatString("[ObjectKey %s] Save data to spill dir, result: %s", objectKey, rc.ToString());
        LOG_IF(ERROR, rc.IsError()) << FormatString("[Migrate Data] Spill object [%s] failed: %s", objectKey,
                                                    rc.ToString());
    }
    return rc;
}

Status WorkerOcServiceMigrateImpl::AllocateAndAssignData(
    const std::string &objectKey, std::shared_ptr<SafeObjType> &entry,
    const std::vector<std::pair<const uint8_t *, uint64_t>> &payloads, uint64_t size, std::shared_ptr<ShmUnit> unit,
    bool retryOnOOM)
{
    auto metaSize = GetMetadataSize();
    auto needSize = size + metaSize;
    std::shared_ptr<ShmUnit> shmUnit = unit;
    if (shmUnit == nullptr) {
        shmUnit = std::make_shared<ShmUnit>();
        RETURN_IF_NOT_OK_PRINT_ERROR_MSG(
            AllocateMemoryForObject(objectKey, size, metaSize, false, evictionManager_, *shmUnit, retryOnOOM),
            FormatString("[Migrate Data] %s allocate memory failed, size: %ld", objectKey, needSize));
        shmUnit->id = ShmKey::Intern(GetStringUuid());
    }
    RETURN_IF_NOT_OK_PRINT_ERROR_MSG(
        shmUnit->MemoryCopy(payloads, memcpyThreadPool_, metaSize),
        FormatString("[Migrate Data] Memory copy failed, offset: %ld, size: %ld", metaSize, needSize));
    if (metaSize > 0) {
        (void)memset_s(shmUnit->GetPointer(), metaSize, 0, metaSize);
    }
    (*entry)->SetShmUnit(shmUnit);
    return Status::OK();
}

Status WorkerOcServiceMigrateImpl::ReplacePrimaryOnce(const std::shared_ptr<worker::WorkerMasterOCApi> &api,
                                                      master::ReplacePrimaryReqPb &req,
                                                      master::ReplacePrimaryRspPb &rsp)
{
    return api->ReplacePrimary(req, rsp);
}

Status WorkerOcServiceMigrateImpl::ReplacePrimaryRetry(const std::shared_ptr<worker::WorkerMasterOCApi> &api,
                                                       master::ReplacePrimaryReqPb &req,
                                                       master::ReplacePrimaryRspPb &rsp)
{
    constexpr int maxRetryCount = 3;
    int count = 0;
    Status status;
    do {
        ++count;
        status = ReplacePrimaryOnce(api, req, rsp);
        if (!status.IsOk()) {
            rsp.Clear();
            continue;
        }
        if (MetaMovingDone(rsp)) {
            break;
        }
    } while (count <= maxRetryCount);

    if (IsRetryableRpcError(status) || IsNonRetryableRpcError(status)) {
        rsp.Clear();
        for (const auto &info : req.object_infos()) {
            rsp.add_failed_ids(info.object_key());
        }
    }
    return status;
}

void WorkerOcServiceMigrateImpl::FinalizePrimarySwitch(const ObjectInfoMap &needSendMasterIds,
                                                       const ObjectInfoMap &stagedObjectInfos,
                                                       const PrimarySwitchOutcome &outcome,
                                                       std::unordered_set<std::string> &successIds,
                                                       std::unordered_set<std::string> &failedIds)
{
    for (const auto &objectKey : outcome.confirmedIds) {
        auto iter = needSendMasterIds.find(objectKey);
        if (iter == needSendMasterIds.end()) {
            LOG(ERROR) << FormatString("[Migrate Data] Confirmed primary object %s is not in send list", objectKey);
            failedIds.emplace(objectKey);
            continue;
        }
        (*iter->second.first)->stateInfo.SetPrimaryCopy(true);
        successIds.emplace(objectKey);
    }

    // Expired means the source request is terminal and may release its stale copy, but data staged by this request is
    // not a committed primary and must be rolled back on the target.
    std::unordered_set<std::string> stagedExpiredIds;
    std::copy_if(outcome.expiredIds.begin(), outcome.expiredIds.end(),
                 std::inserter(stagedExpiredIds, stagedExpiredIds.end()),
                 [&stagedObjectInfos](const auto &objectKey) { return stagedObjectInfos.count(objectKey) > 0; });
    RollbackObjects(stagedExpiredIds, stagedObjectInfos);

    failedIds.insert(outcome.failedIds.begin(), outcome.failedIds.end());
    std::unordered_set<std::string> stagedFailedIds;
    std::copy_if(outcome.failedIds.begin(), outcome.failedIds.end(),
                 std::inserter(stagedFailedIds, stagedFailedIds.end()),
                 [&stagedObjectInfos](const auto &objectKey) { return stagedObjectInfos.count(objectKey) > 0; });
    RollbackObjects(stagedFailedIds, stagedObjectInfos);

    // Keep response sets disjoint even if an earlier phase classified a key before master confirmation.
    for (const auto &objectKey : successIds) {
        failedIds.erase(objectKey);
    }
}

void WorkerOcServiceMigrateImpl::ApplyConfirmedMigratedHeats(const MigrateDataReqPb &req,
                                                             const ObjectInfoMap &needSendMasterIds,
                                                             const ObjectInfoMap &stagedObjectInfos,
                                                             const PrimarySwitchOutcome &outcome)
{
    if (evictionManager_ == nullptr || outcome.confirmedIds.empty()) {
        return;
    }
    for (const auto &info : req.objects()) {
        const auto &objectKey = info.object_key();
        if (!info.has_heat() || outcome.confirmedIds.count(objectKey) == 0
            || needSendMasterIds.count(objectKey) == 0) {
            continue;
        }
        auto stagedIt = stagedObjectInfos.find(objectKey);
        // A newly created target object has only the synthetic initial heat and should restore the source value
        // exactly. An existing target replica may have observed local reads, so retain the higher of both values.
        const bool mergeExisting = stagedIt == stagedObjectInfos.end() || !stagedIt->second.second;
        auto rc = evictionManager_->ApplyMigratedHeat(objectKey, info.heat(), mergeExisting);
        LOG_IF(WARNING, rc.IsError()) << FormatString(
            "[Migrate Data] Ignore invalid or unavailable heat for confirmed object %s: %s", objectKey,
            rc.ToString());
    }
}

template <typename Container>
void WorkerOcServiceMigrateImpl::RollbackObjects(const Container &objectKeys, const ObjectInfoMap &objectInfos)
{
    for (const auto &objectKey : objectKeys) {
        VLOG(1) << "Rollback object: " << objectKey;
        auto it = objectInfos.find(objectKey);
        if (it == objectInfos.end()) {
            LOG(WARNING) << FormatString("[Migrate Data] %s is not found in send list, it should not happen in general",
                                         objectKey);
            continue;
        }
        bool needDel = it->second.second;
        auto &entry = it->second.first;
        // A protocol-violating master may report the same key as both expired and failed; the second rollback
        // must skip the already deleted entry instead of dereferencing it.
        if (entry->Get() == nullptr) {
            continue;
        }
        const bool diskCopy = (*entry)->IsSpilled() && (*entry)->GetShmUnit() == nullptr;
        if (diskCopy) {
            const Status diskDeleteRc = WorkerOcSpill::Instance()->Delete(objectKey);
            LOG_IF_ERROR(diskDeleteRc,
                         FormatString("[Migrate Data] Rollback %s from disk failed, status: %s; the table entry is "
                                      "still erased and the spill file remains until ForceCompact or restart "
                                      "reclaims it",
                                      objectKey, diskDeleteRc.ToString()));
        } else {
            evictionManager_->Erase(objectKey);
        }
        if ((*entry)->IsWriteBackMode()) {
            asyncSendManager_->Remove(objectKey);
        }
        if (!needDel) {
            (*entry)->stateInfo.SetSpillState(false);
            (*entry)->stateInfo.SetCacheInvalid(true);
            (*entry)->SetShmUnit(nullptr);
        }
        (void)objectTable_->Erase(objectKey, *entry);
    }
}

bool WorkerOcServiceMigrateImpl::IsEqualVersion(const std::shared_ptr<SafeObjType> &entry, uint64_t version)
{
    auto *entryImpl = entry->Get();
    return !entryImpl->stateInfo.IsCacheInvalid() && entryImpl->GetCreateTime() >= version;
}

bool WorkerOcServiceMigrateImpl::IsNewerVersion(const std::shared_ptr<SafeObjType> &entry, uint64_t version)
{
    auto *entryImpl = entry->Get();
    return (entryImpl->stateInfo.IsCacheInvalid() && entryImpl->GetCreateTime() > version)
           || (!entryImpl->stateInfo.IsCacheInvalid() && entryImpl->GetCreateTime() >= version);
}

bool WorkerOcServiceMigrateImpl::IsNewCreatedObject(std::shared_ptr<SafeObjType> &entry) const
{
    return (*entry)->GetCreateTime() == 0 && (*entry)->GetDataSize() == 0;
}

bool WorkerOcServiceMigrateImpl::IsMemoryAvailable(uint64_t size, MigrateType type) const
{
    INJECT_POINT("worker.migrate_service.memory_available", []() { return false; });
    INJECT_POINT("worker.migrate_service.memory_available1", []() {
        static int count = 0;
        constexpr int maxCount = 200;
        return count++ < maxCount;
    });
    uint64_t usedMemory = memory::Allocator::Instance()->GetTotalRealMemoryUsage();
    if (usedMemory > UINT64_MAX - size) {
        // overflow check
        return false;
    }
    uint64_t memOccupied = usedMemory + size;
    uint64_t freeMemory = memory::Allocator::Instance()->GetTotalRealMemoryFree();
    if (usedMemory > UINT64_MAX - freeMemory) {
        // overflow check
        return false;
    }
    switch (type) {
        case MigrateType::SPILL:
        case MigrateType::REBALANCE_KEEP_LOCAL:
            return memory::Allocator::Instance()->GetMemoryAvailToHighWater() > size;
        case MigrateType::SCALE_DOWN:
        default:
            return memOccupied <= (usedMemory + freeMemory) * MIGRATE_SCALE_DOWN_HIGH_WATER_FACTOR;
    }
}

bool WorkerOcServiceMigrateImpl::IsSpillAvaialble(uint64_t size) const
{
    INJECT_POINT("worker.migrate_service.spill_available", []() { return false; });
    INJECT_POINT("worker.migrate_service.spill_available1", []() {
        static int count = 0;
        constexpr int maxCount = 200;
        return count++ < maxCount;
    });
    auto handler = WorkerOcSpill::Instance();
    return handler->IsEnabled() && !handler->IsActiveSpillSizeExceedHWM(size);
}

bool WorkerOcServiceMigrateImpl::IsResourceAvailable(const MigrateType &type, uint64_t size) const
{
    return IsMemoryAvailable(size, type);
}

bool WorkerOcServiceMigrateImpl::IsNoSpace(const Status &status) const
{
    return status.GetCode() == StatusCode::K_NO_SPACE || status.GetCode() == StatusCode::K_OUT_OF_MEMORY;
}
}  // namespace object_cache
}  // namespace datasystem
