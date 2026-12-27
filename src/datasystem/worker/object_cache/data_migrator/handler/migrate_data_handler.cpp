/**
 * Copyright (c) Huawei Technologies Co., Ltd. 2025. All rights reserved.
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
 * Description: Migrate data handler implementation.
 */
#include "datasystem/worker/object_cache/data_migrator/handler/migrate_data_handler.h"

#include <algorithm>
#include <chrono>
#include <thread>

#include "datasystem/common/constants.h"
#include "datasystem/common/flags/flags.h"
#include "datasystem/common/inject/inject_point.h"
#include "datasystem/common/rdma/fast_transport_base.h"
#include "datasystem/common/util/raii.h"
#include "datasystem/common/util/random_data.h"
#include "datasystem/common/util/rpc_util.h"
#include "datasystem/common/util/timer.h"
#include "datasystem/worker/object_cache/data_migrator/handler/async_resource_releaser.h"
#include "datasystem/worker/object_cache/data_migrator/strategy/node_selector.h"
#include "datasystem/worker/object_cache/data_migrator/transport/fast_migrate_transport2.h"
#include "datasystem/worker/object_cache/data_migrator/transport/tcp_migrate_transport.h"
#include "datasystem/worker/object_cache/spill/worker_oc_spill.h"

DS_DECLARE_uint32(data_migrate_rate_limit_mb);

namespace datasystem {
namespace object_cache {
MigrateDataHandler::MigrateDataHandler(MigrateType type, const std::string &localAddr,
                                       const std::vector<ImmutableString> &needMigrateDataIds,
                                       std::shared_ptr<ObjectTable> objectTable,
                                       std::shared_ptr<WorkerRemoteWorkerOCApi> remoteApi,
                                       std::shared_ptr<SelectionStrategy> strategy,
                                       const std::atomic<bool> *stoppingPtr,
                                       std::shared_ptr<MigrateProgress> progress,
                                       std::unordered_map<std::string, double> objectHeats,
                                       RebalancePolicyFence rebalancePolicyFence)
    : type_(type),
      localAddr_(localAddr),
      needMigrateDataIds_(needMigrateDataIds.begin(), needMigrateDataIds.end()),
      objectTable_(std::move(objectTable)),
      remoteApi_(std::move(remoteApi)),
      maxBatchSize_(FLAGS_data_migrate_rate_limit_mb * 1024ul * 1024ul),
      currBatchSize_(0),
      currBatchCount_(0),
      limiter_(FLAGS_data_migrate_rate_limit_mb * 1024ul * 1024ul),
      strategy_(std::move(strategy)),
      progress_(std::move(progress)),
      objectHeats_(std::move(objectHeats)),
      rebalancePolicyFence_(std::move(rebalancePolicyFence)),
      stoppingPtr_(stoppingPtr)
{
}

bool MigrateDataHandler::ShouldResolvePeerTransport() const
{
    // Only the TCP request can carry heat metadata or retain the source copy.
    return objectHeats_.empty() && type_ != MigrateType::REBALANCE_KEEP_LOCAL;
}

bool MigrateDataHandler::ShouldUseFastTransport() const
{
    return ShouldResolvePeerTransport() && IsUrmaEnabled();
}

MigrateDataHandler::MigrateResult MigrateDataHandler::MigrateDataToRemote()
{
    PerfPoint point(PerfKey::WORKER_MIGRATE_TO_REMOTE);
    INJECT_POINT_NO_RETURN("MigrateDataHandler.MigrateDataToRemote.DelayMigrate",
                           [](int sleepMs) { std::this_thread::sleep_for(std::chrono::milliseconds(sleepMs)); });
    std::vector<std::string> migrateIds;
    migrateIds.reserve(needMigrateDataIds_.size());
    for (auto it = needMigrateDataIds_.begin(); it != needMigrateDataIds_.end(); ++it) {
        if (stoppingPtr_ != nullptr && stoppingPtr_->load(std::memory_order_acquire)) {
            auto result = ConstructResult(Status(K_NOT_READY, "Migration cancelled while filtering objects"));
            result.failedIds.insert(migrateIds.begin(), migrateIds.end());
            result.failedIds.insert(it, needMigrateDataIds_.end());
            return result;
        }
        std::shared_ptr<SafeObjType> entry;
        if (objectTable_->Get(*it, entry).IsError() || entry->TryRLock().IsError()) {
            skipIds_.emplace(*it);
            continue;
        }
        entry->RUnlock();
        migrateIds.emplace_back(*it);
    }
    lastRc_ = MigrateDataInBatches(migrateIds);
    maxBatchSize_ = FLAGS_data_migrate_rate_limit_mb * 1024ul * 1024ul;
    return ConstructResult(lastRc_);
}

MigrateDataHandler::MigrateResult MigrateDataHandler::MigrateAppends(const AppendHandoff &handoff)
{
    std::vector<std::string> keys(needMigrateDataIds_.begin(), needMigrateDataIds_.end());
    auto rc = PrepareRemoteMigration(keys);
    if (rc.IsError()) {
        return ConstructResult(rc);
    }
    std::vector<std::string> batch;
    for (auto it = keys.begin(); it != keys.end(); ++it) {
        if (!batch.empty() && IsFull()) {
            if (!SendAppendBatch(batch, handoff)) {
                failedIds_.insert(it, keys.end());
                return ConstructResult(lastRc_);
            }
            batch.clear();
        }
        const bool stopping = stoppingPtr_ && stoppingPtr_->load(std::memory_order_acquire);
        if (stopping || IsRemoteLackResources()) {
            failedIds_.insert(batch.begin(), batch.end());
            failedIds_.insert(it, keys.end());
            return ConstructResult(stopping ? Status(K_NOT_READY, "Append migration cancelled") :
                                              Status(K_NO_SPACE, "Append target has no remaining memory"));
        }
        std::shared_ptr<SafeObjType> entry;
        rc = objectTable_->Get(*it, entry);
        if (rc.GetCode() == K_NOT_FOUND) {
            continue;
        }
        if (rc.IsError() || entry->TryRLock().IsError()) {
            failedIds_.insert(*it);
            lastRc_ = Status(K_TRY_AGAIN, "Append source is busy");
            continue;
        }
        currBatchSize_ += (*entry)->GetDataSize();
        entry->RUnlock();
        ++currBatchCount_;
        batch.push_back(*it);
    }
    if (!batch.empty()) {
        (void)SendAppendBatch(batch, handoff);
    }
    if (!failedIds_.empty() && lastRc_.IsOk()) {
        lastRc_ = Status(K_TRY_AGAIN, "Some Append handoffs are pending");
    }
    return ConstructResult(lastRc_);
}

bool MigrateDataHandler::SendAppendBatch(const std::vector<std::string> &keys, const AppendHandoff &handoff)
{
    Raii clear([this] { Clear(); });
    if (!PrepareTransportSend()) {
        failedIds_.insert(keys.begin(), keys.end());
        return false;
    }
    NotifyRemoteGetRspPb rsp;
    auto rc = handoff(keys, *remoteApi_, useUbTransport_, rsp);
    if (rsp.has_ub_health_summary()) {
        CaptureRemoteUbHealth(rsp.ub_health_summary());
    }
    if (rsp.has_provider_ub_failure_detail()) {
        ubFailureDetail_ = rsp.provider_ub_failure_detail();
    }
    if (rc.IsError()) {
        if (rc.GetCode() == K_OUT_OF_MEMORY || rc.GetCode() == K_NO_SPACE) {
            lastRemainBytes_ = 0;
        }
        lastRc_ = rc;
        failedIds_.insert(keys.begin(), keys.end());
        return false;
    }
    failedIds_.insert(rsp.failed_object_keys().begin(), rsp.failed_object_keys().end());
    size_t completed = 0;
    for (const auto &key : keys) {
        if (failedIds_.count(key) == 0) {
            successIds_.insert(key);
            ++completed;
        }
    }
    if (progress_) {
        progress_->Deal(completed);
    }
    if (rsp.remain_bytes() != UINT64_MAX) {
        UpdateBatchFeedback(rsp.remain_bytes(), rsp.limit_rate(), false);
    }
    return true;
}

Status MigrateDataHandler::MigrateDataInBatches(std::vector<std::string> &needMigrateDataIds)
{
    RETURN_OK_IF_TRUE(needMigrateDataIds.empty());

    RETURN_IF_NOT_OK(PrepareRemoteMigration(needMigrateDataIds));

    for (auto it = needMigrateDataIds.begin(); it != needMigrateDataIds.end(); ++it) {
        if (stoppingPtr_ != nullptr && stoppingPtr_->load(std::memory_order_acquire)) {
            failedIds_.insert(it, needMigrateDataIds.end());
            RETURN_STATUS(K_NOT_READY, "Migration cancelled before collecting the next object");
        }
        if (IsRemoteLackResources()) {
            LOG(WARNING) << FormatString(
                "[Migrate Data] Remote node %s has no remain bytes, local node: %s, "
                "max batch size: %ld",
                remoteApi_->Address(), localAddr_, maxBatchSize_);
            std::transform(datas_.begin(), datas_.end(), std::inserter(failedIds_, failedIds_.end()),
                           [](const std::unique_ptr<BaseDataUnit> &d) { return d->Id(); });
            (void)failedIds_.insert(it, needMigrateDataIds.end());
            return Status(StatusCode::K_NO_SPACE, "[Migrate Data] No remain bytes");
        }
        CollectObjectForMigration(*it);
        if (lastRc_.IsError()) {
            INJECT_POINT_NO_RETURN("MigrateDataHandler.StopAfterTransportFailure");
            failedIds_.insert(it, needMigrateDataIds.end());
            return lastRc_;
        }
    }
    SendDataToRemote();
    return lastRc_;
}

Status MigrateDataHandler::PrepareRemoteMigration(const std::vector<std::string> &needMigrateDataIds)
{
    useUbTransport_ = ShouldUseFastTransport();
    Status s = Status::OK();
    if (ShouldResolvePeerTransport() && resolvePeerUrma_) {
        s = resolvePeerUrma_(useUbTransport_);
    }
    if (s.IsOk() && sendAdmission_) {
        s = sendAdmission_();
    }
    if (s.IsOk()) {
        if (useUbTransport_) {
            transport_ = std::make_shared<FastMigrateTransport2>();
        } else {
            transport_ = std::make_shared<TcpMigrateTransport>();
        }
        s = SpyOnRemoteRemainBytes();
    }
    if (s.IsError()) {
        (void)failedIds_.insert(needMigrateDataIds.begin(), needMigrateDataIds.end());
    }
    return s;
}

void MigrateDataHandler::CollectObjectForMigration(const std::string &objectKey)
{
    if (IsFull()) {
        SendDataToRemote();
        if (lastRc_.IsError()) {
            return;
        }
    }

    std::shared_ptr<SafeObjType> entry;
    Status rc = objectTable_->Get(objectKey, entry);
    if (rc.IsError()) {
        (void)skipIds_.emplace(objectKey);
        return;
    }

    rc = entry->TryRLock();
    if (rc.IsError()) {
        (void)skipIds_.emplace(objectKey);
        return;
    }

    ObjectKV objectKV(objectKey, *entry);
    rc = AddObjectDataLocked(objectKV);
    if (rc.IsError()) {
        LOG(WARNING) << FormatString("[Migrate Data] Skip adding object %s into migrate batch, error: %s", objectKey,
                                     rc.ToString());
    }
    entry->RUnlock();
}

std::string MigrateDataHandler::ResultToString(const MigrateResult &result)
{
    std::stringstream ss;
    ss << "[Migrate Data] Migrate to remmote node [" << result.address << "] result: ["
       << "return code: " << result.status.ToString() << ", "
       << "success objects count: " << result.successIds.size() << ", "
       << "skip objects count: " << result.skipIds.size() << ", "
       << "fail objects count: " << result.failedIds.size()
       << "]";
    return ss.str();
}

Status MigrateDataHandler::SpyOnRemoteRemainBytes()
{
    if (useUbTransport_) {
        size_t availableMemory = 0;
        Status rc = NodeSelector::Instance().TryGetAvailableMemory(remoteApi_->Address(), availableMemory);
        if (rc.IsOk()) {
            maxBatchSize_ = availableMemory;
        } else if (rc.GetCode() == StatusCode::K_NOT_READY) {
            LOG(WARNING) << FormatString(
                "[Migrate Data] Remote node %s is not ready from resource snapshot, local node: %s, status: %s",
                remoteApi_->Address(), localAddr_, rc.ToString());
            return rc;
        } else {
            LOG(WARNING) << FormatString(
                "[Migrate Data] Failed to get remote node %s available memory from resource snapshot, local node: %s, "
                "status: %s, fallback to remote probe",
                remoteApi_->Address(), localAddr_, rc.ToString());
            RETURN_IF_NOT_OK(SpyOnRemoteRemainBytesByRpc());
        }
    } else {
        RETURN_IF_NOT_OK(SpyOnRemoteRemainBytesByRpc());
    }

    if (IsRemoteLackResources()) {
        LOG(WARNING) << FormatString(
            "[Migrate Data] Remote node %s has no remain bytes, local node: %s, max batch size: %ld",
            remoteApi_->Address(), localAddr_, maxBatchSize_);
        RETURN_STATUS(StatusCode::K_NO_SPACE, "[Migrate Data] No remain bytes");
    }

    LOG(INFO) << FormatString(
        "[Migrate Data] Remote node %s remain bytes, local node: %s, max batch size: %ld",
        remoteApi_->Address(), localAddr_, maxBatchSize_);
    return Status::OK();
}

Status MigrateDataHandler::SpyOnRemoteRemainBytesByRpc()
{
    MigrateDataReqPb req;
    req.set_type(type_);
    ApplyRebalancePolicyFence(req);
    MigrateDataRspPb rsp;
    Status s = MigrateDataToRemoteRetry(remoteApi_, req, {}, rsp);
    if (rsp.has_ub_health_summary()) {
        CaptureRemoteUbHealth(rsp.ub_health_summary());
    }
    if (s.IsError()) {
        LOG(WARNING) << FormatString(
            "[Migrate Data] Spy on remote node %s remain bytes but meets error, local node: %s, status: %s",
            remoteApi_->Address(), localAddr_, s.ToString());
        if (s.GetCode() == StatusCode::K_NOT_READY) {
            RETURN_STATUS(StatusCode::K_NOT_READY,
                          FormatString("[Migrate Data] Remote node %s cannot accept data", remoteApi_->Address()));
        }
        return s;
    }
    if (!strategy_->CheckCondition(rsp)) {
        LOG(WARNING) << FormatString(
            "[Migrate Data] Remote node %s has insufficient space, local node: %s, remain bytes: %ld, "
            "available ratio: %.2f, scale down state: %d",
            remoteApi_->Address(), localAddr_, rsp.remain_bytes(),
            rsp.available_ratio(), static_cast<int>(rsp.scale_down_state()));
        RETURN_STATUS(StatusCode::K_NO_SPACE,
                      FormatString("[Migrate Data] Remote node %s has insufficient space", remoteApi_->Address()));
    }
    RETURN_IF_NOT_OK(TryUpdateRate(rsp.limit_rate()));
    AdjustMaxBatchSize(rsp.remain_bytes());
    return Status::OK();
}

void MigrateDataHandler::ApplyRebalancePolicyFence(MigrateDataReqPb &req) const
{
    if (!rebalancePolicyFence_.enabled) {
        return;
    }
    req.set_has_rebalance_policy_fence(true);
    req.set_target_eviction_policy(rebalancePolicyFence_.targetPolicy);
    req.set_target_eviction_policy_epoch(rebalancePolicyFence_.targetEpoch);
    req.set_rebalance_task_id(rebalancePolicyFence_.taskId);
}

void MigrateDataHandler::AdjustMaxBatchSize(uint64_t size)
{
    if (size == UINT64_MAX) {
        return;
    }
    maxBatchSize_ = std::min<uint64_t>(maxBatchSize_, size);
}

void MigrateDataHandler::UpdateBatchFeedback(uint64_t remainBytes, uint64_t rate, bool probeIfBusy)
{
    if (remainBytes != UINT64_MAX) {
        AdjustMaxBatchSize(remainBytes);
        lastRemainBytes_ = remainBytes;
    }
    if (!probeIfBusy && rate == 0) {
        // PrepareTransportSend probes a busy target only if there is another Append batch.
        selfHealAttempted_ = false;
        limiter_.UpdateRate(0);
        return;
    }
    Status rateStatus = TryUpdateRate(rate);
    LOG_IF_ERROR(rateStatus, FormatString("[Migrate Data] Rate update failed for %s", remoteApi_->Address()));
}

bool MigrateDataHandler::IsRemoteLackResources() const
{
    constexpr uint64_t minRemianBytes = 1024ul * 1024ul;
    // Rebalance targets can recycle cold memory while receiving the next object. Do not let the legacy 1 MiB
    // batching floor prevent that allocation from reaching the target; maxBatchSize_ == 0 naturally produces
    // single-object batches. Scale-down keeps its strict remaining-capacity admission.
    const bool canRecycleTargetMemory = (type_ == MigrateType::SPILL
                                         || type_ == MigrateType::REBALANCE_KEEP_LOCAL);
    if (canRecycleTargetMemory) {
        return false;
    }
    return maxBatchSize_ < minRemianBytes;
}

Status MigrateDataHandler::AddObjectDataLocked(const ObjectKV &objectKV)
{
    const auto &objectKey = objectKV.GetObjKey();
    const auto &entry = objectKV.GetObjEntry();
    if (entry->IsAppend()) {
        skipIds_.emplace(objectKey);
        return Status::OK();
    }
    if (entry->stateInfo.IsCacheInvalid() || entry->IsInvalid()) {
        (void)skipIds_.emplace(objectKey);
        return Status::OK();
    }

    auto shmUnit = entry->GetShmUnit();
    if (entry->IsSpilled() && shmUnit == nullptr) {
        std::vector<RpcMessage> data;
        Status rc = WorkerOcSpill::Instance()->Get(objectKey, data, entry->GetDataSize());
        if (rc.IsOk()) {
            datas_.emplace_back(std::make_unique<PayloadData>(objectKey, entry->GetCreateTime(), std::move(data),
                                                              entry->GetDataSize()));
        } else {
            (void)failedIds_.emplace(objectKey);
            return rc;
        }
    } else {
        if (shmUnit == nullptr) {
            (void)failedIds_.emplace(objectKey);
            RETURN_STATUS_LOG_ERROR(K_NOT_FOUND,
                                    FormatString("[Migrate Data] Object %s has no shm unit when migrating", objectKey));
        }
        datas_.emplace_back(std::make_unique<ShmData>(objectKey, entry->GetCreateTime(), std::move(shmUnit),
                                                      entry->GetDataSize(), entry->GetMetadataSize()));
    }
    currBatchSize_ += entry->GetDataSize();
    ++currBatchCount_;
    return Status::OK();
}

void MigrateDataHandler::DemotePrimaryCopies(const std::unordered_set<ImmutableString> &successIds)
{
    uint64_t demotedCount = 0;
    for (size_t i = 0; i < datas_.size(); ++i) {
        const auto &data = datas_[i];
        const auto &objectKey = data->Id();
        if (successIds.find(objectKey) == successIds.end()) {
            continue;
        }
        std::shared_ptr<SafeObjType> safeEntry;
        if (objectTable_->Get(objectKey, safeEntry).IsError() || safeEntry == nullptr) {
            continue;  // object already evicted or erased between migration and demote
        }
        if (safeEntry->WLock().IsError()) {
            continue;  // a deleted or null entry cannot retain a live primary view
        }
        Raii unlockRaii([safeEntry]() { safeEntry->WUnlock(); });
        // The primary switch confirms the exact version captured in this batch. A same-key recreation after the send
        // is a different object and must not be demoted by this completed migration.
        if ((*safeEntry)->GetCreateTime() != data->Version()) {
            continue;
        }
        if ((*safeEntry)->IsBinary()) {
            (*safeEntry)->stateInfo.SetPrimaryCopy(false);
            demotedCount++;
        }
    }
    if (demotedCount > 0) {
        VLOG(1) << FormatString("[Migrate Data] Demoted %lu primary copies to local for rebalance-keep-local",
                                demotedCount);
    }
}

void MigrateDataHandler::ReleaseResources(const std::unordered_set<ImmutableString> &successIds,
                                          const std::unordered_set<ImmutableString> &expiredIds)
{
    if (type_ == MigrateType::SCALE_DOWN) {
        return;  // source worker is leaving; keep its copy as-is
    }
    std::unordered_set<ImmutableString> releaseIds = expiredIds;
    if (type_ == MigrateType::REBALANCE_KEEP_LOCAL) {
        DemotePrimaryCopies(successIds);
    } else {
        releaseIds.insert(successIds.begin(), successIds.end());
    }
    // SPILL releases confirmed and expired source copies. REBALANCE_KEEP_LOCAL retains only confirmed replicas and
    // releases expired versions, because the target never committed those stale objects.
    uint64_t releasedCount = 0;
    uint64_t releasedBytes = 0;
    for (size_t i = 0; i < datas_.size(); ++i) {
        const auto &data = datas_[i];
        const auto &objectKey = data->Id();
        if (releaseIds.find(objectKey) == releaseIds.end()) {
            continue;
        }

        Status rc = AsyncResourceReleaser::Instance().Release(objectKey, data->Version());
        if (rc.IsError()) {
            LOG_IF_ERROR(AsyncResourceReleaser::Instance().AddTask(std::move(preparedReleaseTasks_[i])),
                         FormatString("Failed to transfer prepared source cleanup for object %s", objectKey));
            continue;
        }
        releasedCount++;
        releasedBytes += data->Size();
    }

    if (releasedCount > 0) {
        VLOG(1) << FormatString("[Migrate Data] Released %lu objects for spill type, total %lu bytes", releasedCount,
                                releasedBytes);
    }
}

void MigrateDataHandler::SendDataToRemote()
{
    PerfPoint pointAll(PerfKey::WORKER_SEND_DATA_TO_REMOTE);
    if (datas_.empty()) {
        Clear();
        return;
    }
    if (!PrepareTransportSend()) {
        return;
    }
    Status prepareRc = PrepareReleaseTasks();
    if (prepareRc.IsError()) {
        std::transform(datas_.begin(), datas_.end(), std::inserter(failedIds_, failedIds_.end()),
                       [](const std::unique_ptr<BaseDataUnit> &data) { return data->Id(); });
        lastRc_ = prepareRc;
        Clear();
        return;
    }

    MigrateTransport::Request req{ .type = type_,
                                   .api = remoteApi_,
                                   .datas = &datas_,
                                   .localAddr = localAddr_,
                                   .batchSize = currBatchSize_,
                                   .progress = progress_,
                                   .objectHeats = objectHeats_.empty() ? nullptr : &objectHeats_,
                                   .rebalancePolicyFence =
                                       rebalancePolicyFence_.enabled ? &rebalancePolicyFence_ : nullptr };
    MigrateTransport::Response rsp;
    PerfPoint point(PerfKey::WORKER_MIGRATE_TRANSPORT_SEND_DATA);
    INJECT_POINT_NO_RETURN("MigrateDataHandler.BeforeTransportSend");
    INJECT_POINT_NO_RETURN("MigrateDataHandler.TransportBatchStarted");
    auto transportStartUs = GetSteadyClockTimeStampUs();
    Status s = transport_->MigrateDataToRemote(req, rsp);
    auto transportUs = GetSteadyClockTimeStampUs() - transportStartUs;

    LOG(INFO) << "[Migrate Data] Batch finished: source=" << localAddr_
              << ", target=" << remoteApi_->Address()
              << ", type=" << static_cast<int>(type_)
              << ", object_count=" << datas_.size()
              << ", batch_bytes=" << currBatchSize_
              << ", response_success_count=" << rsp.successKeys.size()
              << ", response_failed_count=" << rsp.failedKeys.size()
              << ", response_skipped_count=" << rsp.skipKeys.size()
              << ", response_expired_count=" << rsp.expiredKeys.size()
              << ", limit_rate=" << rsp.limitRate
              << ", elapsed_ms=" << transportUs / SECS_TO_MS;

    point.Record();
    HandleMigrationTransportResponse(s, rsp);
    Clear();
}

Status MigrateDataHandler::PrepareReleaseTasks()
{
    preparedReleaseTasks_.clear();
    if (type_ == MigrateType::SCALE_DOWN) {
        return Status::OK();
    }
    try {
        preparedReleaseTasks_.resize(datas_.size());
    } catch (const std::exception &e) {
        RETURN_STATUS(K_OUT_OF_MEMORY, FormatString("Failed to reserve source cleanup ownership: %s", e.what()));
    } catch (...) {
        RETURN_STATUS(K_OUT_OF_MEMORY, "Failed to reserve source cleanup ownership");
    }
    for (size_t i = 0; i < datas_.size(); ++i) {
        RETURN_IF_NOT_OK(AsyncResourceReleaser::Instance().PrepareTask(datas_[i]->Id(), datas_[i]->Version(),
                                                                       preparedReleaseTasks_[i]));
    }
    return Status::OK();
}

bool MigrateDataHandler::PrepareTransportSend()
{
    if (!CheckSendAdmission()) {
        return false;
    }
    Status rateRc = EnsureRateForBatch();
    if (rateRc.IsError()) {
        LOG(WARNING) << FormatString("[Migrate Data] Remote %s rate is not usable after probe: %s",
                                     remoteApi_->Address(), rateRc.ToString());
        std::transform(datas_.begin(), datas_.end(), std::inserter(failedIds_, failedIds_.end()),
                       [](const std::unique_ptr<BaseDataUnit> &data) { return data->Id(); });
        lastRc_ = rateRc;
        Clear();
        return false;
    }
    uint64_t waitBudgetMs = UINT64_MAX;
    if (type_ == MigrateType::SCALE_DOWN) {
        // Bounded per-batch wait: a collapsed advertised rate must fail fast into the existing
        // redirect pipeline instead of sleeping to the token refill pace. The budget is never below
        // the admission bound, so a batch admitted by EnsureRateForBatch only times out on a
        // post-admission rate drop.
        waitBudgetMs = std::max<uint64_t>(RATE_LIMIT_WAIT_BUDGET_MS,
                                          GetScaleDownMaxLimiterWaitMilliseconds(currBatchSize_));
    }
    if (!limiter_.WaitAllow(currBatchSize_, stoppingPtr_, waitBudgetMs)) {
        LOG(WARNING) << FormatString(
            "event=MIGRATE_LIMITER_WAIT_FAILED target=%s batch_count=%zu batch_bytes=%lu budget_ms=%lu",
            remoteApi_->Address(), datas_.size(), currBatchSize_, waitBudgetMs);
        std::transform(datas_.begin(), datas_.end(), std::inserter(failedIds_, failedIds_.end()),
                       [](const std::unique_ptr<BaseDataUnit> &data) { return data->Id(); });
        lastRc_ = Status(K_NOT_READY, "Migration rate-limit wait cancelled or budget exceeded");
        Clear();
        return false;
    }
    return CheckSendAdmission();
}

Status MigrateDataHandler::EnsureRateForBatch()
{
    bool busy = limiter_.IsRemoteBusyNode();
    if (!busy && type_ != MigrateType::SCALE_DOWN) {
        return Status::OK();
    }
    uint64_t estimatedWaitMs = limiter_.EstimateWaitMilliseconds(currBatchSize_);
    uint64_t maxWaitMs = GetScaleDownMaxLimiterWaitMilliseconds(currBatchSize_);
    bool scaleDownWaitTooLong = type_ == MigrateType::SCALE_DOWN
                                && estimatedWaitMs > maxWaitMs;
    if (!busy && !scaleDownWaitTooLong) {
        return Status::OK();
    }
    LOG(INFO) << "event=MIGRATE_LIMITER_SLOW target=" << remoteApi_->Address() << " batch_count=" << datas_.size()
              << " batch_bytes=" << currBatchSize_ << " estimated_wait_ms=" << estimatedWaitMs
              << " wait_limit_ms=" << maxWaitMs << " action=probe";
    return SelfHealBusyRate(currBatchSize_);
}

bool MigrateDataHandler::CheckSendAdmission()
{
    if (stoppingPtr_ != nullptr && stoppingPtr_->load(std::memory_order_acquire)) {
        std::transform(datas_.begin(), datas_.end(), std::inserter(failedIds_, failedIds_.end()),
                       [](const std::unique_ptr<BaseDataUnit> &data) { return data->Id(); });
        lastRc_ = Status(K_NOT_READY, "Migration cancelled before transport send");
        Clear();
        return false;
    }
    if (!sendAdmission_) {
        return true;
    }
    auto status = sendAdmission_();
    if (status.IsOk()) {
        return true;
    }
    std::transform(datas_.begin(), datas_.end(), std::inserter(failedIds_, failedIds_.end()),
                   [](const std::unique_ptr<BaseDataUnit> &data) { return data->Id(); });
    lastRc_ = std::move(status);
    Clear();
    INJECT_POINT_NO_RETURN("MigrateDataHandler.SendAdmissionDenied");
    return false;
}

void MigrateDataHandler::HandleMigrationTransportResponse(const Status &status, MigrateTransport::Response &response)
{
    if (response.ubFailureDetail.has_value()) {
        ubFailureDetail_ = std::move(response.ubFailureDetail);
    }
    if (response.ubHealthSummary.has_value()) {
        ubHealthSummary_ = std::move(response.ubHealthSummary);
    }
    if (status.IsError()) {
        LOG(ERROR) << FormatString("[Migrate Data] Send %ld objects[%ld bytes] data to %s failed, error message: %s",
                                   datas_.size(), currBatchSize_, remoteApi_->Address(), status.ToString());
        std::transform(datas_.begin(), datas_.end(), std::inserter(failedIds_, failedIds_.end()),
                       [](const std::unique_ptr<BaseDataUnit> &data) { return data->Id(); });
        lastRc_ = status;
        return;
    }
    successIds_.insert(response.successKeys.begin(), response.successKeys.end());
    failedIds_.insert(response.failedKeys.begin(), response.failedKeys.end());
    skipIds_.insert(response.skipKeys.begin(), response.skipKeys.end());
    UpdateBatchFeedback(response.remainBytes, response.limitRate, true);
    ReleaseResources(response.successKeys, response.expiredKeys);
}

Status MigrateDataHandler::MigrateDataToRemoteRetry(const std::shared_ptr<WorkerRemoteWorkerOCApi> &api,
                                                    MigrateDataReqPb &req, const std::vector<MemView> &payloads,
                                                    MigrateDataRspPb &rsp)
{
    const int maxRetryCount = 3;
    int count = 0;
    Status status;
    do {
        if (stoppingPtr_ != nullptr && stoppingPtr_->load(std::memory_order_acquire)) {
            RETURN_STATUS(K_NOT_READY, "Migration cancelled before remote probe");
        }
        count++;
        status = api->MigrateData(req, payloads, rsp);
        if (!IsRpcError(status)) {
            break;
        }
        rsp.Clear();
    } while (count <= maxRetryCount);
    return status;
}

bool MigrateDataHandler::WaitForBusyHealRetry(uint64_t sleepMs) const
{
    const uint64_t actualSleep = RandomData().GetRandomUint64(
        sleepMs, std::min(sleepMs * BUSY_HEAL_BACKOFF_FACTOR, BUSY_HEAL_MAX_SLEEP_MS));
    for (uint64_t slept = 0;
         slept < actualSleep && (stoppingPtr_ == nullptr || !stoppingPtr_->load(std::memory_order_relaxed));
         slept += BUSY_HEAL_CANCEL_POLL_MS) {
        std::this_thread::sleep_for(std::chrono::milliseconds(BUSY_HEAL_CANCEL_POLL_MS));
    }
    return stoppingPtr_ == nullptr || !stoppingPtr_->load(std::memory_order_relaxed);
}

Status MigrateDataHandler::SelfHealBusyRate(uint64_t requiredSize)
{
    if (selfHealAttempted_) {
        return lastHealStatus_;
    }
    selfHealAttempted_ = true;
    auto startMs = static_cast<uint64_t>(GetSteadyClockTimeStampMs());
    int probesMade = 0;
    auto deadline = startMs + BUSY_HEAL_BUDGET_MS;
    uint64_t rate = 0;
    uint64_t estimatedWaitMs = UINT64_MAX;
    bool recovered = false;
    Status lastErr;
    MigrateDataReqPb req;
    MigrateDataRspPb rsp;
    uint64_t sleepMs = BUSY_HEAL_INITIAL_SLEEP_MS;
    while (!recovered && probesMade < BUSY_HEAL_MAX_PROBES
           && static_cast<uint64_t>(GetSteadyClockTimeStampMs()) < deadline
           && (stoppingPtr_ == nullptr || !stoppingPtr_->load(std::memory_order_relaxed))) {
        INJECT_POINT_NO_RETURN("MigrateDataHandler.SelfHealBusyRate.probe");
        if (!WaitForBusyHealRetry(sleepMs)) {
            break;
        }
        lastErr = remoteApi_->MigrateDataProbe(req, rsp, BUSY_HEAL_PROBE_TIMEOUT_MS);
        if (rsp.has_ub_health_summary()) {
            CaptureRemoteUbHealth(rsp.ub_health_summary());
        }
        if (lastErr.IsOk()) {
            rate = rsp.limit_rate();
            limiter_.UpdateRate(rate);
            estimatedWaitMs = limiter_.EstimateWaitMilliseconds(requiredSize);
            recovered = IsRateRecovered(rate, requiredSize);
        }
        VLOG(1) << FormatString("[Migrate Data] busy re-probe for %s: attempt %d, rate=%lu, rc=%s",
                                remoteApi_->Address(), probesMade + 1, rate, lastErr.ToString());
        ++probesMade;
        sleepMs = std::min(sleepMs * BUSY_HEAL_BACKOFF_FACTOR, BUSY_HEAL_MAX_SLEEP_MS);
        rsp.Clear();
    }
    if (!recovered) {
        limiter_.UpdateRate(rate);
    }
    lastHealStatus_ = BuildHealResult(recovered, rate, probesMade, lastErr);
    LOG(INFO) << "event=MIGRATE_RATE_REFRESH target=" << remoteApi_->Address() << " attempts=" << probesMade
              << " new_rate_bps=" << rate << " estimated_wait_ms=" << estimatedWaitMs
              << " elapsed_ms=" << GetSteadyClockTimeStampMs() - startMs
              << " status=" << lastHealStatus_.ToString();
    return lastHealStatus_;
}

bool MigrateDataHandler::IsRateRecovered(uint64_t rate, uint64_t requiredSize) const
{
    if (rate == 0) {
        return false;
    }
    if (type_ != MigrateType::SCALE_DOWN) {
        return true;
    }
    // Token balance is one-shot burst credit refilled under stale rates; the next batch still pays
    // requiredSize/rate. Recovery must be judged on that steady-state cost, never on token balance.
    const uint64_t steadyWaitMs = requiredSize * SECS_TO_MS / rate + 1;
    return steadyWaitMs <= GetScaleDownMaxLimiterWaitMilliseconds(requiredSize);
}

uint64_t MigrateDataHandler::GetScaleDownMaxLimiterWaitMilliseconds(uint64_t requiredSize) const
{
    uint64_t configuredRate = static_cast<uint64_t>(FLAGS_data_migrate_rate_limit_mb) * MB_TO_BYTES;
    if (configuredRate == 0) {
        return SCALE_DOWN_MIN_LIMITER_WAIT_MS;
    }
    uint64_t configuredWaitMs = requiredSize * SECS_TO_MS / configuredRate + 1;
    return std::max(SCALE_DOWN_MIN_LIMITER_WAIT_MS, configuredWaitMs);
}

Status MigrateDataHandler::BuildHealResult(bool recovered, uint64_t rate, int probesMade, const Status &lastErr)
{
    if (stoppingPtr_ != nullptr && stoppingPtr_->load(std::memory_order_relaxed)) {
        LOG(INFO) << FormatString("[Migrate Data] self-heal cancelled for %s during shutdown",
                                  remoteApi_->Address());
        return Status(K_RUNTIME_ERROR, "Cancelled during shutdown");
    }
    if (!recovered) {
        return lastErr.IsError()
                   ? lastErr
                   : Status(K_NOT_READY,
                            FormatString("Remote node %s can't provide usable bandwidth after %d probes, rate: %lu",
                                         remoteApi_->Address(), probesMade, rate));
    }
    return Status::OK();
}

void MigrateDataHandler::CaptureRemoteUbHealth(const UbHealthSummaryPb &encoded)
{
    UbHealthSummary summary;
    if (DecodeUbHealthSummary(encoded, summary).IsOk() && summary.worker == remoteApi_->GetHostPort()) {
        ubHealthSummary_ = std::move(summary);
    }
}

Status MigrateDataHandler::TryUpdateRate(uint64_t rate)
{
    if (rate != 0) {
        selfHealAttempted_ = false;
        lastHealStatus_ = Status::OK();
        limiter_.UpdateRate(rate);
        if (type_ == MigrateType::SCALE_DOWN) {
            uint64_t estimatedWaitMs = limiter_.EstimateWaitMilliseconds(currBatchSize_);
            constexpr uint32_t lowRateLogEveryN = 10;
            if (estimatedWaitMs > GetScaleDownMaxLimiterWaitMilliseconds(currBatchSize_)) {
                LOG_EVERY_N(INFO, lowRateLogEveryN)
                    << "event=MIGRATE_RATE_LOW target=" << remoteApi_->Address() << " batch_bytes=" << currBatchSize_
                    << " advertised_rate_bps=" << rate << " estimated_wait_ms=" << estimatedWaitMs;
            }
        }
        return Status::OK();
    }
    return SelfHealBusyRate(currBatchSize_);
}

MigrateDataHandler::MigrateResult MigrateDataHandler::ConstructResult(Status status) const
{
    return { .address = remoteApi_->Address(),
             .status = status,
             .successIds = successIds_,
             .failedIds = failedIds_,
             .skipIds = skipIds_,
             .strategy = strategy_,
             .ubFailureDetail = ubFailureDetail_,
             .ubHealthSummary = ubHealthSummary_,
             .targetRemainBytes = lastRemainBytes_ };
}

void MigrateDataHandler::Clear()
{
    currBatchSize_ = 0;
    currBatchCount_ = 0;
    datas_.clear();
    preparedReleaseTasks_.clear();
}

}  // namespace object_cache
}  // namespace datasystem
