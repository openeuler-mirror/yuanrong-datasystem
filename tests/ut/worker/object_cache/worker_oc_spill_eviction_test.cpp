/**
 * Copyright (c) Huawei Technologies Co., Ltd. 2024. All rights reserved.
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
 * Description: Test SpillFileManager and eviction manager.
 */

#include "datasystem/common/util/uuid_generator.h"
#include "datasystem/common/object_cache/object_ref_info.h"
#include "datasystem/common/shared_memory/allocator.h"
#include "datasystem/object/object_enum.h"
#include "datasystem/utils/status.h"
#include "datasystem/worker/object_cache/worker_oc_eviction_manager.h"
#include "datasystem/worker/object_cache/spill/worker_oc_spill.h"

#include <algorithm>
#include <cstddef>
#include <cstdint>
#include <memory>
#include <string>
#include <thread>
#include <unistd.h>
#include <vector>

#include <gtest/gtest.h>

#include "ut/common.h"
#include "datasystem/common/constants.h"
#include "datasystem/common/iam/tenant_auth_manager.h"
#include "datasystem/common/perf/perf_manager.h"
#include "datasystem/protos/master_object.pb.h"
#include "datasystem/common/util/file_util.h"
#include "datasystem/common/util/net_util.h"
#include "datasystem/common/util/thread_pool.h"
#include "datasystem/common/log/log.h"
#include "datasystem/worker/object_cache/obj_cache_shm_unit.h"
#include "eviction_manager_common.h"
#include "test_metadata_route.h"

DS_DECLARE_string(spill_directory);
DS_DECLARE_string(spill_io_mode);
DS_DECLARE_uint64(spill_file_open_limit);
DS_DECLARE_uint64(spill_file_max_size_mb);
DS_DECLARE_uint64(spill_size_limit);

using namespace datasystem::object_cache;

namespace datasystem {
namespace ut {

class SpillEvictionTest : public CommonTest, public EvictionManagerCommon {
public:
    void SetUp()
    {
        CommonTest::SetUp();

        const uint64_t memSize = 1024ul * 1024ul * 1024ul;
        allocator = datasystem::memory::Allocator::Instance();
        allocator->Init(memSize);

        FLAGS_spill_directory = "./spill" + GetStringUuid();
        FLAGS_spill_size_limit = maxSize_;
        FLAGS_v = 1;
        WorkerOcSpill::Instance()->ResetForTest();

        objectTable_ = std::make_shared<ObjectTable>();
        gRefTable_ = std::make_shared<ObjectGlobalRefTable<ClientKey>>();
        evictionManager_ = std::make_shared<WorkerOcEvictionManager>(objectTable_, workerAddr_, workerAddr_,
                                                                     GetTestMetadataRoute());
        DS_ASSERT_OK(evictionManager_->Init(gRefTable_));

        handler_ = WorkerOcSpill::Instance();
        LOG_IF_ERROR(inject::Set("worker.Spill.Sync", "return()"), "set inject point failed");
    }

    void TearDown() override
    {
        evictionManager_.reset();
        gRefTable_.reset();
        objectTable_.reset();
        WorkerOcSpill::Instance()->ResetForTest();
        CommonTest::TearDown();
    }

    void CreateObjects(const std::string &prefix, uint64_t dataSize, uint32_t count,
                       WriteMode mode = WriteMode::NONE_L2_CACHE)
    {
        for (uint32_t i = 0; i < count; ++i) {
            std::string objectKey = prefix + GetModeName(mode) + std::to_string(i);
            DS_ASSERT_OK(CreateObject(objectKey, dataSize, mode));
        }
    }

    void SpillEvictMock(const std::string &objectKey, const void *buffer, uint64_t size, bool retry = false,
                        bool evictable = true)
    {
        evictionManager_->TryEvictSpilledObjects(size);
        if (retry) {
            Status rc;
            const size_t maxRetryCount = 5;
            for (size_t i = 0; i < maxRetryCount; ++i) {
                rc = WorkerOcSpill::Instance()->Spill(objectKey, buffer, size, evictable);
                if (rc.GetCode() == StatusCode::K_NO_SPACE) {
                    constexpr int sleepTimes = 50'000;
                    usleep(sleepTimes);
                } else {
                    break;
                }
            }
            DS_ASSERT_OK(rc);
        } else {
            DS_ASSERT_OK(WorkerOcSpill::Instance()->Spill(objectKey, buffer, size, evictable));
        }
    }

    void TestEvictionTraceAggregatorClassifiesSuccessAndFailedKeys()
    {
        WorkerOcEvictionManager::EvictionTraceAggregator aggregator;
        WorkerOcEvictionManager::EvictionTrace successTrace("spill_task_success");
        successTrace.action = WorkerOcEvictionManager::Action::SPILL;
        successTrace.rc = Status::OK();
        successTrace.AddObjectKeySize("success_key_0", 1);
        successTrace.AddObjectKeySize("success_key_1", 1);
        aggregator.Add(successTrace);

        WorkerOcEvictionManager::EvictionTrace failedTrace("spill_task_failed");
        failedTrace.action = WorkerOcEvictionManager::Action::SPILL;
        failedTrace.rc = Status(K_RUNTIME_ERROR, "spill failed");
        failedTrace.AddObjectKeySize("failed_key_0", 1);
        aggregator.Add(failedTrace);

        const auto &summaries = aggregator.GetSummaries();
        const auto &summary = summaries.at(WorkerOcEvictionManager::Action::SPILL);
        ASSERT_EQ(summary.successKeyCount, uint64_t(2));
        ASSERT_EQ(summary.failedKeys.size(), size_t(1));
        ASSERT_TRUE(std::find(summary.failedKeys.begin(), summary.failedKeys.end(), "failed_key_0")
                    != summary.failedKeys.end());
    }

    void TestEvictionTraceAggregatorTreatsWholeTraceAsFailedWhenNoFailedKeyDetails()
    {
        WorkerOcEvictionManager::EvictionTraceAggregator aggregator;
        WorkerOcEvictionManager::EvictionTrace trace("failed_task");
        trace.action = WorkerOcEvictionManager::Action::DELETE;
        trace.rc = Status(K_RUNTIME_ERROR, "delete failed");
        trace.AddObjectKeySize("failed_key_0", 1);
        trace.AddObjectKeySize("failed_key_1", 1);

        aggregator.Add(trace);

        const auto &summaries = aggregator.GetSummaries();
        const auto &summary = summaries.at(WorkerOcEvictionManager::Action::DELETE);
        ASSERT_EQ(summary.successKeyCount, uint64_t(0));
        ASSERT_EQ(summary.failedKeys.size(), size_t(2));
        ASSERT_TRUE(std::find(summary.failedKeys.begin(), summary.failedKeys.end(), "failed_key_0")
                    != summary.failedKeys.end());
        ASSERT_TRUE(std::find(summary.failedKeys.begin(), summary.failedKeys.end(), "failed_key_1")
                    != summary.failedKeys.end());
    }

    void TestEvictionTraceAggregatorFlushesWhenKeyCountExceedsThreshold()
    {
        WorkerOcEvictionManager::EvictionTraceAggregator aggregator;
        constexpr size_t threshold = 32;
        for (size_t i = 0; i < threshold; ++i) {
            WorkerOcEvictionManager::EvictionTrace trace("key_" + std::to_string(i));
            trace.action = WorkerOcEvictionManager::Action::FREE_MEMORY;
            trace.rc = Status::OK();
            trace.AddObjectKeySize(trace.taskId, 1);
            aggregator.Add(trace);
        }

        const auto &summaries = aggregator.GetSummaries();
        const auto &summary = summaries.at(WorkerOcEvictionManager::Action::FREE_MEMORY);
        ASSERT_EQ(summary.successKeyCount, uint64_t(0));
        ASSERT_EQ(summary.failedKeys.size(), size_t(0));
    }

    void TestEvictionTraceAggregatorCountsRetryableStatusesByObject()
    {
        WorkerOcEvictionManager::EvictionTraceAggregator aggregator;
        WorkerOcEvictionManager::EvictionTrace tryAgainTrace("try_again_task");
        tryAgainTrace.action = WorkerOcEvictionManager::Action::SPILL;
        tryAgainTrace.rc = Status(K_TRY_AGAIN, "retry later");
        tryAgainTrace.AddObjectKeySize("try_again_key_0", 1);
        tryAgainTrace.AddObjectKeySize("try_again_key_1", 1);
        aggregator.Add(tryAgainTrace);

        WorkerOcEvictionManager::EvictionTrace notReadyTrace("not_ready_task");
        notReadyTrace.action = WorkerOcEvictionManager::Action::SPILL;
        notReadyTrace.rc = Status(K_NOT_READY, "not ready");
        notReadyTrace.AddObjectKeySize("not_ready_key_0", 1);
        notReadyTrace.AddObjectKeySize("not_ready_key_1", 1);
        notReadyTrace.AddObjectKeySize("not_ready_key_2", 1);
        aggregator.Add(notReadyTrace);

        const auto &summary = aggregator.GetSummaries().at(WorkerOcEvictionManager::Action::SPILL);
        ASSERT_EQ(summary.successKeyCount, uint64_t(0));
        ASSERT_EQ(summary.failedKeys.size(), size_t(0));
        ASSERT_EQ(summary.tryAgainCount, uint64_t(2));
        ASSERT_EQ(summary.notReadyCount, uint64_t(3));
        ASSERT_EQ(WorkerOcEvictionManager::GetActionName(WorkerOcEvictionManager::Action::SPILL), "spill");
    }

    void TestEvictionTraceAggregatorRetryableCountsNotFlushedByKeyThreshold()
    {
        WorkerOcEvictionManager::EvictionTraceAggregator aggregator;
        constexpr size_t threshold = 32;
        WorkerOcEvictionManager::EvictionTrace tryAgainTrace("try_again_task");
        tryAgainTrace.action = WorkerOcEvictionManager::Action::END_LIFE;
        tryAgainTrace.rc = Status(K_TRY_AGAIN, "retry later");
        for (size_t i = 0; i < threshold / 2; ++i) {
            tryAgainTrace.AddObjectKeySize("try_again_key_" + std::to_string(i), 1);
        }
        aggregator.Add(tryAgainTrace);

        WorkerOcEvictionManager::EvictionTrace notReadyTrace("not_ready_task");
        notReadyTrace.action = WorkerOcEvictionManager::Action::END_LIFE;
        notReadyTrace.rc = Status(K_NOT_READY, "not ready");
        for (size_t i = 0; i < threshold / 2; ++i) {
            notReadyTrace.AddObjectKeySize("not_ready_key_" + std::to_string(i), 1);
        }
        aggregator.Add(notReadyTrace);

        const auto &summary = aggregator.GetSummaries().at(WorkerOcEvictionManager::Action::END_LIFE);
        ASSERT_EQ(summary.successKeyCount, uint64_t(0));
        ASSERT_EQ(summary.failedKeys.size(), size_t(0));
        ASSERT_EQ(summary.tryAgainCount, uint64_t(threshold / 2));
        ASSERT_EQ(summary.notReadyCount, uint64_t(threshold / 2));
    }

    void VerifyRoundOwnsSpillRegistration()
    {
        const std::string key = "round-owned-spill";
        constexpr uint64_t size = 4096;
        DS_ASSERT_OK(CreateObject(key, size));
        DS_ASSERT_OK(DeleteObject(key));
        DS_ASSERT_OK(CreateObject(key, size));
        std::shared_ptr<SafeObjType> entry;
        DS_ASSERT_OK(objectTable_->Get(key, entry));
        (*entry)->SetCreateTime(2);
        bool released = true;
        auto stale = evictionManager_->SubmitSpillTask(key, 1, nullptr);
        DS_ASSERT_OK(evictionManager_->CompleteSpillTask(stale.get(), released));
        ASSERT_FALSE(released);
        ASSERT_NE((*entry)->GetShmUnit(), nullptr);

        using Manager = WorkerOcEvictionManager;
        std::unordered_map<std::string, Manager::SpillTask> tasks;
        tasks.emplace(key, BuildReadySpillTask(key, size));
        const auto shmBytes = Manager::GetShmReclaimSize(*entry);
        tasks.at(key).trace->shmBytes = shmBytes;
        Manager::EvictionRetryList retry;
        Manager::EvictionLoopState st;
        st.spillTasks = &tasks;
        st.evictFailedIds = &retry;
        st.pendingSpillSize = size;
        st.pendingSpillShmBytes = shmBytes;
        st.needSize = size;
        st.forceEvict = true;
        auto submit = [&]() -> Status {
            RETURN_IF_NOT_OK(entry->WLock());
            bool locked = true;
            Raii unlock([&] {
                if (locked) {
                    entry->WUnlock();
                }
            });
            auto trace = std::make_unique<Manager::EvictionTrace>(key);
            trace->AddObjectKeySize(key, size);
            trace->shmBytes = Manager::GetShmReclaimSize(*entry);
            trace->action = Manager::Action::SPILL;
            return evictionManager_->TryEvictObject(entry, std::move(trace), st, locked, { key });
        };
        EXPECT_EQ(submit().GetCode(), K_TRY_AGAIN);
        EXPECT_EQ(st.pendingSpillSize, size);
        EXPECT_EQ(st.pendingSpillShmBytes, shmBytes);
        evictionManager_->ResolveSpillFutures(st, Manager::SpillReleaseMode::DRAIN);
        EXPECT_EQ(st.pendingSpillSize, 0U);
        EXPECT_EQ(st.pendingSpillShmBytes, 0U);
        EXPECT_EQ(st.forceReclaimShmBytes, 0U);
        ASSERT_TRUE(tasks.empty());
        DS_ASSERT_OK(submit());
        EXPECT_EQ(st.pendingSpillSize, size);
        EXPECT_EQ(st.pendingSpillShmBytes, shmBytes);
        evictionManager_->ResolveSpillFutures(st, Manager::SpillReleaseMode::DRAIN);
        EXPECT_EQ(st.pendingSpillSize, 0U);
        EXPECT_EQ(st.pendingSpillShmBytes, 0U);
        EXPECT_EQ(st.forceEvictedSize, size);
        EXPECT_EQ(st.forceReclaimShmBytes, shmBytes);
        EXPECT_TRUE(tasks.empty());
    }

    void VerifyBufferedSyncRetainsShmUntilRetry()
    {
        constexpr size_t size = 32 * 1024;
        const std::string key = "buffered-sync-retry";
        DS_ASSERT_OK(CreateObject(key, size));
        std::shared_ptr<SafeObjType> entry;
        DS_ASSERT_OK(objectTable_->Get(key, entry));
        auto *value = static_cast<uint8_t *>((*entry)->GetShmUnit()->GetPointer()) + (*entry)->GetMetadataSize();
        std::fill_n(value, size, 0x6a);
        auto completions = std::make_shared<WorkerOcEvictionManager::SpillTaskCompletionQueue>();
        bool released = false;
        auto spill = [&] {
            auto future = evictionManager_->SubmitSpillTask(key, (*entry)->GetCreateTime(), completions);
            return evictionManager_->CompleteSpillTask(future.get(), released);
        };
        constexpr char point[] = "worker.Spill.SyncError";
        DS_ASSERT_OK(inject::Set(point, "return()"));
        Raii clear([&] { (void)inject::Clear(point); });
        EXPECT_TRUE(spill().IsError());
        EXPECT_FALSE(released);
        EXPECT_FALSE((*entry)->IsSpilled());
        ASSERT_NE((*entry)->GetShmUnit(), nullptr);
        EXPECT_TRUE(std::all_of(value, value + size, [](uint8_t byte) { return byte == 0x6a; }));
        DS_ASSERT_OK(inject::Clear(point));
        DS_ASSERT_OK(spill());
        EXPECT_TRUE(released);
        std::vector<uint8_t> readback(size);
        DS_ASSERT_OK(handler_->Get(key, readback.data(), size, 0));
        EXPECT_TRUE(std::all_of(readback.begin(), readback.end(), [](uint8_t byte) { return byte == 0x6a; }));
    }

    void TestAsyncSpillCompletionNotifiesExactlyOnce()
    {
        auto completionQueue = std::make_shared<WorkerOcEvictionManager::SpillTaskCompletionQueue>();
        auto context = std::make_shared<WorkerOcEvictionManager::AsyncSpillContext>();
        context->objectKey = "completed_spill";
        context->completionQueue = completionQueue;
        context->readyNode.emplace_back(context);
        auto future = context->TakeFuture();

        context->CompleteOnce(K_OK);
        context->CompleteOnce(K_RUNTIME_ERROR);

        std::shared_ptr<WorkerOcEvictionManager::AsyncSpillContext> readyContext;
        bool scanReadyFutures = false;
        ASSERT_TRUE(completionQueue->TakeReady(false, readyContext, scanReadyFutures));
        ASSERT_FALSE(scanReadyFutures);
        ASSERT_NE(readyContext, nullptr);
        ASSERT_EQ(readyContext->objectKey, "completed_spill");
        ASSERT_FALSE(completionQueue->TakeReady(false, readyContext, scanReadyFutures));
        ASSERT_FALSE(scanReadyFutures);
        ASSERT_EQ(readyContext, nullptr);
        ASSERT_EQ(future.get().writeCode, K_OK);
    }

    WorkerOcEvictionManager::SpillTask BuildReadySpillTask(const std::string &objectKey, uint64_t objectSize)
    {
        std::promise<WorkerOcEvictionManager::SpillResult> promise;
        auto future = promise.get_future();
        promise.set_value(WorkerOcEvictionManager::SpillResult{
            .rc = Status::OK(), .elapsed = 1, .location = nullptr, .context = nullptr });
        auto trace = std::make_unique<WorkerOcEvictionManager::EvictionTrace>(objectKey);
        trace->AddObjectKeySize(objectKey, objectSize);
        auto context = std::make_shared<WorkerOcEvictionManager::AsyncSpillContext>();
        context->objectKey = objectKey;
        return WorkerOcEvictionManager::SpillTask{ std::move(future), std::move(trace),
                                                   object_cache::EvictionCandidate{}, std::move(context) };
    }

    void TestBoundedCompletionAllowsSubmission(bool asyncQueue)
    {
        constexpr size_t batchSize = 32;
        constexpr size_t taskCount = 2 * batchSize + 1;
        constexpr uint64_t objectSize = 4096;
        std::unordered_map<std::string, WorkerOcEvictionManager::SpillTask> tasks;
        WorkerOcEvictionManager::EvictionRetryList retry;
        auto queue = asyncQueue ? std::make_shared<WorkerOcEvictionManager::SpillTaskCompletionQueue>() : nullptr;
        for (size_t i = 0; i < taskCount; ++i) {
            auto key = "bounded_completion_" + std::to_string(i);
            tasks.emplace(key, BuildReadySpillTask(key, objectSize));
            if (queue != nullptr) {
                tasks.at(key).context->readyNode.emplace_back(tasks.at(key).context);
                queue->Push(tasks.at(key).context);
            }
        }
        EXPECT_EQ(evictionManager_->ReleaseSpillFutures(tasks, retry, queue,
                                                        WorkerOcEvictionManager::SpillReleaseMode::READY).resolvedSize,
                  batchSize * objectSize);
        EXPECT_EQ(tasks.size(), taskCount - batchSize);
        const auto released = evictionManager_->ReleaseSpillFutures(
            tasks, retry, queue, WorkerOcEvictionManager::SpillReleaseMode::WAIT_ONE).resolvedSize;
        EXPECT_GE(released, objectSize);
        EXPECT_LE(released, batchSize * objectSize);
        const auto remaining = tasks.size();
        EXPECT_EQ(evictionManager_->ReleaseSpillFutures(tasks, retry, queue,
                                                        WorkerOcEvictionManager::SpillReleaseMode::DRAIN).resolvedSize,
                  remaining * objectSize);
        EXPECT_TRUE(tasks.empty());
    }

    void TestDrainReturnsAfterReadyConsumesLastSpillTask()
    {
        constexpr uint64_t objectSize = 4096;
        const std::string objectKey = "ready_then_drain";
        std::unordered_map<std::string, WorkerOcEvictionManager::SpillTask> spillTasks;
        spillTasks.emplace(objectKey, BuildReadySpillTask(objectKey, objectSize));
        WorkerOcEvictionManager::EvictionRetryList evictFailedIds;
        auto completionQueue = std::make_shared<WorkerOcEvictionManager::SpillTaskCompletionQueue>();
        spillTasks.at(objectKey).context->readyNode.emplace_back(spillTasks.at(objectKey).context);
        completionQueue->Push(spillTasks.at(objectKey).context);

        ASSERT_EQ(evictionManager_->ReleaseSpillFutures(spillTasks, evictFailedIds, completionQueue,
                                                        WorkerOcEvictionManager::SpillReleaseMode::READY).resolvedSize,
                  objectSize);
        ASSERT_TRUE(spillTasks.empty());
        ASSERT_EQ(evictionManager_->ReleaseSpillFutures(spillTasks, evictFailedIds, completionQueue,
                                                        WorkerOcEvictionManager::SpillReleaseMode::DRAIN).resolvedSize,
                  0u);
    }

    void TestDrainRecoversReadyFutureAfterCompletionNotificationLoss()
    {
        constexpr uint64_t objectSize = 4096;
        const std::string objectKey = "lost_completion_notification";
        std::unordered_map<std::string, WorkerOcEvictionManager::SpillTask> spillTasks;
        spillTasks.emplace(objectKey, BuildReadySpillTask(objectKey, objectSize));
        WorkerOcEvictionManager::EvictionRetryList evictFailedIds;
        auto completionQueue = std::make_shared<WorkerOcEvictionManager::SpillTaskCompletionQueue>();
        // A missing notification node leaves the ready future discoverable by the drain scan.
        completionQueue->Push(spillTasks.at(objectKey).context);

        ASSERT_EQ(evictionManager_->ReleaseSpillFutures(spillTasks, evictFailedIds, completionQueue,
                                                        WorkerOcEvictionManager::SpillReleaseMode::DRAIN).resolvedSize,
                  objectSize);
        ASSERT_TRUE(spillTasks.empty());
    }

    void TestPrimaryEndLifeReserveDuplicateAndLimit()
    {
        constexpr size_t pendingLimit = 1024;
        std::vector<WorkerOcEvictionManager::PrimaryEndLifeTask> tasks;
        tasks.reserve(pendingLimit);
        for (size_t i = 0; i < pendingLimit; ++i) {
            tasks.emplace_back(WorkerOcEvictionManager::PrimaryEndLifeTask{
                "primary_end_life_pending_" + std::to_string(i), i });
        }
        bool accepted = false;
        DS_ASSERT_OK(evictionManager_->ReservePrimaryEndLifeTask(tasks.front(), accepted));
        ASSERT_TRUE(accepted);
        DS_ASSERT_OK(evictionManager_->ReservePrimaryEndLifeTask(tasks.front(), accepted));
        ASSERT_FALSE(accepted);
        for (size_t i = 1; i < pendingLimit; ++i) {
            DS_ASSERT_OK(evictionManager_->ReservePrimaryEndLifeTask(tasks[i], accepted));
            ASSERT_TRUE(accepted);
        }
        WorkerOcEvictionManager::PrimaryEndLifeTask overflow{ "primary_end_life_overflow", 0 };
        ASSERT_EQ(evictionManager_->ReservePrimaryEndLifeTask(overflow, accepted).GetCode(), K_TRY_AGAIN);
        for (const auto &task : tasks) {
            evictionManager_->ClearPrimaryEndLifePending(task);
        }
    }

    void TestPrimaryEndLifePrepareSkipsWhenAtLowWater()
    {
        const std::string objectKey = "primary_end_life_low_water";
        constexpr uint64_t objectSize = 1024;
        DS_ASSERT_OK(CreateObject(objectKey, objectSize, WriteMode::NONE_L2_CACHE_EVICT));
        WorkerOcEvictionManager::PrimaryEndLifeTask task{ objectKey, 1 };
        std::vector<WorkerOcEvictionManager::PrimaryEndLifeTask> tasks{ task };
        std::vector<WorkerOcEvictionManager::PrimaryEndLifeCandidate> candidates;
        std::vector<WorkerOcEvictionManager::PrimaryEndLifeTask> skippedTasks;
        DS_ASSERT_OK(evictionManager_->PreparePrimaryEndLifeCandidates(tasks, candidates, skippedTasks));
        ASSERT_TRUE(candidates.empty());
        ASSERT_EQ(skippedTasks.size(), size_t(1));
        ASSERT_EQ(skippedTasks.front().objectKey, objectKey);
        DS_ASSERT_OK(DeleteObject(objectKey));
    }

    void TestPrimaryEndLifePrepareUsesForegroundNeedSize()
    {
        const std::string objectKey = "primary_end_life_need_size";
        constexpr uint64_t objectSize = 1024;
        const uint64_t triggerDelta = 1;
        DS_ASSERT_OK(CreateObject(objectKey, objectSize, WriteMode::NONE_L2_CACHE_EVICT));
        auto needSize = evictionManager_->GetLowWaterMark() + triggerDelta;
        WorkerOcEvictionManager::PrimaryEndLifeTask task{ objectKey, 1, needSize };
        std::vector<WorkerOcEvictionManager::PrimaryEndLifeTask> tasks{ task };
        std::vector<WorkerOcEvictionManager::PrimaryEndLifeCandidate> candidates;
        std::vector<WorkerOcEvictionManager::PrimaryEndLifeTask> skippedTasks;

        DS_ASSERT_OK(evictionManager_->PreparePrimaryEndLifeCandidates(tasks, candidates, skippedTasks));

        ASSERT_EQ(candidates.size(), size_t(1));
        ASSERT_TRUE(skippedTasks.empty());
        WorkerOcEvictionManager::UnlockPrimaryEndLifeCandidates(candidates);
        DS_ASSERT_OK(DeleteObject(objectKey));
    }

    void TestDeleteAllCopyMetaResultCollectsPerKeyFailures()
    {
        const std::string okKey = "primary_end_life_batch_ok";
        const std::string failedKey = "primary_end_life_batch_failed";
        const std::string outdatedKey = "primary_end_life_batch_outdated";
        const std::string noMetaKey = "primary_end_life_batch_no_meta";

        master::DeleteAllCopyMetaRspPb rsp;
        rsp.add_failed_object_keys(failedKey);
        rsp.add_outdated_objs(outdatedKey);
        rsp.add_objs_without_meta(noMetaKey);
        rsp.mutable_last_rc()->set_error_code(K_RUNTIME_ERROR);
        rsp.mutable_last_rc()->set_error_msg("partial delete failed");
        std::unordered_set<std::string> failedKeys;
        DS_ASSERT_OK(WorkerOcEvictionManager::CollectPrimaryEndLifeDeleteResult(rsp, failedKeys));
        ASSERT_EQ(failedKeys.count(okKey), size_t(0));
        ASSERT_EQ(failedKeys.count(failedKey), size_t(1));
        ASSERT_EQ(failedKeys.count(outdatedKey), size_t(0));
        ASSERT_EQ(failedKeys.count(noMetaKey), size_t(0));

        master::DeleteAllCopyMetaRspPb fatalRsp;
        fatalRsp.mutable_last_rc()->set_error_code(K_RUNTIME_ERROR);
        fatalRsp.mutable_last_rc()->set_error_msg("unclassified delete failure");
        failedKeys.clear();
        ASSERT_EQ(WorkerOcEvictionManager::CollectPrimaryEndLifeDeleteResult(fatalRsp, failedKeys).GetCode(),
                  K_RUNTIME_ERROR);

        const std::string redirectKey = "primary_end_life_batch_redirect";
        master::DeleteAllCopyMetaRspPb redirectRsp;
        auto *redirectInfo = redirectRsp.add_info();
        redirectInfo->add_change_meta_ids(redirectKey);
        failedKeys.clear();
        DS_ASSERT_OK(WorkerOcEvictionManager::CollectPrimaryEndLifeDeleteResult(redirectRsp, failedKeys));
        ASSERT_EQ(failedKeys.count(redirectKey), size_t(1));
        redirectRsp.mutable_last_rc()->set_error_code(K_RUNTIME_ERROR);
        redirectRsp.mutable_last_rc()->set_error_msg("unclassified local failure");
        failedKeys.clear();
        ASSERT_EQ(WorkerOcEvictionManager::CollectPrimaryEndLifeDeleteResult(redirectRsp, failedKeys).GetCode(),
                  K_RUNTIME_ERROR);

        master::DeleteAllCopyMetaRspPb movingRsp;
        movingRsp.set_meta_is_moving(true);
        failedKeys.clear();
        ASSERT_EQ(WorkerOcEvictionManager::CollectPrimaryEndLifeDeleteResult(movingRsp, failedKeys).GetCode(),
                  K_TRY_AGAIN);
    }

    void TestEvictObjectEndLifeKeepsLocalObjectWhenTaskAlreadyPending()
    {
        const std::string objectKey = "primary_end_life_evict_object_pending";
        constexpr uint64_t objectSize = 1024;
        DS_ASSERT_OK(CreateObject(objectKey, objectSize, WriteMode::NONE_L2_CACHE_EVICT));
        auto needSize = evictionManager_->GetLowWaterMark() + 1;
        WorkerOcEvictionManager::PrimaryEndLifeTask task{ objectKey, 1, needSize };
        bool accepted = false;
        DS_ASSERT_OK(evictionManager_->ReservePrimaryEndLifeTask(task, accepted));
        ASSERT_TRUE(accepted);
        evictionManager_->memEvictionList_.Add(objectKey, Q1);
        std::shared_ptr<SafeObjType> entry;
        DS_ASSERT_OK(objectTable_->Get(objectKey, entry));
        ObjectKV objectKV(objectKey, *entry);

        DS_ASSERT_OK(evictionManager_->EvictObject(objectKV, WorkerOcEvictionManager::Action::END_LIFE, nullptr, needSize));

        ASSERT_TRUE(objectTable_->Contains(objectKey));
        ASSERT_FALSE(evictionManager_->memEvictionList_.Exist(objectKey));
        DS_ASSERT_OK(evictionManager_->ReservePrimaryEndLifeTask(task, accepted));
        ASSERT_FALSE(accepted);
        evictionManager_->ClearPrimaryEndLifePending(task);
        DS_ASSERT_OK(DeleteObject(objectKey));
    }

    void TestPrimaryEndLifeFinishClearsPendingAndReaddsOnlyOnFailure()
    {
        WorkerOcEvictionManager::PrimaryEndLifeTask failedTask{ "primary_end_life_finish_failed", 1 };
        bool accepted = false;
        DS_ASSERT_OK(evictionManager_->ReservePrimaryEndLifeTask(failedTask, accepted));
        ASSERT_TRUE(accepted);
        evictionManager_->FinishPrimaryEndLifeTask(failedTask, true);
        ASSERT_TRUE(evictionManager_->memEvictionList_.Exist(failedTask.objectKey));
        DS_ASSERT_OK(evictionManager_->ReservePrimaryEndLifeTask(failedTask, accepted));
        ASSERT_TRUE(accepted);
        evictionManager_->ClearPrimaryEndLifePending(failedTask);
        (void)evictionManager_->memEvictionList_.Erase(failedTask.objectKey);

        WorkerOcEvictionManager::PrimaryEndLifeTask metaDeletedTask{ "primary_end_life_finish_meta_deleted", 1 };
        DS_ASSERT_OK(evictionManager_->ReservePrimaryEndLifeTask(metaDeletedTask, accepted));
        ASSERT_TRUE(accepted);
        metaDeletedTask.metaDeleted = true;
        evictionManager_->FinishPrimaryEndLifeTask(metaDeletedTask, true);
        WorkerOcEvictionManager::PrimaryEndLifeTask retryTask{ metaDeletedTask.objectKey, metaDeletedTask.version };
        DS_ASSERT_OK(evictionManager_->ReservePrimaryEndLifeTask(retryTask, accepted));
        ASSERT_TRUE(accepted);
        ASSERT_TRUE(retryTask.metaDeleted);
        evictionManager_->FinishPrimaryEndLifeTask(retryTask, false);
        WorkerOcEvictionManager::PrimaryEndLifeTask clearedTask{ metaDeletedTask.objectKey, metaDeletedTask.version };
        DS_ASSERT_OK(evictionManager_->ReservePrimaryEndLifeTask(clearedTask, accepted));
        ASSERT_TRUE(accepted);
        ASSERT_FALSE(clearedTask.metaDeleted);
        evictionManager_->ClearPrimaryEndLifePending(clearedTask);
        (void)evictionManager_->memEvictionList_.Erase(metaDeletedTask.objectKey);

        WorkerOcEvictionManager::PrimaryEndLifeTask successTask{ "primary_end_life_finish_success", 1 };
        DS_ASSERT_OK(evictionManager_->ReservePrimaryEndLifeTask(successTask, accepted));
        ASSERT_TRUE(accepted);
        evictionManager_->FinishPrimaryEndLifeTask(successTask, false);
        ASSERT_FALSE(evictionManager_->memEvictionList_.Exist(successTask.objectKey));
        DS_ASSERT_OK(evictionManager_->ReservePrimaryEndLifeTask(successTask, accepted));
        ASSERT_TRUE(accepted);
        evictionManager_->ClearPrimaryEndLifePending(successTask);
    }

protected:
    std::string GetModeName(WriteMode mode)
    {
        switch (mode) {
            case WriteMode::NONE_L2_CACHE:
                return "none_l2_cache";
            case WriteMode::WRITE_BACK_L2_CACHE:
                return "write_back_l2_cache";
            case WriteMode::WRITE_THROUGH_L2_CACHE:
                return "write_through_l2_cache";
            case WriteMode::NONE_L2_CACHE_EVICT:
                return "none_l2_cache_evict";
            default:
                return "UNKONOWN";
        }
    }

    std::shared_ptr<WorkerOcEvictionManager> evictionManager_;
    HostPort workerAddr_{ "127.0.0.1", 18481 };
    uint64_t maxSize_ = 64 * 1024ul * 1024ul;
    WorkerOcSpill *handler_;

    std::string accessKey_ = "QTWAOYTTINDUT2QVKYUC";
    std::string secretKey_ = "MFyfvK41ba2giqM7**********KGpownRZlmVmHc";
    std::shared_ptr<ObjectGlobalRefTable<ClientKey>> gRefTable_;
};

TEST_F(SpillEvictionTest, DISABLED_TestSpillEvictableObject)
{
    LOG(INFO) << "Test spill evictable objects and not meets K_NO_SPACE error.";
    std::string prefix = "Obj";
    const uint64_t size = 4 * 1024ul * 1024ul;
    std::vector<uint8_t> spillData(size, 0);
    size_t count = 100;

    CreateObjects(prefix, size, count, WriteMode::WRITE_THROUGH_L2_CACHE);

    for (size_t i = 0; i < count; ++i) {
        std::string objKey = prefix + GetModeName(WriteMode::WRITE_THROUGH_L2_CACHE) + std::to_string(i);
        SpillEvictMock(objKey, spillData.data(), spillData.size());
    }
}

TEST_F(SpillEvictionTest, DISABLED_TestSpillEvictableObjectConcurrently)
{
    LOG(INFO) << "Test spill evictable objects concurrently and not meets K_NO_SPACE error.";
    std::string prefix = "Obj";
    const uint64_t size = 4 * 1024ul * 1024ul;
    std::vector<uint8_t> spillData(size, 0);
    size_t count = 20;
    size_t threadNum = 5;

    CreateObjects(prefix, size, count * threadNum, WriteMode::WRITE_THROUGH_L2_CACHE);

    std::vector<std::thread> threads(threadNum);

    for (size_t i = 0; i < threadNum; ++i) {
        threads[i] = std::thread([this, count, i, &prefix, &spillData]() {
            for (size_t k = i * count; k < (i + 1) * count; ++k) {
                std::string objKey = prefix + GetModeName(WriteMode::WRITE_THROUGH_L2_CACHE) + std::to_string(k);
                SpillEvictMock(objKey, spillData.data(), spillData.size(), true);
            }
        });
    }

    for (auto &t : threads) {
        t.join();
    }
}

TEST_F(SpillEvictionTest, DISABLED_TestSpillEvictWriteBackObject)
{
    LOG(INFO) << "Test spill write back objects evict.";
    std::string prefix1 = "Vector";
    const uint64_t size = 4 * 1024ul * 1024ul;
    std::vector<uint8_t> spillData(size, 0);
    size_t count = maxSize_ / size - 1;

    CreateObjects(prefix1, size, count, WriteMode::WRITE_BACK_L2_CACHE);

    for (size_t i = 0; i < count; ++i) {
        std::string objKey = prefix1 + GetModeName(WriteMode::WRITE_BACK_L2_CACHE) + std::to_string(i);
        SpillEvictMock(objKey, spillData.data(), spillData.size());
    }

    // Write back objects has not been written to l2 cache, it can not be evict now, so we now have no space.
    DS_ASSERT_NOT_OK(handler_->Spill("randomrandom", spillData.data(), spillData.size()));

    // Set write back done flags and spill the none l2 cache objects to evict all write back objects.
    for (auto &entry : *objectTable_) {
        entry.second->Get()->stateInfo.SetWriteBackDone(true);
    }

    std::string prefix2 = "Camille";
    CreateObjects(prefix2, size, count, WriteMode::NONE_L2_CACHE);
    for (size_t i = 0; i < count; ++i) {
        std::string objKey = prefix2 + GetModeName(WriteMode::NONE_L2_CACHE) + std::to_string(i);
        SpillEvictMock(objKey, spillData.data(), spillData.size(), true, false);
    }
}

TEST_F(SpillEvictionTest, DISABLED_TestEvictWaterMark)
{
    LOG(INFO) << "Test spill evict water mark.";
    std::string prefix = "Vector";
    const uint64_t size = 4 * 1024ul * 1024ul;
    std::vector<uint8_t> spillData(size, 0);
    size_t count = maxSize_ / size - 1;

    CreateObjects(prefix, size, count, WriteMode::WRITE_THROUGH_L2_CACHE);
    for (size_t i = 0; i < count; ++i) {
        std::string objectKey = prefix + GetModeName(WriteMode::WRITE_THROUGH_L2_CACHE) + std::to_string(i);
        DS_ASSERT_OK(WorkerOcSpill::Instance()->Spill(objectKey, spillData.data(), spillData.size(), true));
    }
    ASSERT_TRUE(WorkerOcSpill::Instance()->IsSpaceExceedHWM());

    std::string newPrefix = "new_added_object";
    CreateObjects(newPrefix, size, 1, WriteMode::NONE_L2_CACHE);
    SpillEvictMock(newPrefix, spillData.data(), spillData.size(), true);

    // Wait for compact process complete.
    const int sleepUs = 10'000;
    usleep(sleepUs);
    ASSERT_FALSE(WorkerOcSpill::Instance()->IsSpaceExceedLWM());
}

TEST_F(SpillEvictionTest, TestEvictionTraceAggregatorClassifiesSuccessAndFailedKeys)
{
    TestEvictionTraceAggregatorClassifiesSuccessAndFailedKeys();
}

TEST_F(SpillEvictionTest, TestEvictionTraceAggregatorTreatsWholeTraceAsFailedWhenNoFailedKeyDetails)
{
    TestEvictionTraceAggregatorTreatsWholeTraceAsFailedWhenNoFailedKeyDetails();
}

TEST_F(SpillEvictionTest, TestEvictionTraceAggregatorFlushesWhenKeyCountExceedsThreshold)
{
    TestEvictionTraceAggregatorFlushesWhenKeyCountExceedsThreshold();
}

TEST_F(SpillEvictionTest, TestEvictionTraceAggregatorCountsRetryableStatusesByObject)
{
    TestEvictionTraceAggregatorCountsRetryableStatusesByObject();
}

TEST_F(SpillEvictionTest, TestEvictionTraceAggregatorRetryableCountsNotFlushedByKeyThreshold)
{
    TestEvictionTraceAggregatorRetryableCountsNotFlushedByKeyThreshold();
}

TEST_F(SpillEvictionTest, RoundOwnsSpillRegistrationAcrossKeyRecreation)
{
    VerifyRoundOwnsSpillRegistration();
}

class AsyncBufferedEvictionTest : public SpillEvictionTest {
public:
    void SetUp() override
    {
        originalIoMode_ = FLAGS_spill_io_mode;
        FLAGS_spill_io_mode = "direct_io_uring";
        SpillEvictionTest::SetUp();
    }

    void TearDown() override
    {
        SpillEvictionTest::TearDown();
        FLAGS_spill_io_mode = originalIoMode_;
    }

private:
    std::string originalIoMode_;
};

TEST_F(AsyncBufferedEvictionTest, BufferedSyncRetainsShmUntilRetry)
{
    VerifyBufferedSyncRetainsShmUntilRetry();
}

TEST_F(AsyncBufferedEvictionTest, ForceEvictionReplacesRejectedShardWriteInSameRound)
{
    constexpr uint64_t mib = 1024 * 1024;
    constexpr uint64_t size = 16 * mib;
    constexpr uint64_t need = 28 * mib;
    ASSERT_GT(handler_->GetAsyncRequestByteCapacity(), 2 * size);
    std::vector<std::shared_ptr<SafeObjType>> entries;
    for (size_t bucket : { 0u, 4u, 1u }) {
        std::string key;
        for (size_t n = 0; n < 1024; ++n) {
            key = "force-shard-" + std::to_string(n);
            if (std::hash<std::string>{}(key) % 8 == bucket) {
                break;
            }
        }
        ASSERT_EQ(std::hash<std::string>{}(key) % 8, bucket);
        DS_ASSERT_OK(CreateObject(key, size - GetMetaSize(size)));
        evictionManager_->Add(key);
        DS_ASSERT_OK(objectTable_->Get(key, entries.emplace_back()));
    }
    const auto before = GetAllocatedSize();
    Raii clear([] {
        (void)inject::Clear("worker.Spill.IoUringWriteError");
        (void)inject::Clear("worker.Spill.Write");
    });
    DS_ASSERT_OK(inject::Set("worker.Spill.IoUringWriteError", "1*sleep(250)"));
    DS_ASSERT_OK(inject::Set("worker.Spill.Write", "1*sleep(250)"));
    evictionManager_->EvictionTaskForTest(need, true);
    ASSERT_GE(before, need);
    EXPECT_LE(GetAllocatedSize(), before - need);
    EXPECT_NE((*entries[0])->IsSpilled(), (*entries[1])->IsSpilled());
    EXPECT_TRUE((*entries[2])->IsSpilled());
    EXPECT_FALSE(handler_->GetAsyncRuntimeSnapshot().HasPendingWork());
}

TEST_F(SpillEvictionTest, TestAsyncSpillCompletionNotifiesExactlyOnce)
{
    TestAsyncSpillCompletionNotifiesExactlyOnce();
}

TEST_F(SpillEvictionTest, AsyncCompletionBatchLeavesCapacityForSubmission)
{
    TestBoundedCompletionAllowsSubmission(true);
}

TEST_F(SpillEvictionTest, SyncCompletionBatchStillDrainsAtRoundEnd)
{
    TestBoundedCompletionAllowsSubmission(false);
}

TEST_F(SpillEvictionTest, SpillReadReservationRejectsConcurrentOvercommitAndReturnsCapacity)
{
    const auto available = allocator->GetMemoryAvailToHighWater();
    ASSERT_GT(available, 0u);
    std::promise<void> release;
    auto released = release.get_future().share();
    std::promise<bool> firstResult;
    std::promise<bool> secondResult;
    auto reserve = [&](std::promise<bool> &result) {
        WorkerOcEvictionManager::SpillReadReservation reservation(*evictionManager_);
        result.set_value(reservation.TryAcquire(available));
        released.wait();
    };
    std::thread first(reserve, std::ref(firstResult));
    std::thread second(reserve, std::ref(secondResult));
    const auto accepted = static_cast<int>(firstResult.get_future().get())
                          + static_cast<int>(secondResult.get_future().get());
    release.set_value();
    first.join();
    second.join();
    EXPECT_EQ(accepted, 1);
    WorkerOcEvictionManager::SpillReadReservation next(*evictionManager_);
    EXPECT_TRUE(next.TryAcquire(available));
}

TEST_F(SpillEvictionTest, SpillReadReservationIncludesResidentMemoryAfterAllocation)
{
    constexpr uint64_t bytes = 512 * 1024;
    const auto before = allocator->GetMemoryAvailToHighWater();
    {
        ShmUnit shm;
        shm.SetHardFreeMemory();
        {
            WorkerOcEvictionManager::SpillReadReservation reservation(*evictionManager_);
            ASSERT_TRUE(reservation.TryAcquire(bytes));
            DS_ASSERT_OK(shm.AllocateMemory(DEFAULT_TENANT_ID, bytes, false));
        }
        EXPECT_LT(allocator->GetMemoryAvailToHighWater(), before);
        WorkerOcEvictionManager::SpillReadReservation next(*evictionManager_);
        EXPECT_FALSE(next.TryAcquire(before));
        EXPECT_TRUE(next.TryAcquire(allocator->GetMemoryAvailToHighWater()));
    }
    WorkerOcEvictionManager::SpillReadReservation afterFree(*evictionManager_);
    EXPECT_TRUE(afterFree.TryAcquire(before));
}

TEST_F(SpillEvictionTest, TestDrainReturnsAfterReadyConsumesLastSpillTask)
{
    TestDrainReturnsAfterReadyConsumesLastSpillTask();
}

TEST_F(SpillEvictionTest, TestDrainRecoversReadyFutureAfterCompletionNotificationLoss)
{
    TestDrainRecoversReadyFutureAfterCompletionNotificationLoss();
}

TEST_F(SpillEvictionTest, TestPrimaryEndLifeReserveDuplicateAndLimit)
{
    TestPrimaryEndLifeReserveDuplicateAndLimit();
}

TEST_F(SpillEvictionTest, TestPrimaryEndLifePrepareSkipsWhenAtLowWater)
{
    TestPrimaryEndLifePrepareSkipsWhenAtLowWater();
}

TEST_F(SpillEvictionTest, TestPrimaryEndLifePrepareUsesForegroundNeedSize)
{
    TestPrimaryEndLifePrepareUsesForegroundNeedSize();
}

TEST_F(SpillEvictionTest, TestDeleteAllCopyMetaResultCollectsPerKeyFailures)
{
    TestDeleteAllCopyMetaResultCollectsPerKeyFailures();
}

TEST_F(SpillEvictionTest, TestEvictObjectEndLifeKeepsLocalObjectWhenTaskAlreadyPending)
{
    TestEvictObjectEndLifeKeepsLocalObjectWhenTaskAlreadyPending();
}

TEST_F(SpillEvictionTest, TestPrimaryEndLifeFinishClearsPendingAndReaddsOnlyOnFailure)
{
    TestPrimaryEndLifeFinishClearsPendingAndReaddsOnlyOnFailure();
}
}  // namespace ut
}  // namespace datasystem
