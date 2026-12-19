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

#ifndef DATASYSTEM_COMMON_OBJECT_CACHE_OBJECT_APPEND_STATE_H
#define DATASYSTEM_COMMON_OBJECT_CACHE_OBJECT_APPEND_STATE_H

#include <algorithm>
#include <atomic>
#include <chrono>
#include <cstdint>
#include <memory>
#include <utility>
#include <vector>

#include <bthread/condition_variable.h>
#include <bthread/mutex.h>
#include <bthread/rwlock.h>
#include <tbb/concurrent_hash_map.h>

#include "datasystem/common/shared_memory/shm_unit.h"
#include "datasystem/common/string_intern/string_ref.h"
#include "datasystem/common/util/timer.h"
#include "datasystem/protos/object_posix.pb.h"
#include "datasystem/utils/status.h"

namespace datasystem {
namespace object_cache {

// The service-wide logical bound used when an object has no smaller explicit limit.
inline constexpr uint64_t MAX_APPEND_BYTES = 500ULL * 1024 * 1024;
uint64_t EffectiveAppendTotalBytes(uint64_t requested);

// Directory recovery adds whole seconds to the original version. Round up only the elapsed part.
inline uint32_t AppendRecoveryTtl(uint64_t versionUs, uint32_t ttlSecond)
{
    if (ttlSecond == 0) {
        return 0;
    }
    const auto nowUs = static_cast<uint64_t>(GetSystemClockTimeStampUs());
    const auto elapsed = std::chrono::microseconds(nowUs > versionUs ? nowUs - versionUs : 0);
    const uint64_t seconds = std::chrono::ceil<std::chrono::seconds>(elapsed).count();
    return static_cast<uint32_t>(std::min<uint64_t>(seconds + ttlSecond, UINT32_MAX));
}

inline constexpr char APPEND_QUOTA_BUSY[] = "append_quota_busy";
inline constexpr char APPEND_FROZEN[] = "append_frozen";

// Observe under the entry lock and wait outside it for reservation or handoff progress.
class ObjectAppendWaiter {
public:
    ~ObjectAppendWaiter();

    // Capture the sequence while holding the entry lock before dropping it to wait.
    uint64_t Observe();
    // Wait for a notification or the caller's deadline.
    void WaitForChange(uint64_t observed, std::chrono::steady_clock::time_point deadline);
    // Announce a reservation removal or an erased entry.
    void Notify();

private:
    bthread::Mutex mutex_;
    bthread::ConditionVariable cv_;
    uint64_t change_ = 0;
};

// Each method requires the owning object's RLock or WLock. Reaping requires WLock.
class ObjectAppendState {
public:
    // The owning object's length outlives this state.
    explicit ObjectAppendState(std::atomic<uint64_t> &dataSize);
    ~ObjectAppendState();

    // Physical payload tail, including gaps left by reservations that did not publish.
    uint64_t Tail() const;
    // Bind the clamped limit before publishing the entry.
    void SetLimit(uint64_t limit);

    uint64_t Limit() const
    {
        return maxTotalBytes_;
    }

    // The entry write lock serializes freezing with reservation and capacity growth.
    Status Freeze();

    bool IsFrozen() const
    {
        return handoffWaiter_ != nullptr;
    }

    std::shared_ptr<ObjectAppendWaiter> GetHandoffWaiter() const
    {
        return handoffWaiter_;
    }

    Status RestoreCompacted(uint64_t size, uint64_t limit);

    // K_OUT_OF_RANGE once the published length plus the suffix exceeds the bound limit.
    Status CheckLimit(uint64_t suffixSize) const;
    // Reserve [tail, tail + suffixSize) until the deadline on a block whose payload holds payloadCapacity bytes.
    // K_TRY_AGAIN with APPEND_QUOTA_BUSY while in-flight reservations hold the remaining quota, K_NO_SPACE when the
    // block must grow.
    Status Reserve(uint64_t suffixSize, std::chrono::steady_clock::time_point deadline, uint64_t payloadCapacity,
                   uint64_t &reservedOffset);
    // Whether the quota occupied by published data and in-flight reservations leaves room for a suffix.
    bool HasQuotaFor(uint64_t suffixSize) const;
    // Claim a live reservation of dataSize bytes at offset, provided the entry still holds the reserving block.
    Status BeginPublish(const std::shared_ptr<ShmUnit> &currentBlock, const ShmKey &shmId, uint64_t offset,
                        uint64_t dataSize);
    // Retire a reservation. A published one keeps its quota, any other one refunds it.
    void FinishReservation(uint64_t offset, bool committed = false, bool directoryMayExist = false);
    // Whether Master may have registered this object before its first local publication.
    bool DirectoryMayExist() const;
    // Whether any client upload or claimed Publish still pins the block.
    bool HasReservations() const;
    // Reap expired unclaimed reservations and return the earliest remaining deadline, or time_point::max().
    std::chrono::steady_clock::time_point RemoveExpiredReservations();

    // Append the record, or extend the last one when physically adjacent, and advance the published length.
    Status PublishRecord(const AppendRecordPb &record);
    // Capture the published layout and length under the same lock.
    Status ReadSnapshot(std::vector<AppendRecordPb> &records, uint64_t &size) const;
    // Check an eviction candidate under WLock, reaping only expired and unclaimed reservations.
    bool CanEvict();

    // Register a slow-path waiter while holding WLock; normal publications incur no waiter lock.
    std::shared_ptr<ObjectAppendWaiter> GetWaiter();

private:
    struct AppendReservation {
        uint64_t dataSize;
        std::chrono::steady_clock::time_point deadline;
    };
    // A claimed Publish outlives the finite client reservation deadline until Worker commit finishes.
    static constexpr auto PUBLISH_CLAIMED = std::chrono::steady_clock::time_point::max();
    tbb::concurrent_hash_map<uint64_t, AppendReservation> inFlight_;
    // Set before retiring the reservation so the reaper preserves a potentially registered primary.
    std::atomic<bool> directoryMayExist_{ false };
    std::weak_ptr<ObjectAppendWaiter> waiter_;
    std::atomic<uint64_t> offset_{ 0 };
    std::atomic<uint64_t> usedBytes_{ 0 };
    std::atomic<uint64_t> &dataSize_;
    mutable bthread::RWLock recordsLock_;
    std::vector<AppendRecordPb> records_;
    uint64_t maxTotalBytes_ = MAX_APPEND_BYTES;
    // Created once under WLock. Only destruction of the frozen state wakes handoff waiters.
    std::shared_ptr<ObjectAppendWaiter> handoffWaiter_;
};

}  // namespace object_cache
}  // namespace datasystem
#endif  // DATASYSTEM_COMMON_OBJECT_CACHE_OBJECT_APPEND_STATE_H
