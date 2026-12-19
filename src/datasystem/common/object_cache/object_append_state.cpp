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

#include "datasystem/common/object_cache/object_append_state.h"

#include <algorithm>
#include <mutex>
#include <new>

#include "datasystem/common/util/raii.h"
#include "datasystem/common/util/status_helper.h"

namespace datasystem {
namespace object_cache {

uint64_t EffectiveAppendTotalBytes(uint64_t requested)
{
    return requested == 0 || requested > MAX_APPEND_BYTES ? MAX_APPEND_BYTES : requested;
}

ObjectAppendWaiter::~ObjectAppendWaiter() = default;

uint64_t ObjectAppendWaiter::Observe()
{
    std::lock_guard<bthread::Mutex> lock(mutex_);
    return change_;
}

void ObjectAppendWaiter::WaitForChange(uint64_t observed, std::chrono::steady_clock::time_point deadline)
{
    std::unique_lock<bthread::Mutex> lock(mutex_);
    while (change_ == observed) {
        const auto remaining = std::chrono::duration_cast<std::chrono::microseconds>(
            deadline - std::chrono::steady_clock::now()).count();
        if (remaining <= 0) {
            return;
        }
        cv_.wait_for(lock, remaining);
    }
}

void ObjectAppendWaiter::Notify()
{
    std::lock_guard<bthread::Mutex> lock(mutex_);
    ++change_;
    cv_.notify_all();
}

ObjectAppendState::ObjectAppendState(std::atomic<uint64_t> &dataSize) : dataSize_(dataSize)
{
}

ObjectAppendState::~ObjectAppendState()
{
    if (auto waiter = waiter_.lock()) {
        waiter->Notify();
    }
    if (handoffWaiter_) {
        handoffWaiter_->Notify();
    }
}

Status ObjectAppendState::Freeze()
{
    RETURN_OK_IF_TRUE(IsFrozen());
    try {
        handoffWaiter_ = std::make_shared<ObjectAppendWaiter>();
    } catch (const std::bad_alloc &) {
        RETURN_STATUS(K_OUT_OF_MEMORY, "Cannot allocate an Append handoff waiter");
    }
    return Status::OK();
}

uint64_t ObjectAppendState::Tail() const
{
    return offset_.load(std::memory_order_relaxed);
}

void ObjectAppendState::SetLimit(uint64_t limit)
{
    maxTotalBytes_ = EffectiveAppendTotalBytes(limit);
}

Status ObjectAppendState::RestoreCompacted(uint64_t size, uint64_t limit)
{
    SetLimit(limit);
    CHECK_FAIL_RETURN_STATUS(size > 0 && size <= maxTotalBytes_, K_OUT_OF_RANGE, "Invalid Append migration size");
    AppendRecordPb record;
    record.set_data_size(size);
    dataSize_.store(0, std::memory_order_relaxed);
    RETURN_IF_NOT_OK(PublishRecord(record));
    offset_.store(size, std::memory_order_relaxed);
    usedBytes_.store(size, std::memory_order_relaxed);
    return Status::OK();
}

Status ObjectAppendState::CheckLimit(uint64_t suffixSize) const
{
    const uint64_t committed = dataSize_.load(std::memory_order_relaxed);
    CHECK_FAIL_RETURN_STATUS(committed <= maxTotalBytes_ && suffixSize <= maxTotalBytes_ - committed,
                             K_OUT_OF_RANGE, "Append total size limit reached");
    return Status::OK();
}

Status ObjectAppendState::Reserve(uint64_t suffixSize, std::chrono::steady_clock::time_point deadline,
                                  uint64_t payloadCapacity, uint64_t &reservedOffset)
{
    if (IsFrozen()) {
        return Status(K_TRY_AGAIN, "Append primary is migrating").WithExtra(APPEND_FROZEN);
    }
    auto used = usedBytes_.load(std::memory_order_relaxed);
    bool quotaAcquired = false;
    do {
        if (used > maxTotalBytes_ || suffixSize > maxTotalBytes_ - used) {
            RETURN_IF_NOT_OK(CheckLimit(suffixSize));
            return Status(K_TRY_AGAIN, "Available Append quota is reserved by in-flight writes")
                .WithExtra(APPEND_QUOTA_BUSY);
        }
        auto observed = used;
        quotaAcquired = usedBytes_.compare_exchange_weak(observed, used + suffixSize, std::memory_order_relaxed);
        used = observed;
    } while (!quotaAcquired);

    bool reserved = false;
    Raii refund([&] {
        if (!reserved) {
            usedBytes_.fetch_sub(suffixSize, std::memory_order_relaxed);
        }
    });
    auto tail = Tail();
    while (std::chrono::steady_clock::now() < deadline) {
        CHECK_FAIL_RETURN_STATUS(tail <= payloadCapacity && suffixSize <= payloadCapacity - tail, K_NO_SPACE,
                                 "Append payload does not fit in the current block");
        auto observed = tail;
        if (offset_.compare_exchange_weak(observed, tail + suffixSize, std::memory_order_relaxed)) {
            // The object read lock excludes expansion and reaping until this interval is installed.
            try {
                decltype(inFlight_)::accessor record;
                inFlight_.emplace(record, tail, AppendReservation{ suffixSize, deadline });
            } catch (const std::bad_alloc &) {
                RETURN_STATUS(K_OUT_OF_MEMORY, "Cannot allocate an Append reservation");
            }
            reservedOffset = tail;
            reserved = true;
            return Status::OK();
        }
        tail = observed;
    }
    RETURN_STATUS(K_RPC_DEADLINE_EXCEEDED, "Append reservation deadline exceeded");
}

Status ObjectAppendState::BeginPublish(const std::shared_ptr<ShmUnit> &currentBlock, const ShmKey &shmId,
                                       uint64_t offset, uint64_t dataSize)
{
    CHECK_FAIL_RETURN_STATUS(currentBlock != nullptr && currentBlock->GetId() == shmId, K_NOT_FOUND,
                             "Append reservation block is not current");
    decltype(inFlight_)::accessor record;
    CHECK_FAIL_RETURN_STATUS(inFlight_.find(record, offset), K_NOT_FOUND,
                             "Append reservation was not found");
    auto &reservation = record->second;
    CHECK_FAIL_RETURN_STATUS(reservation.deadline != PUBLISH_CLAIMED, K_DUPLICATED,
                             "Append reservation is already being published");
    CHECK_FAIL_RETURN_STATUS(std::chrono::steady_clock::now() < reservation.deadline,
                             K_RPC_DEADLINE_EXCEEDED, "Append reservation deadline exceeded");
    CHECK_FAIL_RETURN_STATUS(dataSize == reservation.dataSize, K_INVALID,
                             "Append publish size does not match the reservation");
    reservation.deadline = PUBLISH_CLAIMED;
    return Status::OK();
}

void ObjectAppendState::FinishReservation(uint64_t offset, bool committed, bool directoryMayExist)
{
    decltype(inFlight_)::accessor record;
    if (!inFlight_.find(record, offset)) {
        return;
    }
    if (directoryMayExist) {
        directoryMayExist_.store(true, std::memory_order_relaxed);
    }
    const auto size = record->second.dataSize;
    inFlight_.erase(record);
    if (!committed) {
        usedBytes_.fetch_sub(size, std::memory_order_relaxed);
    }
    if (auto waiter = waiter_.lock()) {
        waiter->Notify();
    }
}

bool ObjectAppendState::DirectoryMayExist() const
{
    return directoryMayExist_.load(std::memory_order_relaxed);
}

bool ObjectAppendState::HasReservations() const
{
    return !inFlight_.empty();
}

bool ObjectAppendState::HasQuotaFor(uint64_t suffixSize) const
{
    const auto used = usedBytes_.load(std::memory_order_relaxed);
    return used <= maxTotalBytes_ && suffixSize <= maxTotalBytes_ - used;
}

std::chrono::steady_clock::time_point ObjectAppendState::RemoveExpiredReservations()
{
    auto nextDeadline = std::chrono::steady_clock::time_point::max();
    if (!HasReservations()) {
        return nextDeadline;
    }
    const auto now = std::chrono::steady_clock::now();
    // WLock excludes all table users. Finish lazy bucket moves before erasing during iteration.
    inFlight_.rehash();
    uint64_t refund = 0;
    for (auto it = inFlight_.begin(); it != inFlight_.end();) {
        const auto offset = it->first;
        const auto reservation = it->second;
        ++it;
        if (reservation.deadline <= now) {
            refund += reservation.dataSize;
            inFlight_.erase(offset);
        } else {
            nextDeadline = std::min(nextDeadline, reservation.deadline);
        }
    }
    if (refund != 0) {
        usedBytes_.fetch_sub(refund, std::memory_order_relaxed);
        if (auto waiter = waiter_.lock()) {
            waiter->Notify();
        }
    }
    return nextDeadline;
}

Status ObjectAppendState::PublishRecord(const AppendRecordPb &record)
{
    bthread::RWLockWrGuard lock(recordsLock_);
    if (!records_.empty() && records_.back().offset() + records_.back().data_size() == record.offset()) {
        records_.back().set_data_size(records_.back().data_size() + record.data_size());
    } else {
        try {
            records_.emplace_back(record);
        } catch (const std::bad_alloc &) {
            RETURN_STATUS(K_OUT_OF_MEMORY, "Cannot allocate an Append record");
        }
    }
    dataSize_.store(dataSize_.load(std::memory_order_relaxed) + record.data_size(), std::memory_order_relaxed);
    return Status::OK();
}

Status ObjectAppendState::ReadSnapshot(std::vector<AppendRecordPb> &records, uint64_t &size) const
{
    bthread::RWLockRdGuard lock(recordsLock_);
    try {
        records = records_;
    } catch (const std::bad_alloc &) {
        RETURN_STATUS(K_OUT_OF_MEMORY, "Cannot allocate Append read snapshot");
    }
    size = dataSize_.load(std::memory_order_relaxed);
    return Status::OK();
}

bool ObjectAppendState::CanEvict()
{
    RemoveExpiredReservations();
    return !IsFrozen() && !HasReservations();
}

std::shared_ptr<ObjectAppendWaiter> ObjectAppendState::GetWaiter()
{
    if (auto waiter = waiter_.lock()) {
        return waiter;
    }
    auto waiter = std::make_shared<ObjectAppendWaiter>();
    waiter_ = waiter;
    return waiter;
}

}  // namespace object_cache
}  // namespace datasystem
