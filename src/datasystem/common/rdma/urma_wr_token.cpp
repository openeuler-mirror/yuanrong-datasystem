/**
 * Copyright (c) Huawei Technologies Co., Ltd. 2026. All rights reserved.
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

#include "datasystem/common/rdma/urma_wr_token.h"

#include <algorithm>
#include <atomic>
#include <list>
#include <mutex>
#include <new>
#include <utility>
#include <unordered_map>

#include <bthread/bthread.h>
#include <bthread/condition_variable.h>
#include <bthread/mutex.h>

#include "datasystem/common/inject/inject_point.h"

namespace datasystem {
namespace {
using Clock = std::chrono::steady_clock;
struct WrTokenWaiter {
    uint32_t count;
    bthread::ConditionVariable cv;
};
}  // namespace

struct WrToken::State {
    explicit State(uint32_t limit) : capacity(limit)
    {
    }
    bthread::Mutex mutex;
    const uint32_t capacity;
    uint32_t outstanding = 0;
    uint32_t peak = 0;
    std::atomic<bool> closed{ false };
    std::list<WrTokenWaiter *> waiters;

    void NotifyHead()
    {
        if (!waiters.empty() && waiters.front()->count <= capacity - outstanding) {
            waiters.front()->cv.notify_one();
        }
    }

    Status WaitForCapacity(uint32_t count, uint64_t waitUs, Clock::time_point start, Clock::time_point deadline,
                           std::unique_lock<bthread::Mutex> &lock, uint64_t &waitedUs)
    {
        // Measure queue time from entry (the caller already holds the mutex): lock-acquisition wait
        // measured by Acquire must not be double counted here.
        const auto queueStart = Clock::now();
        const auto remainingUs = std::chrono::duration_cast<std::chrono::microseconds>(deadline - start).count();
        const auto boundedWaitUs = std::min(waitUs, static_cast<uint64_t>(remainingUs));
        auto end = start + std::chrono::microseconds(boundedWaitUs);
        WrTokenWaiter waiter{ count, {} };
        std::list<WrTokenWaiter *>::iterator position;
        try {
            INJECT_POINT_NO_RETURN("WrTokenBucket.WaiterAllocationFailure", []() { throw std::bad_alloc(); });
            // The waiter list node allocation is the only throwing step; on failure the bucket stays
            // consistent and the caller receives K_OUT_OF_MEMORY with zero tokens reserved.
            position = waiters.insert(waiters.end(), &waiter);
        } catch (const std::bad_alloc &) {
            return Status(K_OUT_OF_MEMORY, "wr_token waiter allocation failed");
        }
        bool waited = false;
        bool admitted = false;
        while (!closed && Clock::now() < deadline) {
            const auto now = Clock::now();
            if (now >= end || count > capacity) {
                break;
            }
            if (waiters.front() == &waiter && count <= capacity - outstanding) {
                outstanding += count;
                admitted = true;
                break;
            }
            waited = true;
            waiter.cv.wait_for(lock, std::chrono::duration_cast<std::chrono::microseconds>(end - now).count());
            INJECT_POINT_NO_RETURN("WrTokenBucket.AfterWait", [&end] {
                end = Clock::now();
                return Status::OK();
            });
        }
        waiters.erase(position);
        NotifyHead();
        // Add the queue wait to any lock-acquisition wait already measured: zero only when neither
        // the mutex nor the queue actually blocked this request.
        if (waited) {
            waitedUs += std::chrono::duration_cast<std::chrono::microseconds>(Clock::now() - queueStart).count();
        }
        if (admitted) {
            return Status::OK();
        }
        return Status(Clock::now() >= deadline ? K_RPC_DEADLINE_EXCEEDED : K_URMA_TRY_AGAIN,
                      "wr_token_wait_timeout waited_us=" + std::to_string(waitedUs) + " outstanding="
                          + std::to_string(outstanding) + " capacity=" + std::to_string(capacity));
    }
};

WrToken::~WrToken()
{
    Reset();
}

WrToken::WrToken(WrToken &&other) noexcept : state_(std::move(other.state_)), count_(std::exchange(other.count_, 0))
{
}

WrToken &WrToken::operator=(WrToken &&other) noexcept
{
    if (this != &other) {
        Reset();
        state_ = std::move(other.state_);
        count_ = std::exchange(other.count_, 0);
    }
    return *this;
}

void WrToken::Reset()
{
    auto state = std::move(state_);
    const auto count = std::exchange(count_, 0);
    if (state != nullptr && count != 0) {
        std::lock_guard<bthread::Mutex> lock(state->mutex);
        state->outstanding -= count;
        state->NotifyHead();
    }
}

WrToken WrToken::TakeOne()
{
    WrToken token;
    if (count_ != 0) {
        token.state_ = state_;
        token.count_ = 1;
        --count_;
    }
    return token;
}

WrTokenBucket::WrTokenBucket(uint32_t capacity) : state_(std::make_shared<WrToken::State>(capacity))
{
}

WrTokenBucket::~WrTokenBucket()
{
    Close();
}

void WrTokenBucket::Close()
{
    std::lock_guard<bthread::Mutex> lock(state_->mutex);
    state_->closed = true;
    for (auto *waiter : state_->waiters) {
        waiter->cv.notify_one();
    }
}

bool WrTokenBucket::Owns(const WrToken &token, uint32_t count) const
{
    return token.state_ == state_ && token.count_ == count;
}

WrTokenBucket::Snapshot WrTokenBucket::GetSnapshot() const
{
    INJECT_POINT_NO_RETURN("WrTokenBucket.GetSnapshot");
    std::lock_guard<bthread::Mutex> lock(state_->mutex);
    // Runs under the bucket mutex: a sleep action here simulates slow critical sections for
    // admission-budget tests without exposing internal state.
    INJECT_POINT_NO_RETURN("WrTokenBucket.SnapshotUnderLock", [] { return Status::OK(); });
    return { state_->capacity, state_->outstanding, state_->peak, state_->waiters.size() };
}

uint32_t WrTokenBucket::Outstanding() const
{
    std::lock_guard<bthread::Mutex> lock(state_->mutex);
    return state_->outstanding;
}

uint32_t WrTokenBucket::Capacity() const
{
    return state_->capacity;
}

size_t WrTokenBucket::WaitingCount() const
{
    std::lock_guard<bthread::Mutex> lock(state_->mutex);
    return state_->waiters.size();
}

Status WrTokenBucket::Acquire(uint32_t count, uint64_t waitUs, Clock::time_point deadline, WrToken &token,
                              uint64_t &waitedUs)
{
    waitedUs = 0;
    if (token) {
        return Status(K_INVALID, "wr_token output already owns a reservation");
    }
    if (state_->capacity == 0) {
        if (Clock::now() >= deadline) {
            return Status(K_RPC_DEADLINE_EXCEEDED, "wr_token api_deadline");
        }
        return state_->closed.load() ? Status(K_URMA_TRY_AGAIN, "wr_token closed") : Status::OK();
    }
    INJECT_POINT("WrTokenBucket.Acquire");
    auto state = state_;
    const auto start = Clock::now();
    // The lock wait is part of the admission budget: a zero budget never blocks on the bucket mutex, and a
    // positive budget bounds lock acquisition so contention cannot silently exceed waitUs.
    const auto lockDeadline = start + std::chrono::microseconds(waitUs);
    std::unique_lock<bthread::Mutex> lock(state->mutex, std::defer_lock);
    if (waitUs == 0) {
        if (!lock.try_lock()) {
            if (start >= deadline) {
                return Status(K_RPC_DEADLINE_EXCEEDED, "wr_token api_deadline");
            }
            return Status(K_URMA_TRY_AGAIN, "wr_token bucket busy");
        }
    } else {
        for (int attempts = 0; !lock.try_lock(); ++attempts) {
            const auto now = Clock::now();
            if (now >= deadline || now >= lockDeadline) {
                waitedUs = std::chrono::duration_cast<std::chrono::microseconds>(now - start).count();
                return Status(now >= deadline ? K_RPC_DEADLINE_EXCEEDED : K_URMA_TRY_AGAIN,
                              "wr_token bucket busy waited_us=" + std::to_string(waitedUs));
            }
            const auto backoffUs = std::min<uint64_t>(50 * (attempts + 1),
                std::chrono::duration_cast<std::chrono::microseconds>(std::min(deadline, lockDeadline) - now)
                    .count());
            bthread_usleep(static_cast<unsigned int>(backoffUs) + 1);
        }
        waitedUs = std::chrono::duration_cast<std::chrono::microseconds>(Clock::now() - start).count();
    }
    if (start >= deadline) {
        return Status(K_RPC_DEADLINE_EXCEEDED, "wr_token api_deadline");
    }
    if (state->closed) {
        return Status(K_URMA_TRY_AGAIN, "wr_token closed");
    }
    if (state->capacity == 0 || count == 0) {
        return Status::OK();
    }
    if (state->waiters.empty() && count <= state->capacity - state->outstanding && Clock::now() < deadline) {
        state->outstanding += count;
    } else {
        if (waitUs == 0 && count > state->capacity - state->outstanding) {
            // Zero budget and no immediate room: reject before allocating a wait node so this path
            // cannot throw and strand the caller's already-created events.
            return Status(K_URMA_TRY_AGAIN,
                          "wr_token_wait_timeout waited_us=0 outstanding=" + std::to_string(state->outstanding)
                              + " capacity=" + std::to_string(state->capacity));
        }
        const auto status = state->WaitForCapacity(count, waitUs, start, deadline, lock, waitedUs);
        if (status.IsError()) {
            return status;
        }
    }
    state->peak = std::max(state->peak, state->outstanding);
    token.state_ = state;
    token.count_ = count;
    return Status::OK();
}
struct WrTokenLedger::State {
    struct Entry {
        WrToken token;
        Clock::time_point posted;
        std::shared_ptr<void> localBufferOwner;
    };
    mutable bthread::Mutex mutex;
    std::unordered_map<uint64_t, Entry> entries;
    // Bumped on every entry removal. An expiry decision carries the epoch it observed; a diverging
    // epoch means some completion retired the decision's evidence before retirement acted on it.
    uint64_t removalEpoch = 0;
};

WrTokenLedger::WrTokenLedger() : state_(std::make_unique<State>())
{
}

WrTokenLedger::~WrTokenLedger() = default;

Status WrTokenLedger::Track(uint64_t requestId, WrToken token, Clock::time_point now,
                            std::shared_ptr<void> localBufferOwner)
{
    if (!token) {
        return Status::OK();
    }
    std::lock_guard<bthread::Mutex> lock(state_->mutex);
    if (state_->entries.find(requestId) != state_->entries.end()) {
        return Status(K_DUPLICATED, "wr_token duplicate request identity");
    }
    INJECT_POINT_NO_RETURN("WrTokenLedger.TrackAllocationFailure", []() -> Status { throw std::bad_alloc(); });
    // Keep the parameter's reference until after unlock, including insertion rollback on allocation failure.
    state_->entries.emplace(requestId, State::Entry{ std::move(token), now, localBufferOwner });
    return Status::OK();
}

bool WrTokenLedger::Complete(uint64_t requestId)
{
    WrToken token;
    std::shared_ptr<void> localBufferOwner;
    {
        std::lock_guard<bthread::Mutex> lock(state_->mutex);
        auto iter = state_->entries.find(requestId);
        if (iter == state_->entries.end()) {
            return false;
        }
        token = std::move(iter->second.token);
        localBufferOwner = std::move(iter->second.localBufferOwner);
        state_->entries.erase(iter);
        ++state_->removalEpoch;
    }
    token.Reset();
    return true;
}

bool WrTokenLedger::HasExpired(Clock::time_point now, std::chrono::milliseconds timeout) const
{
    uint64_t epoch = 0;
    return HasExpiredSnapshot(now, timeout, epoch);
}

bool WrTokenLedger::HasExpiredSnapshot(Clock::time_point now, std::chrono::milliseconds timeout,
                                       uint64_t &observedEpoch) const
{
    std::lock_guard<bthread::Mutex> lock(state_->mutex);
    observedEpoch = state_->removalEpoch;
    return std::any_of(state_->entries.begin(), state_->entries.end(),
                       [now, timeout](const auto &entry) { return now - entry.second.posted >= timeout; });
}

uint64_t WrTokenLedger::RemovalEpoch() const
{
    std::lock_guard<bthread::Mutex> lock(state_->mutex);
    return state_->removalEpoch;
}

void WrTokenLedger::ReleaseAfterQuiescence()
{
    decltype(state_->entries) entries;
    {
        std::lock_guard<bthread::Mutex> lock(state_->mutex);
        entries.swap(state_->entries);
    }
    for (auto &entry : entries) {
        entry.second.token.Reset();
    }
}
}  // namespace datasystem
