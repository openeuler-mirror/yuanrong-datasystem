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
 * Description: Simple event semaphore to synchronize threads.
 */

#include "datasystem/common/util/wait_post.h"

#include <algorithm>
#include <chrono>
#include <cstdint>

namespace datasystem {
namespace {
// bthread timed waits use wall-clock deadlines, so the budget is kept on steady_clock and re-checked
// after every wake. Each slice deadline is taken at slice start: a backward wall-clock step can
// stretch the in-flight slice, but never the rest of the budget.
constexpr int64_t US_PER_MS = 1000;
constexpr int64_t MAX_WAIT_SLICE_US = 100 * US_PER_MS;

}  // namespace

bool WaitPost::TimedWait(std::unique_lock<bthread::Mutex> &lock, uint64_t timeoutMs)
{
    // Clamp to the steady clock range: an overflowed (past) deadline would turn a very long wait
    // into an immediate timeout.
    const auto now = std::chrono::steady_clock::now();
    const auto roomMs = std::chrono::duration_cast<std::chrono::milliseconds>(
                            std::chrono::steady_clock::time_point::max() - now)
                            .count();
    const auto clampedMs = std::min(timeoutMs, static_cast<uint64_t>(roomMs));
    const auto deadline = now + std::chrono::milliseconds(clampedMs);
    while (val_ == 0) {
        const auto remaining = deadline - std::chrono::steady_clock::now();
        if (remaining <= std::chrono::steady_clock::duration::zero()) {
            return false;
        }
        const auto remainingUs = std::chrono::duration_cast<std::chrono::microseconds>(remaining).count();
        const auto sliceUs = std::max<int64_t>(1, std::min<int64_t>(remainingUs, MAX_WAIT_SLICE_US));
        (void)cv_.wait_for(lock, static_cast<long>(sliceUs));
    }
    return true;
}

WaitPost::WaitPost() : val_(0)
{
}

void WaitPost::Wait()
{
    std::unique_lock<bthread::Mutex> lock(mux_);
    while (val_ == 0) {
        cv_.wait(lock);
    }
}

void WaitPost::WaitAndClear()
{
    std::unique_lock<bthread::Mutex> lock(mux_);
    while (val_ == 0) {
        cv_.wait(lock);
    }
    val_ = 0;
}

bool WaitPost::WaitFor(uint64_t timeoutMs)
{
    std::unique_lock<bthread::Mutex> lock(mux_);
    return TimedWait(lock, timeoutMs);
}

bool WaitPost::WaitForAndClear(uint64_t timeoutMs)
{
    std::unique_lock<bthread::Mutex> lock(mux_);
    const bool ret = TimedWait(lock, timeoutMs);
    if (val_ != 0) {
        val_ = 0;
    }
    return ret;
}

void WaitPost::Set()
{
    std::unique_lock<bthread::Mutex> lock(mux_);
    val_ = 1;
    status_ = Status::OK();
    cv_.notify_all();
}

void WaitPost::Clear()
{
    std::unique_lock<bthread::Mutex> lock(mux_);
    val_ = 0;
    status_ = Status::OK();
}

void Barrier::Wait()
{
    std::unique_lock<std::mutex> lock(mux_);
    auto gen = generation_;
    ++currCount_;
    if (currCount_ == expectCount_) {
        ++generation_;
        currCount_ = 0;
        cv_.notify_all();
        return;
    }

    cv_.wait(lock, [this, gen] { return gen != generation_; });
}

void WaitPost::SetWithStatus(const Status &status)
{
    std::unique_lock<bthread::Mutex> lock(mux_);
    val_ = 1;
    status_ = status;
    cv_.notify_all();
}

Status WaitPost::WaitAndGetStatus()
{
    std::unique_lock<bthread::Mutex> lock(mux_);
    while (val_ == 0) {
        cv_.wait(lock);
    }
    return status_;
}
}  // namespace datasystem
