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
 * Description: Tests for MigrateDataRateController peek-only rate lookup.
 */
#include <atomic>
#include <chrono>
#include <cstdint>
#include <future>
#include <memory>
#include <string>
#include <thread>
#include <vector>

#include <gtest/gtest.h>

#include "ut/common.h"
#include "datasystem/common/eventloop/timer_queue.h"
#include "datasystem/worker/object_cache/limiter/data_limiter.h"

using namespace datasystem::object_cache;
using namespace ::testing;

namespace datasystem {
namespace ut {

class MigrateDataRateControllerTest : public CommonTest {};

// Issue 1372 regression: probe requests (empty worker_addr) must report the
// node's current available bandwidth, not a rate smoothed with the per-worker send history or the
// max/2 cold-start. The old 0.75x answer failed the source's steady-state scale-down admission
// before any bytes were sent, so the rate table never warmed and scale-in deadlocked.
TEST_F(MigrateDataRateControllerTest, TestPeekAvailableRateReturnsCurrentAvailability)
{
    constexpr uint64_t maxBandwidth = 1000;
    auto controller = std::make_shared<MigrateDataRateController>(maxBandwidth);

    ASSERT_EQ(controller->PeekAvailableRate(), maxBandwidth);
    ASSERT_EQ(controller->PeekAvailableRate(), maxBandwidth);

    // Peek must not insert or refresh any rate record: the first real CalculateNewRate for a
    // worker still cold-starts from maxBandwidth / 2.
    ASSERT_TRUE(TimerQueue::GetInstance()->Initialize());
    uint64_t coldStart = MigrateDataRateController::CalculateSmoothedRate(maxBandwidth / 2, maxBandwidth);
    ASSERT_EQ(controller->CalculateNewRate("workerB"), coldStart);

    // A stale low per-worker record must not leak into the probe answer while the window is idle.
    ASSERT_EQ(controller->PeekAvailableRate(), maxBandwidth);

    controller->SlidingWindowUpdateRate(maxBandwidth);
    ASSERT_EQ(controller->PeekAvailableRate(), 0u);
}

// Regression for the rate=20 migration failure: the sliding window only pruned entries inside
// SlidingWindowUpdateRate (write path). After 5afc55ff added the `bytes_send > 0` guard, probe
// requests (bytes_send==0) skipped the write, so stale entries never expired and the remote
// stayed "busy" indefinitely. This test verifies GetAvailableBandwidth prunes on read so the
// window drains within 1 second even without new writes.
TEST_F(MigrateDataRateControllerTest, TestSlidingWindowPrunesOnReadAfterExpiry)
{
    constexpr uint64_t maxBandwidth = 1000;
    MigrateDataRateLimiter limiter(maxBandwidth);

    // Saturate the window: push one entry equal to maxBandwidth.
    limiter.SlidingWindowUpdateRate(maxBandwidth);
    ASSERT_EQ(limiter.GetAvailableBandwidth(), 0u);

    // After the 1-second window expires, a read must prune the stale entry.
    std::this_thread::sleep_for(std::chrono::milliseconds(1100));
    ASSERT_EQ(limiter.GetAvailableBandwidth(), maxBandwidth);
}

// Same regression at the controller level: PeekAvailableRate must report full availability after
// the sliding window expires, so SelfHealBusyRate probes can recover once the remote drains.
TEST_F(MigrateDataRateControllerTest, TestPeekAvailableRateRecoversAfterWindowExpires)
{
    constexpr uint64_t maxBandwidth = 1000;
    auto controller = std::make_shared<MigrateDataRateController>(maxBandwidth);

    controller->SlidingWindowUpdateRate(maxBandwidth);
    ASSERT_EQ(controller->PeekAvailableRate(), 0u);

    std::this_thread::sleep_for(std::chrono::milliseconds(1100));
    ASSERT_EQ(controller->PeekAvailableRate(), maxBandwidth);
}

// Verifies the PruneExpiredLocked while-loop pops only entries older than 1 second and keeps
// fresh ones, so currentBandwidth is decremented by exactly the popped bytes. This covers the
// multi-entry path that the single-entry tests above do not exercise.
TEST_F(MigrateDataRateControllerTest, TestSlidingWindowPrunesOnlyExpiredEntries)
{
    constexpr uint64_t maxBandwidth = 1000;
    constexpr uint64_t firstBytes = 400;
    constexpr uint64_t secondBytes = 300;
    MigrateDataRateLimiter limiter(maxBandwidth);

    // Entry 1 at t=0.
    limiter.SlidingWindowUpdateRate(firstBytes);
    // Entry 2 at t~800ms: entry 1 still within 1s, not pruned on write. Both in window.
    std::this_thread::sleep_for(std::chrono::milliseconds(800));
    limiter.SlidingWindowUpdateRate(secondBytes);
    ASSERT_EQ(limiter.GetAvailableBandwidth(), maxBandwidth - firstBytes - secondBytes);

    // Sleep ~500ms more: entry 1 age ~1300ms (expired), entry 2 age ~500ms (fresh).
    std::this_thread::sleep_for(std::chrono::milliseconds(500));
    // Read prunes only entry 1; entry 2 stays. available = max - secondBytes.
    ASSERT_EQ(limiter.GetAvailableBandwidth(), maxBandwidth - secondBytes);
}

TEST_F(MigrateDataRateControllerTest, TestConcurrentPerWorkerRateAccess)
{
    constexpr uint64_t maxBandwidth = 1'000'000;
    constexpr size_t workerCount = 16;
    constexpr size_t iterations = 1'000;
    ASSERT_TRUE(TimerQueue::GetInstance()->Initialize());
    auto controller = std::make_shared<MigrateDataRateController>(maxBandwidth);
    std::atomic<bool> start{ false };
    std::vector<std::future<void>> workers;
    workers.reserve(workerCount);

    for (size_t worker = 0; worker < workerCount; ++worker) {
        workers.emplace_back(std::async(std::launch::async, [&, worker]() {
            while (!start.load(std::memory_order_acquire)) {
                std::this_thread::yield();
            }
            const std::string address = "worker-" + std::to_string(worker);
            EXPECT_GT(controller->CalculateNewRate(address), 0u);
            for (size_t i = 0; i < iterations; ++i) {
                EXPECT_GT(controller->PeekAvailableRate(), 0u);
            }
        }));
    }
    start.store(true, std::memory_order_release);
    for (auto &worker : workers) {
        ASSERT_EQ(worker.wait_for(std::chrono::seconds(2)), std::future_status::ready);
        worker.get();
    }
}

}  // namespace ut
}  // namespace datasystem
