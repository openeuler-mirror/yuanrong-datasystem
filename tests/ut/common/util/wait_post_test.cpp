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
 * Description: Unit tests for WaitPost.
 */

#include "datasystem/common/util/wait_post.h"

#include <atomic>
#include <chrono>
#include <cstddef>
#include <cstdint>
#include <functional>
#include <limits>
#include <thread>
#include <vector>

#include <gtest/gtest.h>

#include "ut/bthread_test_helper.h"
#include "ut/common.h"

namespace datasystem {
namespace ut {
namespace {
constexpr uint64_t SHORT_TIMEOUT_MS = 50;
constexpr uint64_t LONG_TIMEOUT_MS = 60000;
constexpr auto SET_DELAY = std::chrono::milliseconds(20);
constexpr auto JOIN_TIMEOUT = std::chrono::seconds(5);
constexpr auto POLL_INTERVAL = std::chrono::milliseconds(1);
constexpr size_t PTHREAD_WAITER_COUNT = 8;

// Gives a waiter thread JOIN_TIMEOUT. On timeout, calls Set() once more so the waiter can still exit before it
// is joined: a failed case has to report, not hang the ds_ut binary, which has no per-case timeout.
bool WaitUntilDone(const std::function<bool()> &done, WaitPost &waitPost)
{
    const auto deadline = std::chrono::steady_clock::now() + JOIN_TIMEOUT;
    while (!done() && std::chrono::steady_clock::now() < deadline) {
        std::this_thread::sleep_for(POLL_INTERVAL);
    }
    const bool finished = done();
    if (!finished) {
        waitPost.Set();
    }
    return finished;
}
}  // namespace

TEST(WaitPostTest, WaitForReturnsFalseOnlyAfterTheSteadyBudgetElapses)
{
    WaitPost waitPost;
    const auto start = std::chrono::steady_clock::now();
    const bool signaled = waitPost.WaitFor(SHORT_TIMEOUT_MS);
    const auto elapsed = std::chrono::steady_clock::now() - start;
    EXPECT_FALSE(signaled);
    EXPECT_GE(elapsed, std::chrono::milliseconds(SHORT_TIMEOUT_MS));
    EXPECT_LT(elapsed, JOIN_TIMEOUT);
    EXPECT_FALSE(waitPost.WaitForAndClear(0));
}

TEST(WaitPostTest, WaitForDoesNotConsumeTheEvent)
{
    WaitPost waitPost;
    waitPost.Set();
    EXPECT_TRUE(waitPost.WaitFor(0));
    EXPECT_TRUE(waitPost.WaitFor(SHORT_TIMEOUT_MS));
    EXPECT_TRUE(waitPost.WaitFor(0));
}

TEST(WaitPostTest, WaitForAndClearConsumesTheEvent)
{
    WaitPost waitPost;
    waitPost.Set();
    EXPECT_TRUE(waitPost.WaitForAndClear(0));
    EXPECT_FALSE(waitPost.WaitFor(0));
}

TEST(WaitPostTest, HugeTimeoutDoesNotOverflowIntoAnImmediateTimeout)
{
    WaitPost waitPost;
    std::thread setter([&waitPost]() {
        std::this_thread::sleep_for(SET_DELAY);
        waitPost.Set();
    });
    bool signaled = false;
    std::atomic<bool> finished{ false };
    std::thread waiter([&waitPost, &signaled, &finished]() {
        signaled = waitPost.WaitFor(std::numeric_limits<uint64_t>::max());
        finished = true;
    });
    EXPECT_TRUE(WaitUntilDone([&finished]() { return finished.load(); }, waitPost));
    waiter.join();
    setter.join();
    EXPECT_TRUE(signaled);
}

TEST(WaitPostTest, SetReleasesAllPthreadWaiters)
{
    WaitPost waitPost;
    std::atomic<size_t> released{ 0 };
    std::vector<std::thread> waiters;
    for (size_t index = 0; index < PTHREAD_WAITER_COUNT; ++index) {
        waiters.emplace_back([&waitPost, &released]() {
            waitPost.Wait();
            released.fetch_add(1);
        });
    }
    std::this_thread::sleep_for(SET_DELAY);
    waitPost.Set();
    const bool allReleased =
        WaitUntilDone([&released]() { return released.load() == PTHREAD_WAITER_COUNT; }, waitPost);
    for (auto &waiter : waiters) {
        waiter.join();
    }
    EXPECT_TRUE(allReleased);
    EXPECT_EQ(PTHREAD_WAITER_COUNT, released.load());
}

TEST(WaitPostTest, StatusReachesWaiters)
{
    WaitPost waitPost;
    const Status expected(StatusCode::K_RUNTIME_ERROR, "injected");
    std::thread setter([&waitPost, &expected]() {
        std::this_thread::sleep_for(SET_DELAY);
        waitPost.SetWithStatus(expected);
    });
    Status actual;
    std::atomic<bool> finished{ false };
    std::thread waiter([&waitPost, &actual, &finished]() {
        actual = waitPost.WaitAndGetStatus();
        finished = true;
    });
    EXPECT_TRUE(WaitUntilDone([&finished]() { return finished.load(); }, waitPost));
    waiter.join();
    setter.join();
    EXPECT_EQ(actual.GetCode(), expected.GetCode());
}

TEST(WaitPostTest, BthreadWaitersKeepTheWorkerPoolRunnable)
{
    WaitPost waitPost;
    ExpectBthreadProgressWhileBlocked([&waitPost](size_t) { waitPost.Wait(); },
                                      [&waitPost]() { waitPost.Set(); });
}

TEST(WaitPostTest, BthreadTimedWaitersKeepTheWorkerPoolRunnable)
{
    WaitPost waitPost;
    ExpectBthreadProgressWhileBlocked([&waitPost](size_t) { (void)waitPost.WaitFor(LONG_TIMEOUT_MS); },
                                      [&waitPost]() { waitPost.Set(); });
}
}  // namespace ut
}  // namespace datasystem
