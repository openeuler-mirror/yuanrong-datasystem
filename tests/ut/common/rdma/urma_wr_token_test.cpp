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

#include <chrono>
#include <atomic>
#include <future>
#include <limits>
#include <thread>
#include <type_traits>
#include <vector>

#include <bthread/bthread.h>
#include <gtest/gtest.h>

#include "datasystem/common/rdma/urma_wr_token.h"
#include "datasystem/common/inject/inject_point.h"
#include "datasystem/common/util/raii.h"

namespace datasystem {
namespace {
using Clock = std::chrono::steady_clock;

bool WaitForQueue(WrTokenBucket &bucket, size_t count)
{
    const auto deadline = Clock::now() + std::chrono::seconds(1);
    while (bucket.WaitingCount() != count && Clock::now() < deadline) {
        std::this_thread::yield();
    }
    return bucket.WaitingCount() == count;
}

TEST(UrmaWrTokenTest, CapacityAndMoveOwnership)
{
    static_assert(!std::is_copy_constructible<WrToken>::value);
    WrTokenBucket bucket(2);
    WrToken first;
    uint64_t waited = 999;
    ASSERT_TRUE(bucket.Acquire(2, 0, Clock::now() + std::chrono::seconds(1), first, waited).IsOk());
    EXPECT_EQ(waited, 0u);
    EXPECT_EQ(bucket.Outstanding(), 2u);
    WrToken blocked;
    auto rc = bucket.Acquire(1, 0, Clock::now() + std::chrono::seconds(1), blocked, waited);
    EXPECT_EQ(rc.GetCode(), K_URMA_TRY_AGAIN);
    EXPECT_NE(rc.GetMsg().find("wr_token_wait_timeout"), std::string::npos);
    WrToken moved(std::move(first));
    first.Reset();
    EXPECT_EQ(bucket.Outstanding(), 2u);
    moved.Reset();
    moved.Reset();
    EXPECT_EQ(bucket.Outstanding(), 0u);
    const auto snapshot = bucket.GetSnapshot();
    EXPECT_EQ(snapshot.capacity, 2u);
    EXPECT_EQ(snapshot.outstanding, 0u);
    EXPECT_EQ(snapshot.peak, 2u);
    EXPECT_EQ(snapshot.waiting, 0u);
}

TEST(UrmaWrTokenTest, DeadlineWinsEvenWhenCapacityIsFree)
{
    WrTokenBucket bucket(1);
    WrToken token;
    uint64_t waited = 999;
    EXPECT_EQ(bucket.Acquire(1, 1000, Clock::now(), token, waited).GetCode(), K_RPC_DEADLINE_EXCEEDED);
    EXPECT_EQ(bucket.Outstanding(), 0u);
    EXPECT_EQ(waited, 0u);
}

TEST(UrmaWrTokenTest, WaitBudgetExpiresWithoutLeaking)
{
    WrTokenBucket bucket(1);
    WrToken held;
    WrToken blocked;
    uint64_t waited = 0;
    auto deadline = Clock::now() + std::chrono::seconds(1);
    ASSERT_TRUE(bucket.Acquire(1, 0, deadline, held, waited).IsOk());
    EXPECT_EQ(bucket.Acquire(1, 500, deadline, blocked, waited).GetCode(), K_URMA_TRY_AGAIN);
    EXPECT_GT(waited, 0u);
    EXPECT_EQ(bucket.Outstanding(), 1u);
    held.Reset();
    EXPECT_TRUE(bucket.Acquire(1, 0, deadline, blocked, waited).IsOk());
}

TEST(UrmaWrTokenTest, ReleaseWakesWaitingCaller)
{
    WrTokenBucket bucket(1);
    WrToken held;
    uint64_t waited = 0;
    auto deadline = Clock::now() + std::chrono::seconds(2);
    ASSERT_TRUE(bucket.Acquire(1, 0, deadline, held, waited).IsOk());
    std::promise<void> entered;
    auto ready = entered.get_future();
    auto result = std::async(std::launch::async, [&] {
        WrToken token;
        uint64_t waitUs = 0;
        entered.set_value();
        return bucket.Acquire(1, 1000000, deadline, token, waitUs);
    });
    ready.wait();
    EXPECT_TRUE(WaitForQueue(bucket, 1));
    held.Reset();
    ASSERT_EQ(result.wait_for(std::chrono::seconds(2)), std::future_status::ready);
    EXPECT_TRUE(result.get().IsOk());
    EXPECT_EQ(bucket.Outstanding(), 0u);
}

TEST(UrmaWrTokenTest, OversizedReservationDoesNotConsumeCapacity)
{
    WrTokenBucket bucket(2);
    WrToken token;
    uint64_t waited = 999;
    EXPECT_EQ(bucket.Acquire(3, 1000, Clock::now() + std::chrono::seconds(1), token, waited).GetCode(),
              K_URMA_TRY_AGAIN);
    EXPECT_EQ(bucket.Outstanding(), 0u);
}

TEST(UrmaWrTokenTest, ShutdownRejectsAdmissionAndTokenCanOutliveBucket)
{
    WrToken token;
    uint64_t waited = 0;
    {
        WrTokenBucket bucket(1);
        auto deadline = Clock::now() + std::chrono::seconds(1);
        ASSERT_TRUE(bucket.Acquire(1, 0, deadline, token, waited).IsOk());
        bucket.Close();
        WrToken blocked;
        EXPECT_EQ(bucket.Acquire(1, 0, deadline, blocked, waited).GetCode(), K_URMA_TRY_AGAIN);
    }
    token.Reset();
}

TEST(UrmaWrTokenTest, SplitReservationAndSettleExactRequestIdentity)
{
    WrTokenBucket bucket(3);
    WrToken reservation;
    uint64_t waited = 0;
    const auto now = Clock::now();
    ASSERT_TRUE(bucket.Acquire(3, 0, now + std::chrono::seconds(1), reservation, waited).IsOk());
    WrTokenLedger ledger;
    ASSERT_TRUE(ledger.Track(10, reservation.TakeOne(), now).IsOk());
    ASSERT_TRUE(ledger.Track(11, reservation.TakeOne(), now).IsOk());
    reservation.Reset();
    EXPECT_EQ(bucket.Outstanding(), 2u);
    EXPECT_FALSE(ledger.Complete(9));
    EXPECT_TRUE(ledger.Complete(10));
    EXPECT_FALSE(ledger.Complete(10));
    EXPECT_EQ(bucket.Outstanding(), 1u);
    EXPECT_FALSE(ledger.HasExpired(now, std::chrono::milliseconds(10)));
    EXPECT_TRUE(ledger.HasExpired(now + std::chrono::milliseconds(10), std::chrono::milliseconds(10)));
    EXPECT_EQ(bucket.Outstanding(), 1u);
    ledger.ReleaseAfterQuiescence();
    EXPECT_EQ(bucket.Outstanding(), 0u);
    EXPECT_FALSE(ledger.Complete(11));
}

TEST(UrmaWrTokenTest, FifoPreventsSmallRequestBypassingHead)
{
    WrTokenBucket bucket(2);
    WrToken held;
    uint64_t waited = 0;
    const auto deadline = Clock::now() + std::chrono::seconds(2);
    ASSERT_TRUE(bucket.Acquire(1, 0, deadline, held, waited).IsOk());
    auto head = std::async(std::launch::async, [&] {
        WrToken token;
        uint64_t latency = 0;
        return bucket.Acquire(2, 1000000, deadline, token, latency);
    });
    EXPECT_TRUE(WaitForQueue(bucket, 1));
    WrToken bypass;
    EXPECT_EQ(bucket.Acquire(1, 0, deadline, bypass, waited).GetCode(), K_URMA_TRY_AGAIN);
    EXPECT_EQ(bucket.Outstanding(), 1u);
    held.Reset();
    EXPECT_TRUE(head.get().IsOk());
    EXPECT_EQ(bucket.Outstanding(), 0u);
}

TEST(UrmaWrTokenTest, ShutdownWakesBlockedCallerWithoutReturningHeldCredit)
{
    WrTokenBucket bucket(1);
    WrToken held;
    uint64_t waited = 0;
    const auto deadline = Clock::now() + std::chrono::seconds(2);
    ASSERT_TRUE(bucket.Acquire(1, 0, deadline, held, waited).IsOk());
    auto blocked = std::async(std::launch::async, [&] {
        WrToken token;
        uint64_t latency = 0;
        return bucket.Acquire(1, 1000000, deadline, token, latency);
    });
    EXPECT_TRUE(WaitForQueue(bucket, 1));
    bucket.Close();
    EXPECT_EQ(blocked.get().GetCode(), K_URMA_TRY_AGAIN);
    EXPECT_EQ(bucket.WaitingCount(), 0u);
    EXPECT_EQ(bucket.Outstanding(), 1u);
}

TEST(UrmaWrTokenTest, ApiDeadlineBoundsLongerConfiguredWait)
{
    WrTokenBucket bucket(1);
    WrToken held;
    uint64_t waited = 0;
    ASSERT_TRUE(bucket.Acquire(1, 0, Clock::now() + std::chrono::seconds(1), held, waited).IsOk());
    WrToken blocked;
    EXPECT_EQ(bucket.Acquire(1, 1000000, Clock::now() + std::chrono::milliseconds(1), blocked, waited).GetCode(),
              K_RPC_DEADLINE_EXCEEDED);
    EXPECT_EQ(bucket.WaitingCount(), 0u);
    EXPECT_EQ(bucket.Outstanding(), 1u);
}

TEST(UrmaWrTokenTest, BthreadWaiterCanBeWokenByPthread)
{
    WrTokenBucket bucket(1);
    WrToken held;
    uint64_t waited = 0;
    const auto deadline = Clock::now() + std::chrono::seconds(2);
    ASSERT_TRUE(bucket.Acquire(1, 0, deadline, held, waited).IsOk());
    struct Args {
        WrTokenBucket *bucket;
        Clock::time_point deadline;
        Status result;
    } args{ &bucket, deadline, Status::OK() };
    bthread_t tid;
    ASSERT_EQ(bthread_start_background(
                  &tid, nullptr,
                  [](void *raw) -> void * {
                      auto *arg = static_cast<Args *>(raw);
                      WrToken token;
                      uint64_t latency = 0;
                      arg->result = arg->bucket->Acquire(1, 1000000, arg->deadline, token, latency);
                      return nullptr;
                  },
                  &args),
              0);
    EXPECT_TRUE(WaitForQueue(bucket, 1));
    held.Reset();
    EXPECT_EQ(bthread_join(tid, nullptr), 0);
    EXPECT_TRUE(args.result.IsOk());
    EXPECT_EQ(bucket.Outstanding(), 0u);
}

TEST(UrmaWrTokenTest, ConcurrentAdmissionsConserveCredits)
{
    constexpr uint32_t capacity = 4;
    WrTokenBucket bucket(capacity);
    std::atomic<uint32_t> owners{ 0 };
    std::atomic<uint32_t> violations{ 0 };
    std::atomic<uint32_t> successes{ 0 };
    std::vector<std::future<void>> callers;
    for (size_t i = 0; i < 8; ++i) {
        callers.emplace_back(std::async(std::launch::async, [&] {
            for (size_t attempt = 0; attempt < 1000; ++attempt) {
                WrToken token;
                uint64_t waited = 0;
                auto rc = bucket.Acquire(1, 2000, Clock::now() + std::chrono::seconds(1), token, waited);
                if (rc.IsError()) {
                    continue;
                }
                if (owners.fetch_add(1) >= capacity || bucket.GetSnapshot().peak > capacity) {
                    ++violations;
                }
                ++successes;
                std::this_thread::yield();
                --owners;
            }
        }));
    }
    for (auto &caller : callers) {
        caller.get();
    }
    EXPECT_EQ(violations.load(), 0u);
    EXPECT_GE(successes.load(), 8u);
    EXPECT_EQ(bucket.Outstanding(), 0u);
    EXPECT_EQ(bucket.WaitingCount(), 0u);
}

TEST(UrmaWrTokenTest, ExpiredWaitBudgetRejectsCreditAvailableAtDelayedWake)
{
    WrTokenBucket bucket(1);
    WrToken held;
    uint64_t waited = 0;
    const auto deadline = Clock::now() + std::chrono::seconds(2);
    ASSERT_TRUE(bucket.Acquire(1, 0, deadline, held, waited).IsOk());
    ASSERT_TRUE(inject::Set("WrTokenBucket.AfterWait", "call()").IsOk());
    Raii clear([] { (void)inject::Clear("WrTokenBucket.AfterWait"); });
    auto blocked = std::async(std::launch::async, [&] {
        WrToken token;
        uint64_t latency = 0;
        return bucket.Acquire(1, 1000000, deadline, token, latency);
    });
    EXPECT_TRUE(WaitForQueue(bucket, 1));
    held.Reset();
    EXPECT_EQ(blocked.get().GetCode(), K_URMA_TRY_AGAIN);
    EXPECT_EQ(bucket.Outstanding(), 0u);
}

TEST(UrmaWrTokenTest, UnsignedMaximumWaitIsBoundedWithoutOverflow)
{
    WrTokenBucket bucket(1);
    WrToken held;
    uint64_t waited = 0;
    const auto deadline = Clock::now() + std::chrono::seconds(2);
    ASSERT_TRUE(bucket.Acquire(1, 0, deadline, held, waited).IsOk());
    auto blocked = std::async(std::launch::async, [&] {
        WrToken token;
        uint64_t latency = 0;
        return bucket.Acquire(1, std::numeric_limits<uint64_t>::max(), deadline, token, latency);
    });
    EXPECT_TRUE(WaitForQueue(bucket, 1));
    held.Reset();
    EXPECT_TRUE(blocked.get().IsOk());
    EXPECT_EQ(bucket.Outstanding(), 0u);
}

TEST(UrmaWrTokenTest, ExpiredHeadWakesSmallerSuccessor)
{
    WrTokenBucket bucket(2);
    WrToken held;
    uint64_t waited = 0;
    const auto deadline = Clock::now() + std::chrono::seconds(2);
    ASSERT_TRUE(bucket.Acquire(1, 0, deadline, held, waited).IsOk());
    auto head = std::async(std::launch::async, [&] {
        WrToken token;
        uint64_t latency = 0;
        return bucket.Acquire(2, 20000, deadline, token, latency);
    });
    EXPECT_TRUE(WaitForQueue(bucket, 1));
    auto successor = std::async(std::launch::async, [&] {
        WrToken token;
        uint64_t latency = 0;
        return bucket.Acquire(1, 1000000, deadline, token, latency);
    });
    EXPECT_EQ(head.get().GetCode(), K_URMA_TRY_AGAIN);
    EXPECT_TRUE(successor.get().IsOk());
    EXPECT_EQ(bucket.Outstanding(), 1u);
    EXPECT_EQ(bucket.WaitingCount(), 0u);
}

TEST(UrmaWrTokenTest, LedgerRetainsBufferUntilExactCompletionAndDestroysOutsideLock)
{
    WrTokenBucket bucket(1);
    WrToken token;
    WrTokenLedger ledger;
    uint64_t waited = 0;
    const auto now = Clock::now();
    ASSERT_TRUE(bucket.Acquire(1, 0, now + std::chrono::seconds(1), token, waited).IsOk());
    bool destroyed = false;
    auto owner = std::shared_ptr<void>(new int(1), [&](void *ptr) {
        EXPECT_FALSE(ledger.Complete(999));
        EXPECT_EQ(bucket.Outstanding(), 0u);
        WrToken next;
        uint64_t nextWait = 0;
        EXPECT_TRUE(bucket.Acquire(1, 0, Clock::now() + std::chrono::seconds(1), next, nextWait).IsOk());
        delete static_cast<int *>(ptr);
        destroyed = true;
    });
    std::weak_ptr<void> retained = owner;
    ASSERT_TRUE(ledger.Track(1, std::move(token), now, std::move(owner)).IsOk());
    EXPECT_FALSE(retained.expired());
    EXPECT_FALSE(ledger.Complete(2));
    EXPECT_FALSE(destroyed);
    EXPECT_TRUE(ledger.Complete(1));
    EXPECT_TRUE(destroyed);
    EXPECT_TRUE(retained.expired());
    EXPECT_EQ(bucket.Outstanding(), 0u);
}

TEST(UrmaWrTokenTest, QuiescenceReleasesAllBuffersOutsideLedgerLock)
{
    WrTokenBucket bucket(2);
    WrToken tokens;
    WrTokenLedger ledger;
    uint64_t waited = 0;
    const auto now = Clock::now();
    ASSERT_TRUE(bucket.Acquire(2, 0, now + std::chrono::seconds(1), tokens, waited).IsOk());
    uint32_t destroyed = 0;
    for (uint64_t id = 1; id <= 2; ++id) {
        auto owner = std::shared_ptr<void>(new int(1), [&](void *ptr) {
            EXPECT_FALSE(ledger.Complete(999));
            EXPECT_EQ(bucket.Outstanding(), 0u);
            WrToken next;
            uint64_t nextWait = 0;
            EXPECT_TRUE(bucket.Acquire(2, 0, Clock::now() + std::chrono::seconds(1), next, nextWait).IsOk());
            delete static_cast<int *>(ptr);
            ++destroyed;
        });
        ASSERT_TRUE(ledger.Track(id, tokens.TakeOne(), now, std::move(owner)).IsOk());
    }
    EXPECT_EQ(destroyed, 0u);
    ledger.ReleaseAfterQuiescence();
    EXPECT_EQ(destroyed, 2u);
    EXPECT_EQ(bucket.Outstanding(), 0u);
    EXPECT_FALSE(ledger.Complete(1));
}

TEST(WrTokenBucketTest, ZeroBudgetDoesNotBlockOnBucketMutex)
{
    WrTokenBucket bucket(1);
    ASSERT_TRUE(inject::Set("WrTokenBucket.SnapshotUnderLock", "sleep(500)").IsOk());
    Raii clearInject([] { (void)inject::Clear("WrTokenBucket.SnapshotUnderLock"); });
    std::thread holder([&bucket] { (void)bucket.GetSnapshot(); });
    // Let the holder enter the snapshot critical section before contending on the mutex.
    std::this_thread::sleep_for(std::chrono::milliseconds(50));
    WrToken held;
    uint64_t waited = 0;
    const auto rc = bucket.Acquire(1, 0, Clock::now() + std::chrono::seconds(1), held, waited);
    EXPECT_EQ(rc.GetCode(), K_URMA_TRY_AGAIN);
    EXPECT_EQ(waited, 0u);
    holder.join();
}

TEST(WrTokenBucketTest, PositiveBudgetBoundsLockContention)
{
    WrTokenBucket bucket(1);
    ASSERT_TRUE(inject::Set("WrTokenBucket.SnapshotUnderLock", "sleep(500)").IsOk());
    Raii clearInject([] { (void)inject::Clear("WrTokenBucket.SnapshotUnderLock"); });
    std::thread holder([&bucket] { (void)bucket.GetSnapshot(); });
    std::this_thread::sleep_for(std::chrono::milliseconds(50));
    WrToken held;
    uint64_t waited = 0;
    // The 1ms admission budget expires while the holder occupies the bucket mutex.
    const auto rc = bucket.Acquire(1, 1000, Clock::now() + std::chrono::seconds(30), held, waited);
    EXPECT_EQ(rc.GetCode(), K_URMA_TRY_AGAIN);
    EXPECT_GE(waited, 900u);
    holder.join();
}

TEST(WrTokenBucketTest, ZeroBudgetRejectsFullBucketBeforeWaiterAllocation)
{
    WrTokenBucket bucket(1);
    WrToken held;
    uint64_t waited = 0;
    ASSERT_TRUE(bucket.Acquire(1, 0, Clock::now() + std::chrono::seconds(1), held, waited).IsOk());
    WrToken rejected;
    const auto rc = bucket.Acquire(1, 0, Clock::now() + std::chrono::seconds(1), rejected, waited);
    EXPECT_EQ(rc.GetCode(), K_URMA_TRY_AGAIN);
    EXPECT_EQ(bucket.WaitingCount(), 0u);
    EXPECT_EQ(bucket.Outstanding(), 1u);
}

TEST(WrTokenLedgerTest, RemovalEpochAdvancesOnCompletion)
{
    WrTokenLedger ledger;
    EXPECT_EQ(ledger.RemovalEpoch(), 0u);
    uint64_t epoch = 0;
    EXPECT_FALSE(ledger.HasExpiredSnapshot(Clock::now(), std::chrono::milliseconds(0), epoch));
    EXPECT_EQ(epoch, 0u);
    WrTokenBucket bucket(1);
    WrToken token;
    uint64_t waited = 0;
    ASSERT_TRUE(bucket.Acquire(1, 0, Clock::now() + std::chrono::seconds(1), token, waited).IsOk());
    ASSERT_TRUE(ledger.Track(7, std::move(token), Clock::now()).IsOk());
    EXPECT_TRUE(ledger.HasExpiredSnapshot(Clock::now(), std::chrono::milliseconds(0), epoch));
    const auto decisionEpoch = epoch;
    EXPECT_TRUE(ledger.Complete(7));
    EXPECT_NE(ledger.RemovalEpoch(), decisionEpoch);
}

TEST(WrTokenBucketTest, WaiterAllocationFailureReturnsOutOfMemory)
{
    WrTokenBucket bucket(1);
    WrToken held;
    uint64_t waited = 0;
    ASSERT_TRUE(bucket.Acquire(1, 0, Clock::now() + std::chrono::seconds(1), held, waited).IsOk());
    ASSERT_TRUE(inject::Set("WrTokenBucket.WaiterAllocationFailure", "call()").IsOk());
    WrToken rejected;
    const auto rc = bucket.Acquire(1, 100000, Clock::now() + std::chrono::seconds(1), rejected, waited);
    EXPECT_EQ(rc.GetCode(), K_OUT_OF_MEMORY);
    EXPECT_EQ(bucket.Outstanding(), 1u);
    EXPECT_EQ(bucket.WaitingCount(), 0u);
    ASSERT_TRUE(inject::Clear("WrTokenBucket.WaiterAllocationFailure").IsOk());
}
}  // namespace
}  // namespace datasystem
