/**
 * Copyright (c) Huawei Technologies Co., Ltd. 2026. All rights reserved.
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 */

// Deterministic unit coverage for the provider-post admission state machine. These cases use no
// provider handle: they prove the gate's ordering contract independently of hardware timing.

#include <atomic>
#include <chrono>
#include <condition_variable>
#include <memory>
#include <mutex>
#include <thread>
#include <vector>

#include <gtest/gtest.h>

#define private public
#include "datasystem/common/rdma/urma_resource.h"
#undef private

namespace datasystem {
namespace {

std::shared_ptr<UrmaJetty> MakeJetty()
{
    return std::make_shared<UrmaJetty>(nullptr, nullptr, nullptr);
}

TEST(UrmaJettyGateTest, AcquireFirstDefersFinalizerUntilLastPermitAndArm)
{
    auto jetty = MakeJetty();
    auto permit = jetty->TryAcquirePostPermit();
    ASSERT_TRUE(permit);
    EXPECT_TRUE(jetty->BeginRetire());
    // BeginRetire must not let the last release win before pool detach/retire-record setup.
    EXPECT_FALSE(jetty->IsFinalizerScheduled());
    EXPECT_FALSE(jetty->ArmRetireFinalizer());
    permit = {};
    EXPECT_TRUE(jetty->IsFinalizerScheduled());
    EXPECT_EQ(jetty->ActivePostCalls(), 0u);
}

TEST(UrmaJettyGateTest, CloseFirstRejectsAllNewPermits)
{
    auto jetty = MakeJetty();
    ASSERT_TRUE(jetty->BeginRetire());
    EXPECT_FALSE(jetty->TryAcquirePostPermit());
    EXPECT_TRUE(jetty->ArmRetireFinalizer());
    EXPECT_TRUE(jetty->IsFinalizerScheduled());
}

TEST(UrmaJettyGateTest, LastPermitReleasedBeforeArmIsFinalizedByArm)
{
    auto jetty = MakeJetty();
    auto permit = jetty->TryAcquirePostPermit();
    ASSERT_TRUE(permit);
    ASSERT_TRUE(jetty->BeginRetire());
    permit = {};
    EXPECT_FALSE(jetty->IsFinalizerScheduled());
    EXPECT_TRUE(jetty->ArmRetireFinalizer());
    EXPECT_TRUE(jetty->IsFinalizerScheduled());
}

TEST(UrmaJettyGateTest, ConcurrentPostsAreAdmittedWithoutSerialization)
{
    constexpr size_t kThreads = 8;
    auto jetty = MakeJetty();
    std::atomic<size_t> admitted{ 0 };
    std::mutex barrierMutex;
    std::condition_variable barrierCv;
    size_t ready = 0;
    bool release = false;
    std::vector<std::thread> threads;
    for (size_t i = 0; i < kThreads; ++i) {
        threads.emplace_back([&] {
            auto permit = jetty->TryAcquirePostPermit();
            if (permit) {
                admitted.fetch_add(1);
            }
            std::unique_lock<std::mutex> lock(barrierMutex);
            ++ready;
            barrierCv.notify_all();
            barrierCv.wait(lock, [&release] { return release; });
        });
    }
    bool allReady = false;
    size_t activeWhileHeld = 0;
    {
        std::unique_lock<std::mutex> lock(barrierMutex);
        allReady = barrierCv.wait_for(lock, std::chrono::seconds(2), [&ready] { return ready == kThreads; });
        activeWhileHeld = jetty->ActivePostCalls();
        release = true;
    }
    barrierCv.notify_all();
    for (auto &thread : threads) {
        thread.join();
    }
    ASSERT_TRUE(allReady);
    EXPECT_EQ(admitted.load(), kThreads);
    EXPECT_EQ(activeWhileHeld, kThreads);
    EXPECT_EQ(jetty->ActivePostCalls(), 0u);
}

TEST(UrmaJettyGateTest, ConcurrentFaultSourcesCloseAndScheduleExactlyOnce)
{
    auto jetty = MakeJetty();
    std::atomic<size_t> closeWinners{ 0 };
    std::vector<std::thread> sources;
    for (size_t i = 0; i < 4; ++i) {
        sources.emplace_back([&] {
            if (jetty->BeginRetire()) {
                closeWinners.fetch_add(1);
            }
        });
    }
    for (auto &source : sources) {
        source.join();
    }
    EXPECT_EQ(closeWinners.load(), 1u);
    EXPECT_TRUE(jetty->ArmRetireFinalizer());
    EXPECT_FALSE(jetty->ArmRetireFinalizer());
    EXPECT_TRUE(jetty->IsFinalizerScheduled());
}

TEST(UrmaJettyGateTest, EarlyAndLateFlushAreBothRetained)
{
    auto early = MakeJetty();
    ASSERT_TRUE(early->BeginRetire());
    ASSERT_TRUE(early->ArmRetireFinalizer());
    ASSERT_TRUE(early->BeginModify());
    EXPECT_FALSE(early->ObserveFlushErrDone());
    EXPECT_TRUE(early->CompleteModify());
    EXPECT_TRUE(early->BeginDelete());

    auto late = MakeJetty();
    ASSERT_TRUE(late->BeginRetire());
    ASSERT_TRUE(late->ArmRetireFinalizer());
    ASSERT_TRUE(late->BeginModify());
    EXPECT_FALSE(late->CompleteModify());
    EXPECT_TRUE(late->ObserveFlushErrDone());
    EXPECT_TRUE(late->BeginDelete());
}

TEST(UrmaJettyGateTest, ModifyFailureStaysQuarantinedAndNeverReopens)
{
    auto jetty = MakeJetty();
    ASSERT_TRUE(jetty->BeginRetire());
    ASSERT_TRUE(jetty->ArmRetireFinalizer());
    ASSERT_TRUE(jetty->BeginModify());
    jetty->Quarantine();
    EXPECT_EQ(jetty->GetLifecycleState(), UrmaJetty::LifecycleState::QUARANTINED);
    EXPECT_FALSE(jetty->TryAcquirePostPermit());
    EXPECT_TRUE(jetty->RetryModifyAfterFailure());
    EXPECT_FALSE(jetty->RetryModifyAfterFailure());
    EXPECT_FALSE(jetty->TryAcquirePostPermit());
    EXPECT_TRUE(jetty->BeginModify());
    EXPECT_FALSE(jetty->CompleteModify());
    EXPECT_FALSE(jetty->BeginDelete());
}

TEST(UrmaJettyGateTest, FlushDuringQuarantineSurvivesModifyRetry)
{
    UrmaResource resource;
    auto jetty = MakeJetty();
    ASSERT_TRUE(jetty->BeginRetire());
    ASSERT_TRUE(jetty->ArmRetireFinalizer());
    ASSERT_TRUE(jetty->BeginModify());
    resource.QuarantineJetty(jetty);
    EXPECT_TRUE(resource.HandleFlushErrDone(jetty->GetJettyId()).IsOk());
    EXPECT_FALSE(jetty->BeginDelete());
    EXPECT_TRUE(jetty->RetryModifyAfterFailure());
    EXPECT_TRUE(jetty->BeginModify());
    EXPECT_TRUE(jetty->CompleteModify());
    EXPECT_TRUE(jetty->BeginDelete());
    resource.quarantinedJettys_.clear();
}

TEST(UrmaJettyGateTest, MissingFlushAndQuarantineRetainCreditsAndBuffer)
{
    for (const bool quarantine : { false, true }) {
        auto jetty = MakeJetty();
        WrTokenBucket bucket(1);
        WrToken token;
        uint64_t waited = 0;
        const auto now = std::chrono::steady_clock::now();
        ASSERT_TRUE(bucket.Acquire(1, 0, now + std::chrono::seconds(1), token, waited).IsOk());
        auto owner = std::make_shared<int>(1);
        std::weak_ptr<int> observed = owner;
        ASSERT_TRUE(jetty->TrackWr(1, std::move(token), now, owner).IsOk());
        owner.reset();
        ASSERT_TRUE(jetty->BeginRetire());
        ASSERT_TRUE(jetty->ArmRetireFinalizer());
        ASSERT_TRUE(jetty->BeginModify());
        if (quarantine) {
            jetty->Quarantine();
        } else {
            EXPECT_FALSE(jetty->CompleteModify());
        }
        EXPECT_FALSE(jetty->BeginDelete());
        EXPECT_FALSE(jetty->RetryDeleteAfterFlush());
        EXPECT_FALSE(jetty->TryAcquirePostPermit());
        EXPECT_EQ(bucket.Outstanding(), 1u);
        EXPECT_FALSE(observed.expired());
        EXPECT_TRUE(jetty->CompleteWr(1));
        EXPECT_EQ(bucket.Outstanding(), 0u);
        EXPECT_TRUE(observed.expired());
    }
}

TEST(UrmaJettyGateTest, ClearWithoutLiveJettyKeepsNormalProviderCleanupDisposition)
{
    UrmaResource resource;
    resource.Clear();

    EXPECT_FALSE(resource.IsProviderCleanupDeferred());
}

TEST(UrmaJettyGateTest, ClearWithPendingJettyDefersCompleteProviderDependencyClosure)
{
    static urma_context_t rawContext{};
    static urma_jfce_t rawJfce{};
    static urma_jfc_t rawJfc{};
    static urma_jetty_t rawJetty{};
    rawJetty.jetty_id.id = 1;

    UrmaResource resource;
    resource.context_ = std::make_unique<UrmaContext>(&rawContext);
    resource.jfce_ = std::make_unique<UrmaJfce>(&rawJfce);
    resource.jfc_ = std::make_unique<UrmaJfc>(&rawJfc);
    auto pendingJetty = std::make_shared<UrmaJetty>(&rawJetty, nullptr, &resource);
    resource.pendingDeleteJettys_.emplace(
        rawJetty.jetty_id.id, UrmaResource::PendingDeleteJetty{ pendingJetty, "shutdown-test" });

    resource.Clear();

    EXPECT_TRUE(resource.IsProviderCleanupDeferred());
    EXPECT_EQ(resource.GetContext(), nullptr);
    EXPECT_EQ(resource.GetJfce(), nullptr);
    EXPECT_EQ(resource.GetJfc(), nullptr);
    EXPECT_TRUE(resource.pendingDeleteJettys_.empty());
}

}  // namespace
}  // namespace datasystem
