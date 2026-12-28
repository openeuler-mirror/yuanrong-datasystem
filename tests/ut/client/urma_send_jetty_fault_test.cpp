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

// This is deliberately a URMA-backed fault test. It invokes production CQE, async-event, timeout, and pool-exhaustion
// handlers with real local Jetties; keep SendJettyPool's pure state-machine cases in urma_send_lane_test.cpp.

#include <atomic>
#include <chrono>
#include <cstdlib>
#include <functional>
#include <memory>
#include <mutex>
#include <optional>
#include <string>
#include <thread>
#include <unordered_map>
#include <unordered_set>

#include <bthread/bthread.h>
#include <gtest/gtest.h>
#include <unistd.h>

#ifdef USE_URMA
#define private public
#define protected public
#include "datasystem/common/rdma/urma_manager.h"
#undef protected
#undef private
#include "datasystem/common/inject/inject_point.h"
#include "datasystem/common/flags/common_flags.h"
#include "datasystem/common/metrics/kv_metrics.h"
#include "datasystem/common/log/latency_phase.h"
#include "datasystem/common/util/raii.h"
#include "datasystem/common/rpc/api_deadline.h"

DS_DECLARE_bool(enable_urma);
DS_DECLARE_bool(enable_perf_trace_log);
DS_DECLARE_string(log_dir);
DS_DECLARE_uint32(urma_send_jetty_lane_pool_size);

namespace datasystem {
namespace {
constexpr auto kWaitTimeout = std::chrono::seconds(10);
constexpr auto kBthreadEventWaitTimeout = std::chrono::seconds(1);
constexpr auto kEventCompletionTimeout = std::chrono::milliseconds(20);
constexpr int kRecoverableCqeStatus = 9;  // Kept in sync with GetUrmaErrorHandlePolicy().
constexpr int kNonRecoverableCqeStatus = 5;
constexpr uint32_t kOrphanWrWarningThreshold = 16;
constexpr uint32_t kOrphanWrRetireThreshold = 32;

// Provider callbacks still use injection points during the manager's static destruction.
class UrmaFaultEnvironment : public ::testing::Environment {
public:
    void SetUp() override
    {
        (void)inject::InjectPointManager::Instance();
    }
};
[[maybe_unused]] const auto *faultEnvironment = ::testing::AddGlobalTestEnvironment(new UrmaFaultEnvironment);

bool WaitUntil(const std::function<bool()> &predicate,
               std::chrono::steady_clock::duration timeout = kWaitTimeout)
{
    const auto deadline = std::chrono::steady_clock::now() + timeout;
    while (std::chrono::steady_clock::now() < deadline) {
        if (predicate()) {
            return true;
        }
        std::this_thread::sleep_for(std::chrono::milliseconds(1));
    }
    return predicate();
}

void ConfigureFaultTest()
{
    FLAGS_enable_urma = true;
    FLAGS_urma_send_jetty_lane_pool_size = 1;
}

Status InitManagerForFaultTest(UrmaManager &manager, std::optional<uint32_t> capacity = std::nullopt)
{
    ConfigureFaultTest();
    // Swapping wrTokenBucket_ after Init races the RefillLoop/RecoverStalledWr reader (capacity read
    // every 50ms). Configure capacity through the flags before Init so the resource creates the
    // bucket once, thread-safely.
    const auto savedCapacity = FLAGS_urma_wr_token_capacity;
    Raii restoreCapacity([&] { FLAGS_urma_wr_token_capacity = savedCapacity; });
    if (capacity.has_value()) {
        FLAGS_urma_wr_token_capacity = *capacity;
    }
    // Init is idempotent per process (initState_ CAS): without a full reset every test after the
    // first would silently reuse the first test's bucket and ignore the capacity flag above.
    (void)manager.Stop();
    manager.initState_ = UrmaManager::InitState::UNINITIALIZED;
    manager.waitInit_.Clear();
    auto status = manager.Init(HostPort("127.0.0.1", 0));
    if (status.IsError()) {
        return status;
    }
    if (manager.urmaResource_ == nullptr) {
        return Status(K_RUNTIME_ERROR, "UrmaManager initialized without UrmaResource");
    }
    return Status::OK();
}

bool WaitForIdleSendLane(UrmaResource &resource)
{
    return WaitUntil([&resource] {
        const auto stats = resource.GetSendJettyPoolStats();
        return stats.poolSize == 1 && stats.idleCount == 1 && stats.inUseCount == 0;
    });
}

bool IsUrmaFaultTestEnvAvailable()
{
#ifdef USE_URMA_MOCK
    return true;
#else
    return std::getenv("DS_URMA_DEV_NAME") != nullptr;
#endif
}

std::shared_ptr<UrmaConnection> MakeTestConnection()
{
    UrmaJfrInfo info;
    info.uniqueInstanceId = "urma-send-jetty-fault-test";
    info.localAddress = HostPort("127.0.0.1", 29100);
    return std::make_shared<UrmaConnection>(std::unique_ptr<UrmaTargetJetty>(), info);
}

void ExpectStatusContains(const Status &status, const std::vector<std::string> &tokens)
{
    const auto statusText = status.ToString();
    for (const auto &token : tokens) {
        EXPECT_NE(statusText.find(token), std::string::npos) << statusText;
    }
}

void ExpectReplacementAfterRetire(UrmaResource &resource, const std::shared_ptr<UrmaJetty> &retiredJetty)
{
    ASSERT_TRUE(WaitForIdleSendLane(resource)) << "send Jetty pool was not refilled after retirement";
    std::shared_ptr<UrmaJetty> replacementJetty;
    ASSERT_TRUE(resource.AcquireJetty(replacementJetty).IsOk());
    EXPECT_NE(replacementJetty.get(), retiredJetty.get());
    EXPECT_TRUE(replacementJetty->IsValid());
    resource.ReleaseJetty(replacementJetty);
}

size_t GetRegisteredJettyCount(UrmaResource &resource)
{
    std::lock_guard<std::mutex> lock(resource.jettyRegistryMutex_);
    return resource.jettyRegistry_.size();
}

void PrimeCompletedEvent(const std::shared_ptr<UrmaEvent> &event, uint64_t notifyTimeUs)
{
    std::unique_lock<bthread::Mutex> lock(event->eventMutex_);
    event->notifyTimeUs_ = notifyTimeUs;
    event->writeTrace_.notifyUs = notifyTimeUs;
    event->ready_ = true;
}

void RecordEventObservation(const std::shared_ptr<UrmaEvent> &event, bool waitedForNotification,
                            UrmaSequentialWaitContext &waitContext)
{
    // Inject the state captured immediately after WaitUntilReadyLocked without relying on thread scheduling sleeps.
    std::unique_lock<bthread::Mutex> lock(event->eventMutex_);
    event->RecordCompletionObservationLocked(waitedForNotification, &waitContext);
}

class RecordingLateCompletionObserver : public UrmaLateCompletionObserver {
public:
    void OnLateUrmaCompletion(const UrmaLateCompletion &completion, uint64_t ownerToken,
                              uint64_t peerToken) noexcept override
    {
        ++observationCount;
        observed = completion;
        observedOwnerToken = ownerToken;
        observedPeerToken = peerToken;
    }

    std::optional<UrmaLateCompletion> observed;
    uint64_t observedOwnerToken{ 0 };
    uint64_t observedPeerToken{ 0 };
    size_t observationCount{ 0 };
};

TEST(UrmaSendJettyFaultTest, StalledWrRetiresWithoutSuccessfulCompletion)
{
    if (std::getenv("DS_URMA_DEV_NAME") == nullptr) {
        GTEST_SKIP() << "Requires a configured URMA provider";
    }
    auto &manager = UrmaManager::Instance();
    ASSERT_TRUE(InitManagerForFaultTest(manager).IsOk());
    auto &resource = *manager.urmaResource_;
    ASSERT_TRUE(WaitForIdleSendLane(resource));
    std::shared_ptr<UrmaJetty> jetty;
    ASSERT_TRUE(resource.AcquireJetty(jetty).IsOk());
    WrTokenBucket bucket(1);
    WrToken token;
    uint64_t waited = 0;
    const auto now = std::chrono::steady_clock::now();
    ASSERT_TRUE(bucket.Acquire(1, 0, now + std::chrono::seconds(1), token, waited).IsOk());
    ASSERT_TRUE(jetty->TrackWr(900001, std::move(token), now).IsOk());
    resource.RecoverStalledWr(now + std::chrono::seconds(6));
    EXPECT_FALSE(jetty->IsValid());
    ASSERT_TRUE(WaitUntil(
        [&] {
            return jetty->GetLifecycleState() == UrmaJetty::LifecycleState::WAIT_FLUSH
                   || jetty->GetLifecycleState() == UrmaJetty::LifecycleState::DESTROYED;
        },
        std::chrono::seconds(2)));
    ASSERT_TRUE(resource.HandleFlushErrDone(jetty->GetJettyId()).IsOk());
    ASSERT_TRUE(WaitUntil([&] { return jetty->GetLifecycleState() == UrmaJetty::LifecycleState::DESTROYED; },
                          std::chrono::seconds(2)));
    EXPECT_EQ(bucket.Outstanding(), 0u);
    EXPECT_FALSE(jetty->CompleteWr(900001));
    EXPECT_TRUE(WaitForIdleSendLane(resource));
}

TEST(UrmaSendJettyFaultTest, TimeoutStatusIncludesEventAndTokenLifecycle)
{
    auto &manager = UrmaManager::Instance();
    ASSERT_TRUE(InitManagerForFaultTest(manager).IsOk());
    auto event = std::make_shared<UrmaEvent>(1002, nullptr, "fault-test", "fault-test", 4096,
                                             UrmaEvent::OperationType::WRITE, nullptr);
    const auto status = manager.CreateUrmaWaitTimeoutStatus(1002, event, 5.0, "test");
    ASSERT_EQ(status.GetCode(), K_URMA_WAIT_TIMEOUT);
    const auto &message = status.GetMsg();
    EXPECT_NE(message.find("event_map_size="), std::string::npos);
    EXPECT_NE(message.find("retained_timeout="), std::string::npos);
    EXPECT_NE(message.find("jetty_id="), std::string::npos);
    EXPECT_NE(message.find("pending_wrs="), std::string::npos);
    EXPECT_NE(message.find("orphan_wrs="), std::string::npos);
    EXPECT_NE(message.find("wr_token="), std::string::npos);
}

#ifdef USE_URMA_MOCK
TEST(UrmaSendJettyFaultTest, DirectRetireReleasesRegisteredPeerSlot)
{
    auto &manager = UrmaManager::Instance();
    ASSERT_TRUE(InitManagerForFaultTest(manager).IsOk());
    auto &resource = *manager.urmaResource_;
    ASSERT_TRUE(WaitForIdleSendLane(resource));
    std::shared_ptr<UrmaJetty> jetty;
    ASSERT_TRUE(resource.AcquireJetty(jetty).IsOk());
    auto connection = MakeTestConnection();
    ASSERT_TRUE(connection->AcquireInflightSlot(10000).IsOk());
    jetty->BindConnection(connection);
    auto lane = std::make_shared<UrmaSendLaneLease>(jetty, manager.GenerateReqId(), connection);
    ASSERT_TRUE(resource.RegisterActiveSendLane(lane).IsOk());
    {
        std::lock_guard<bthread::Mutex> lock(connection->peerState_->mutex);
        EXPECT_EQ(connection->peerState_->inflight, 1u);
    }
    ASSERT_TRUE(resource.RetireJetty(jetty).IsOk());
    std::lock_guard<bthread::Mutex> lock(connection->peerState_->mutex);
    EXPECT_EQ(connection->peerState_->inflight, 0u);
}

TEST(UrmaSendJettyFaultTest, DirectRetireSettlesPeerSlotWhenLeaseIsLastConnectionOwner)
{
    auto &manager = UrmaManager::Instance();
    ASSERT_TRUE(InitManagerForFaultTest(manager).IsOk());
    auto &resource = *manager.urmaResource_;
    ASSERT_TRUE(WaitForIdleSendLane(resource));
    std::shared_ptr<UrmaJetty> jetty;
    ASSERT_TRUE(resource.AcquireJetty(jetty).IsOk());
    auto connection = MakeTestConnection();
    auto peerState = connection->peerState_;
    ASSERT_TRUE(connection->AcquireInflightSlot(10000).IsOk());
    jetty->BindConnection(connection);
    auto lane = std::make_shared<UrmaSendLaneLease>(jetty, manager.GenerateReqId(), connection);
    ASSERT_TRUE(resource.RegisterActiveSendLane(lane).IsOk());
    // The lease inside activeSendLanes_ is now the last strong connection reference: events and the
    // Jetty only hold weak references. Direct retirement must still return the peer inflight slot
    // before that lease is destroyed.
    connection.reset();
    lane.reset();
    std::weak_ptr<UrmaConnection> weak = jetty->GetConnection();
    ASSERT_TRUE(resource.RetireJetty(jetty).IsOk());
    EXPECT_TRUE(weak.expired());
    std::lock_guard<bthread::Mutex> peerLock(peerState->mutex);
    EXPECT_EQ(peerState->inflight, 0u);
}

TEST(UrmaSendJettyFaultTest, PostAdmissionCountsWrRatherThanEvents)
{
    const auto originalLogDir = FLAGS_log_dir;
    Raii restoreLogDir([&] { FLAGS_log_dir = originalLogDir; });
    const auto *testTmpDir = std::getenv("TEST_TMPDIR");
    FLAGS_log_dir = testTmpDir == nullptr ? "." : testTmpDir;
    ASSERT_TRUE(metrics::InitKvMetrics().IsOk());
    auto &manager = UrmaManager::Instance();
    ASSERT_TRUE(InitManagerForFaultTest(manager, 2).IsOk());
    auto &resource = *manager.urmaResource_;
    ASSERT_TRUE(WaitForIdleSendLane(resource));
    std::shared_ptr<UrmaJetty> jetty;
    ASSERT_TRUE(resource.AcquireJetty(jetty).IsOk());
    Raii restore([&] {
        jetty->wrTokens_.ReleaseAfterQuiescence();
        resource.ReleaseJetty(jetty);
    });
    urma_jfs_wr_t first{};
    urma_jfs_wr_t second{};
    first.user_ctx = manager.GenerateReqId();
    second.user_ctx = manager.GenerateReqId();
    first.next = &second;
    const auto posted = resource.PostSendWrWithAdmissionRetry(jetty, &first, 2, {});
    ASSERT_TRUE(posted.status.IsOk()) << posted.status.ToString();
    EXPECT_EQ(posted.submittedCount, 2u);
    EXPECT_EQ(resource.wrTokenBucket_->Outstanding(), 2u);
    urma_jfs_wr_t blocked{};
    blocked.user_ctx = manager.GenerateReqId();
    const auto rejected = resource.PostSendWrWithAdmissionRetry(jetty, &blocked, 1, {});
    EXPECT_EQ(rejected.status.GetCode(), K_URMA_TRY_AGAIN);
    EXPECT_EQ(rejected.submittedCount, 0u);
    EXPECT_EQ(resource.wrTokenBucket_->Outstanding(), 2u);
    EXPECT_TRUE(jetty->CompleteWr(first.user_ctx));
    EXPECT_EQ(resource.wrTokenBucket_->Outstanding(), 1u);
    EXPECT_TRUE(resource.PostSendWrWithAdmissionRetry(jetty, &blocked, 1, {}).status.IsOk());
    std::string summary;
    for (const auto &part : metrics::DumpSummariesForTest()) {
        summary += part;
    }
    EXPECT_NE(summary.find("\"name\":\"wr_token_wait_us\",\"total\":{\"count\":3"), std::string::npos);
}

TEST(UrmaSendJettyFaultTest, DeadlineExpiredAfterAdmissionDoesNotSubmitOrRetainCredits)
{
    auto &manager = UrmaManager::Instance();
    ASSERT_TRUE(InitManagerForFaultTest(manager).IsOk());
    auto &resource = *manager.urmaResource_;
    ASSERT_TRUE(WaitForIdleSendLane(resource));
    std::shared_ptr<UrmaJetty> jetty;
    ASSERT_TRUE(resource.AcquireJetty(jetty).IsOk());
    const auto outstanding = resource.wrTokenBucket_->Outstanding();
    Raii restore([&] {
        inject::Clear("UrmaManager.PostJettyRwWithPermit");
        jetty->wrTokens_.ReleaseAfterQuiescence();
        resource.ReleaseJetty(jetty);
    });
    urma_jfs_wr_t wr{};
    wr.user_ctx = manager.GenerateReqId();
    ASSERT_TRUE(inject::Set("UrmaManager.PostJettyRwWithPermit", "sleep(150)").IsOk());
    ApiDeadlineGuard deadline(100);
    const auto result = resource.PostSendWrWithAdmissionRetry(jetty, &wr, 1, {});
    EXPECT_EQ(inject::GetExecuteCount("UrmaManager.PostJettyRwWithPermit"), 1u);
    EXPECT_EQ(result.status.GetCode(), K_RPC_DEADLINE_EXCEEDED);
    EXPECT_EQ(result.submittedCount, 0u);
    EXPECT_EQ(resource.wrTokenBucket_->Outstanding(), outstanding);
    EXPECT_FALSE(jetty->CompleteWr(wr.user_ctx));
}

TEST(UrmaSendJettyFaultTest, ReservedSubmissionRejectsForeignCreditsAndReturnsUnpostedSuffix)
{
    auto &manager = UrmaManager::Instance();
    ASSERT_TRUE(InitManagerForFaultTest(manager).IsOk());
    auto &resource = *manager.urmaResource_;
    ASSERT_TRUE(WaitForIdleSendLane(resource));
    std::shared_ptr<UrmaJetty> jetty;
    ASSERT_TRUE(resource.AcquireJetty(jetty).IsOk());
    Raii release([&] {
        jetty->wrTokens_.ReleaseAfterQuiescence();
        resource.ReleaseJetty(jetty);
    });
    const auto before = resource.wrTokenBucket_->Outstanding();
    urma_jfs_wr_t wr{};
    wr.user_ctx = manager.GenerateReqId();
    WrTokenBucket foreign(1);
    WrToken token;
    uint64_t waited = 0;
    ASSERT_TRUE(
        foreign.Acquire(1, 0, std::chrono::steady_clock::now() + std::chrono::seconds(1), token, waited).IsOk());
    EXPECT_EQ(resource.PostReservedWr(jetty, &wr, 1, std::move(token)).status.GetCode(), K_INVALID);
    EXPECT_EQ(foreign.Outstanding(), 0u);
    EXPECT_EQ(resource.wrTokenBucket_->Outstanding(), before);
    ASSERT_TRUE(resource.ReserveWrTokens(wr.user_ctx, 2, token).IsOk());
    EXPECT_EQ(resource.wrTokenBucket_->Outstanding(), before + 2);
    EXPECT_TRUE(resource.PostReservedWr(jetty, &wr, 1, token.TakeOne()).status.IsOk());
    token.Reset();
    EXPECT_EQ(resource.wrTokenBucket_->Outstanding(), before + 1);
    EXPECT_TRUE(jetty->CompleteWr(wr.user_ctx));
    EXPECT_FALSE(jetty->CompleteWr(wr.user_ctx));
    EXPECT_EQ(resource.wrTokenBucket_->Outstanding(), before);
}

TEST(UrmaSendJettyFaultTest, DisabledTokensBypassClosedBucket)
{
    auto &manager = UrmaManager::Instance();
    ASSERT_TRUE(InitManagerForFaultTest(manager, 0).IsOk());
    auto &resource = *manager.urmaResource_;
    std::shared_ptr<UrmaJetty> jetty;
    ASSERT_TRUE(resource.AcquireJetty(jetty).IsOk());
    resource.wrTokenBucket_->Close();
    Raii restore([&] { resource.ReleaseJetty(jetty); });
    urma_jfs_wr_t wr{};
    wr.user_ctx = manager.GenerateReqId();
    const auto result = resource.PostSendWrWithAdmissionRetry(jetty, &wr, 1, {});
    EXPECT_TRUE(result.status.IsOk());
    EXPECT_EQ(result.submittedCount, 1u);
    EXPECT_FALSE(jetty->CompleteWr(wr.user_ctx));
    resource.RecoverStalledWr(std::chrono::steady_clock::now() + std::chrono::hours(1));
    EXPECT_TRUE(jetty->IsValid());
}

TEST(UrmaSendJettyFaultTest, SuppressedCompletionLogDoesNotReadTokenSnapshot)
{
    auto &manager = UrmaManager::Instance();
    ASSERT_TRUE(InitManagerForFaultTest(manager).IsOk());
    const auto oldV = FLAGS_v;
    const auto oldLevel = FLAGS_minloglevel;
    const auto oldThreshold = FLAGS_slow_log_rpc_slower_than;
    const auto oldPerf = FLAGS_enable_perf_trace_log;
    Raii restore([&] {
        FLAGS_v = oldV;
        FLAGS_minloglevel = oldLevel;
        FLAGS_slow_log_rpc_slower_than = oldThreshold;
        FLAGS_enable_perf_trace_log = oldPerf;
        inject::Clear("WrTokenBucket.GetSnapshot");
    });
    auto event = std::make_shared<UrmaEvent>(1001, nullptr, "fault-test", "fault-test", 0,
                                             UrmaEvent::OperationType::WRITE, nullptr);
    ASSERT_TRUE(inject::Set("WrTokenBucket.GetSnapshot", "call()").IsOk());
    FLAGS_v = 0;
    FLAGS_slow_log_rpc_slower_than = 0;
    FLAGS_enable_perf_trace_log = false;
    manager.LogUrmaWaitToFinishElapsed(1001, event, 1, 0.001, 0, 0, 0, 0, Status::OK(), false);
    EXPECT_EQ(inject::GetExecuteCount("WrTokenBucket.GetSnapshot"), 0u);
    // A threshold hit still must not bypass severity/sampling suppression in the log macro.
    FLAGS_minloglevel = 3;
    FLAGS_slow_log_rpc_slower_than = 1;
    manager.LogUrmaWaitToFinishElapsed(1001, event, 1, 0.001, 0, 0, 0, 0, Status::OK(), false);
    EXPECT_EQ(inject::GetExecuteCount("WrTokenBucket.GetSnapshot"), 0u);
}

TEST(UrmaSendJettyFaultTest, AdmissionRetryResumesOnlyUnsubmittedWindow)
{
    auto &manager = UrmaManager::Instance();
    const auto savedWaitUs = FLAGS_urma_wr_token_wait_us;
    Raii restoreWaitUs([&] { FLAGS_urma_wr_token_wait_us = savedWaitUs; });
    FLAGS_urma_wr_token_wait_us = 50000;
    ASSERT_TRUE(InitManagerForFaultTest(manager, 1).IsOk());
    auto &resource = *manager.urmaResource_;
    std::shared_ptr<UrmaJetty> jetty;
    ASSERT_TRUE(resource.AcquireJetty(jetty).IsOk());
    Raii restore([&] {
        inject::Clear("UrmaResource.BeforeAdmissionRetry");
        inject::Clear("WrTokenBucket.Acquire");
        jetty->wrTokens_.ReleaseAfterQuiescence();
        resource.ReleaseJetty(jetty);
    });
    urma_jfs_wr_t first{};
    first.user_ctx = manager.GenerateReqId();
    ASSERT_TRUE(resource.PostSendWrWithAdmissionRetry(jetty, &first, 1, {}).status.IsOk());
    ASSERT_TRUE(inject::Set("UrmaResource.BeforeAdmissionRetry", "call()").IsOk());
    ASSERT_TRUE(inject::Set("WrTokenBucket.Acquire", "1*return(K_URMA_TRY_AGAIN)").IsOk());
    auto release = std::async(std::launch::async, [&] {
        const bool retried = WaitUntil([] { return inject::GetExecuteCount("UrmaResource.BeforeAdmissionRetry") != 0; },
                                       std::chrono::seconds(1));
        jetty->CompleteWr(first.user_ctx);
        return retried;
    });
    urma_jfs_wr_t second{};
    second.user_ctx = manager.GenerateReqId();
    const auto result = resource.PostSendWrWithAdmissionRetry(jetty, &second, 1, {});
    EXPECT_TRUE(release.get());
    EXPECT_TRUE(result.status.IsOk()) << result.status.ToString();
    EXPECT_EQ(result.submittedCount, 1u);
    EXPECT_EQ(resource.wrTokenBucket_->Outstanding(), 1u);
    EXPECT_TRUE(jetty->CompleteWr(second.user_ctx));
    EXPECT_EQ(resource.wrTokenBucket_->Outstanding(), 0u);
}

TEST(UrmaSendJettyFaultTest, AdmissionRetryIsBoundedByAttemptsAndDeadline)
{
    auto &manager = UrmaManager::Instance();
    const auto savedWaitUs = FLAGS_urma_wr_token_wait_us;
    Raii restoreWaitUs([&] { FLAGS_urma_wr_token_wait_us = savedWaitUs; });
    FLAGS_urma_wr_token_wait_us = 0;
    ASSERT_TRUE(InitManagerForFaultTest(manager, 1).IsOk());
    auto &resource = *manager.urmaResource_;
    std::shared_ptr<UrmaJetty> jetty;
    ASSERT_TRUE(resource.AcquireJetty(jetty).IsOk());
    ApiDeadline::Instance().Push();
    Raii restore([&] {
        inject::Clear("UrmaResource.BeforeAdmissionRetry");
        ApiDeadline::Instance().Pop();
        jetty->wrTokens_.ReleaseAfterQuiescence();
        resource.ReleaseJetty(jetty);
    });
    ApiDeadline::Instance().Init(10000);
    urma_jfs_wr_t first{};
    first.user_ctx = manager.GenerateReqId();
    ASSERT_TRUE(resource.PostSendWrWithAdmissionRetry(jetty, &first, 1, {}).status.IsOk());
    ASSERT_TRUE(inject::Set("UrmaResource.BeforeAdmissionRetry", "call()").IsOk());
    urma_jfs_wr_t blocked{};
    blocked.user_ctx = manager.GenerateReqId();
    const auto exhausted = resource.PostSendWrWithAdmissionRetry(jetty, &blocked, 1, {});
    EXPECT_EQ(exhausted.status.GetCode(), K_URMA_TRY_AGAIN);
    EXPECT_EQ(exhausted.submittedCount, 0u);
    EXPECT_EQ(inject::GetExecuteCount("UrmaResource.BeforeAdmissionRetry"), 0u);
    EXPECT_EQ(resource.wrTokenBucket_->Outstanding(), 1u);
    resource.wrTokenWaitUs_ = 1000;
    const auto waited = resource.PostSendWrWithAdmissionRetry(jetty, &blocked, 1, {});
    EXPECT_EQ(waited.status.GetCode(), K_URMA_TRY_AGAIN);
    EXPECT_EQ(waited.submittedCount, 0u);
    EXPECT_EQ(inject::GetExecuteCount("UrmaResource.BeforeAdmissionRetry"), 0u);
    ApiDeadline::Instance().InitUs(0);
    const auto expired = resource.PostSendWrWithAdmissionRetry(jetty, &blocked, 1, {});
    EXPECT_EQ(expired.status.GetCode(), K_RPC_DEADLINE_EXCEEDED);
    EXPECT_EQ(expired.submittedCount, 0u);
    EXPECT_EQ(inject::GetExecuteCount("UrmaResource.BeforeAdmissionRetry"), 0u);
    EXPECT_TRUE(jetty->CompleteWr(first.user_ctx));
    EXPECT_FALSE(jetty->CompleteWr(first.user_ctx));
    EXPECT_EQ(resource.wrTokenBucket_->Outstanding(), 0u);
}

#ifdef USE_URMA_MOCK
// Each shutdown case gets a fresh manager and control threads instead of stopping the suite's singleton.
class UrmaShutdownFaultTest : public ::testing::TestWithParam<int> {};

void CheckShutdownDrain(int fault)
{
    FLAGS_urma_wr_token_recovery_timeout_ms = fault == 3 ? 100 : 1000;
    auto &manager = UrmaManager::Instance();
    ASSERT_TRUE(InitManagerForFaultTest(manager).IsOk());
    auto &resource = *manager.urmaResource_;
    ASSERT_TRUE(WaitForIdleSendLane(resource));
    std::shared_ptr<UrmaJetty> jetty;
    ASSERT_TRUE(resource.AcquireJetty(jetty).IsOk());
    WrToken token;
    uint64_t waited = 0;
    const auto now = std::chrono::steady_clock::now();
    ASSERT_TRUE(resource.wrTokenBucket_->Acquire(1, 0, now + std::chrono::seconds(1), token, waited).IsOk());
    auto owner = std::make_shared<int>(1);
    std::weak_ptr<int> observed = owner;
    // A synthetic ledger owner tests shutdown ordering without claiming hardware DMA coverage.
    ASSERT_TRUE(jetty->TrackWr(manager.GenerateReqId(), std::move(token), now, owner).IsOk());
    owner.reset();
    const char *actions[] = { "sleep(100)", "return(K_OK)", "sleep(100)", "sleep(1500)" };
    const auto action = actions[fault];
    ASSERT_TRUE(inject::Set("UrmaJetty.ModifyToError.Fail", action).IsOk());
    if (fault == 2) {
        ASSERT_TRUE(inject::Set("UrmaJetty.DeleteAfterFlush.Fail", "1*call()").IsOk());
    }
    if (fault == 3) {
        resource.BeginShutdown();
        ASSERT_TRUE(WaitUntil([&] { return jetty->GetLifecycleState() == UrmaJetty::LifecycleState::MODIFYING; }));
        ASSERT_TRUE(resource.HandleFlushErrDone(jetty->GetJettyId()).IsOk());
    }
    const auto status = manager.Stop();
    EXPECT_FALSE(jetty->TryAcquirePostPermit());
    if (fault == 1 || fault == 3) {
        EXPECT_EQ(status.GetCode(), K_RPC_DEADLINE_EXCEEDED);
        EXPECT_EQ(resource.wrTokenBucket_->Outstanding(), 1u);
        EXPECT_FALSE(observed.expired());
    } else {
        EXPECT_TRUE(status.IsOk()) << status.ToString();
        EXPECT_EQ(resource.wrTokenBucket_->Outstanding(), 0u);
        EXPECT_TRUE(observed.expired());
        EXPECT_EQ(jetty->GetLifecycleState(), UrmaJetty::LifecycleState::DESTROYED);
    }
    resource.Clear();
    EXPECT_EQ(resource.IsProviderCleanupDeferred(), fault == 1 || fault == 3);
    if (fault == 1 || fault == 3) {
        EXPECT_EQ(resource.wrTokenBucket_->Outstanding(), 1u);
        EXPECT_FALSE(observed.expired());
    }
}

TEST_P(UrmaShutdownFaultTest, DrainsBeforeStoppingPollOrRetainsUnprovenOwners)
{
    const auto oldStyle = ::testing::FLAGS_gtest_death_test_style;
    ::testing::FLAGS_gtest_death_test_style = "threadsafe";
    Raii restore([&] { ::testing::FLAGS_gtest_death_test_style = oldStyle; });
    ASSERT_EXIT(
        {
            alarm(8);
            CheckShutdownDrain(GetParam());
            std::_Exit(::testing::Test::HasFailure() ? 1 : 0);
        },
        ::testing::ExitedWithCode(0), "");
}

INSTANTIATE_TEST_SUITE_P(DelayedFlushMissingFlushDeleteRetry, UrmaShutdownFaultTest, ::testing::Values(0, 1, 2, 3));
#endif

TEST(UrmaSendJettyFaultTest, FailedModifyRetriesWithoutNewTrafficOrLostCredits)
{
    auto &manager = UrmaManager::Instance();
    ASSERT_TRUE(InitManagerForFaultTest(manager).IsOk());
    auto &resource = *manager.urmaResource_;
    ASSERT_TRUE(WaitForIdleSendLane(resource));
    std::shared_ptr<UrmaJetty> jetty;
    ASSERT_TRUE(resource.AcquireJetty(jetty).IsOk());
    WrTokenBucket bucket(1);
    WrToken token;
    uint64_t waited = 0;
    const auto now = std::chrono::steady_clock::now();
    ASSERT_TRUE(bucket.Acquire(1, 0, now + std::chrono::seconds(1), token, waited).IsOk());
    const auto requestId = manager.GenerateReqId();
    auto owner = std::make_shared<int>(1);
    std::weak_ptr<int> observed = owner;
    ASSERT_TRUE(jetty->TrackWr(requestId, std::move(token), now, owner).IsOk());
    owner.reset();
    Raii clear([&] {
        inject::Clear("UrmaJetty.ModifyToError.Fail");
        // This synthetic ledger entry never reached the provider; keep failing tests isolated.
        jetty->CompleteWr(requestId);
    });
    ASSERT_TRUE(inject::Set("UrmaJetty.ModifyToError.Fail", "return(K_URMA_ERROR)").IsOk());
    ASSERT_TRUE(resource.RetireJetty(jetty).IsOk());
    ASSERT_TRUE(WaitUntil([&] { return jetty->GetLifecycleState() == UrmaJetty::LifecycleState::QUARANTINED; },
                          std::chrono::seconds(2)));
    EXPECT_FALSE(jetty->TryAcquirePostPermit());
    EXPECT_EQ(bucket.Outstanding(), 1u);
    EXPECT_FALSE(observed.expired());
    inject::Clear("UrmaJetty.ModifyToError.Fail");
    // No CQE or new request drives recovery: the existing background loop must retry modify and consume flush.
    ASSERT_TRUE(WaitUntil(
        [&] {
            return jetty->GetLifecycleState() == UrmaJetty::LifecycleState::DESTROYED && bucket.Outstanding() == 0
                   && observed.expired();
        },
        std::chrono::seconds(7)));
    EXPECT_EQ(bucket.Outstanding(), 0u);
    EXPECT_TRUE(observed.expired());
}

TEST(UrmaSendJettyFaultTest, FailedDeleteRetriesWithoutLosingCredits)
{
    auto &manager = UrmaManager::Instance();
    ASSERT_TRUE(InitManagerForFaultTest(manager).IsOk());
    auto &resource = *manager.urmaResource_;
    std::shared_ptr<UrmaJetty> jetty;
    ASSERT_TRUE(resource.AcquireJetty(jetty).IsOk());
    WrTokenBucket bucket(1);
    WrToken token;
    uint64_t waited = 0;
    const auto now = std::chrono::steady_clock::now();
    ASSERT_TRUE(bucket.Acquire(1, 0, now + std::chrono::seconds(1), token, waited).IsOk());
    auto owner = std::make_shared<int>(1);
    std::weak_ptr<int> observed = owner;
    ASSERT_TRUE(jetty->TrackWr(manager.GenerateReqId(), std::move(token), now, owner).IsOk());
    owner.reset();
    ASSERT_TRUE(inject::Set("UrmaJetty.DeleteAfterFlush.Fail", "call()").IsOk());
    Raii clear([] { inject::Clear("UrmaJetty.DeleteAfterFlush.Fail"); });
    ASSERT_TRUE(resource.RetireJetty(jetty).IsOk());
    // The mock emits FLUSH_ERR_DONE asynchronously; WAIT_FLUSH may already have passed.
    ASSERT_TRUE(WaitUntil([&] { return jetty->GetLifecycleState() == UrmaJetty::LifecycleState::QUARANTINED; },
                          std::chrono::seconds(2)));
    EXPECT_EQ(bucket.Outstanding(), 1u);
    EXPECT_FALSE(observed.expired());
    inject::Clear("UrmaJetty.DeleteAfterFlush.Fail");
    ASSERT_TRUE(WaitUntil([&] { return jetty->GetLifecycleState() == UrmaJetty::LifecycleState::DESTROYED; },
                          std::chrono::seconds(7)));
    EXPECT_EQ(bucket.Outstanding(), 0u);
    EXPECT_TRUE(observed.expired());
}

TEST(UrmaSendJettyFaultTest, RepeatedAdmissionFailuresRemainInRequestSummary)
{
    auto &manager = UrmaManager::Instance();
    const auto savedWaitUs = FLAGS_urma_wr_token_wait_us;
    Raii restoreWaitUs([&] { FLAGS_urma_wr_token_wait_us = savedWaitUs; });
    FLAGS_urma_wr_token_wait_us = 1000;
    ASSERT_TRUE(InitManagerForFaultTest(manager, 1).IsOk());
    auto &resource = *manager.urmaResource_;
    ASSERT_TRUE(WaitForIdleSendLane(resource));
    std::shared_ptr<UrmaJetty> jetty;
    ASSERT_TRUE(resource.AcquireJetty(jetty).IsOk());
    Raii restore([&] {
        inject::Clear("UrmaManager.PostJettyRwWithPermit");
        resource.ReleaseJetty(jetty);
    });
    WrToken held;
    uint64_t waited = 0;
    ASSERT_TRUE(
        resource.wrTokenBucket_->Acquire(1, 0, std::chrono::steady_clock::now() + std::chrono::seconds(1), held, waited)
            .IsOk());
    ASSERT_TRUE(inject::Set("UrmaManager.PostJettyRwWithPermit", "call()").IsOk());
    urma_jfs_wr_t wr{};
    wr.user_ctx = manager.GenerateReqId();
    for (auto start : { LatencyTickKey::CLIENT_GET_START, LatencyTickKey::WORKER_GET_START }) {
        auto traceGuard = Trace::Instance().SetTraceNewID("wr-wait-summary");
        Trace::Instance().AddLatencyTick(start);
        constexpr size_t attempts = 20;
        uint64_t expectedWaitUs = 0;
        for (size_t attempt = 0; attempt < attempts; ++attempt) {
            const auto post = resource.PostSendWrWithAdmissionRetry(jetty, &wr, 1, {});
            EXPECT_EQ(post.status.GetCode(), K_URMA_TRY_AGAIN);
            EXPECT_EQ(post.submittedCount, 0u);
            const auto waitPosition = post.status.GetMsg().find("waited_us=");
            ASSERT_NE(waitPosition, std::string::npos);
            expectedWaitUs += std::stoull(post.status.GetMsg().substr(waitPosition + std::string("waited_us=").size()));
        }
        PhaseDurationResult summary;
        MergeDownstreamPhases(summary);
        const auto *phase = summary.Find(LatencySummaryPhase::URMA_WR_TOKEN_WAIT);
        ASSERT_NE(phase, nullptr);
        EXPECT_EQ(phase->durationUs, expectedWaitUs);
        EXPECT_GT(expectedWaitUs, 0u);
        EXPECT_EQ(summary.phaseDroppedCount, 0u);
        EXPECT_EQ(Trace::Instance().GetLatencyTickCount(), 1u);
        EXPECT_NE(FormatLatencySummary(summary).find("urma.wr_token_wait:"), std::string::npos);
    }
    const auto untraced = resource.PostSendWrWithAdmissionRetry(jetty, &wr, 1, {});
    EXPECT_EQ(untraced.status.GetCode(), K_URMA_TRY_AGAIN);
    EXPECT_EQ(Trace::Instance().GetDownstreamPhases().count, 0u);
    EXPECT_EQ(inject::GetExecuteCount("UrmaManager.PostJettyRwWithPermit"), 0u);
}

TEST(UrmaSendJettyFaultTest, TwoWrSharedBufferLivesUntilBothCompletions)
{
    auto &manager = UrmaManager::Instance();
    ASSERT_TRUE(InitManagerForFaultTest(manager, 2).IsOk());
    auto &resource = *manager.urmaResource_;
    ASSERT_TRUE(WaitForIdleSendLane(resource));
    std::shared_ptr<UrmaJetty> jetty;
    ASSERT_TRUE(resource.AcquireJetty(jetty).IsOk());
    Raii restore([&] {
        jetty->wrTokens_.ReleaseAfterQuiescence();
        resource.ReleaseJetty(jetty);
    });
    urma_jfs_wr_t first{};
    urma_jfs_wr_t second{};
    first.user_ctx = manager.GenerateReqId();
    second.user_ctx = manager.GenerateReqId();
    first.next = &second;
    auto owner = std::make_shared<int>(1);
    std::weak_ptr<int> observed = owner;
    ASSERT_TRUE(resource.PostSendWrWithAdmissionRetry(jetty, &first, 2, std::move(owner)).status.IsOk());
    EXPECT_EQ(resource.wrTokenBucket_->Outstanding(), 2u);
    EXPECT_TRUE(jetty->CompleteWr(second.user_ctx));
    EXPECT_FALSE(jetty->CompleteWr(second.user_ctx));
    EXPECT_EQ(resource.wrTokenBucket_->Outstanding(), 1u);
    EXPECT_FALSE(observed.expired());
    EXPECT_TRUE(jetty->CompleteWr(first.user_ctx));
    EXPECT_FALSE(jetty->CompleteWr(first.user_ctx));
    EXPECT_EQ(resource.wrTokenBucket_->Outstanding(), 0u);
    EXPECT_TRUE(observed.expired());
}

TEST(UrmaSendJettyFaultTest, ReadAndWriteAdmissionFailuresPreserveStatusAndCleanup)
{
    auto &manager = UrmaManager::Instance();
    const auto savedWaitUs = FLAGS_urma_wr_token_wait_us;
    Raii restoreWaitUs([&] { FLAGS_urma_wr_token_wait_us = savedWaitUs; });
    FLAGS_urma_wr_token_wait_us = 0;
    ASSERT_TRUE(InitManagerForFaultTest(manager, 2).IsOk());
    auto &resource = *manager.urmaResource_;
    ASSERT_TRUE(WaitForIdleSendLane(resource));
    auto connection = MakeTestConnection();
    urma_target_jetty_t target{};
    urma_target_seg_t remoteSegment{};
    connection->targetJetty_ = std::make_unique<UrmaTargetJetty>(&target);
    constexpr uint64_t remoteBase = 4096;
    UrmaRemoteSegmentMap::accessor remote;
    ASSERT_TRUE(connection->tsegs_.insert(remote, remoteBase));
    remote->second = std::make_unique<UrmaRemoteSegment>(&remoteSegment);
    auto *remoteWrapper = remote->second.get();
    remote.release();
    const std::string connectionId = "wr-admission-cleanup-test";
    TbbUrmaConnectionMap::accessor entry;
    ASSERT_TRUE(manager.urmaConnectionMap_.insert(entry, connectionId));
    entry->second = connection;
    entry.release();
    Raii restore([&] {
        inject::Clear("WrTokenBucket.Acquire");
        inject::Clear("UrmaManager.PostJettyRwWithPermit");
        inject::Clear("UrmaManager.ProviderPostFailure");
        inject::Clear("UrmaResource.PostSendWr.InvalidSge");
        remoteWrapper->raw_ = nullptr;
        manager.urmaConnectionMap_.erase(connectionId);
        // Borrowed descriptors are used only for admission or SDK validation rejection; no transfer is valid.
        connection->targetJetty_->raw_ = nullptr;
    });
    uint64_t localBase = 0;
    uint64_t localSize = 0;
    uint64_t localData = 0;
    ASSERT_TRUE(manager.GetRecoveryProbeSourceInfo(localBase, localSize, localData).IsOk());
    UrmaRemoteAddrPb address;
    address.set_client_id(connectionId);
    address.set_seg_va(remoteBase);
    address.mutable_request_address()->set_host("127.0.0.1");
    address.mutable_request_address()->set_port(29100);
    UrmaManager::UrmaWriteArgs args;
    args.connection = connection;
    args.localDataAddress = localData;
    args.remoteDataAddress = remoteBase;
    args.size = 1;
    const auto originalEvents = manager.tbbEventMap_.size();
    const auto originalOutstanding = resource.wrTokenBucket_->Outstanding();
    ASSERT_TRUE(inject::Set("WrTokenBucket.Acquire", "return(K_URMA_TRY_AGAIN)").IsOk());
    ASSERT_TRUE(inject::Set("UrmaManager.PostJettyRwWithPermit", "call()").IsOk());
    ASSERT_TRUE(inject::Set("UrmaManager.ProviderPostFailure", "call()").IsOk());
    constexpr size_t repetitions = 20;
    for (size_t i = 0; i < repetitions; ++i) {
        std::vector<uint64_t> keys;
        EXPECT_EQ(manager.UrmaRead(address, localBase, localSize, localData, 1, 0, keys).GetCode(), K_URMA_TRY_AGAIN);
        EXPECT_TRUE(keys.empty());
        EXPECT_EQ(manager.UrmaWriteImpl(args, keys, nullptr, nullptr).GetCode(), K_URMA_TRY_AGAIN);
        EXPECT_TRUE(keys.empty());
        EXPECT_EQ(manager.tbbEventMap_.size(), originalEvents);
        EXPECT_EQ(resource.wrTokenBucket_->Outstanding(), originalOutstanding);
    }
    EXPECT_EQ(inject::GetExecuteCount("UrmaManager.PostJettyRwWithPermit"), 0u);
    EXPECT_EQ(inject::GetExecuteCount("UrmaManager.ProviderPostFailure"), 0u);
    ASSERT_TRUE(inject::Clear("WrTokenBucket.Acquire").IsOk());
    // Force SDK validation to reject before any transfer; real provider errors retain their diagnostics.
    ASSERT_TRUE(inject::Set("UrmaResource.PostSendWr.InvalidSge", "call()").IsOk());
    std::vector<uint64_t> keys;
    EXPECT_EQ(manager.UrmaRead(address, localBase, localSize, localData, 1, 0, keys).GetCode(), K_URMA_ERROR);
    EXPECT_EQ(manager.UrmaWriteImpl(args, keys, nullptr, nullptr).GetCode(), K_URMA_ERROR);
    EXPECT_EQ(inject::GetExecuteCount("UrmaManager.PostJettyRwWithPermit"), 2u);
    EXPECT_EQ(inject::GetExecuteCount("UrmaManager.ProviderPostFailure"), 2u);
    EXPECT_EQ(manager.tbbEventMap_.size(), originalEvents);
    EXPECT_EQ(resource.wrTokenBucket_->Outstanding(), originalOutstanding);
    WrToken held;
    uint64_t waitedUs = 0;
    ASSERT_TRUE(resource.wrTokenBucket_
                    ->Acquire(1, 0, std::chrono::steady_clock::now() + std::chrono::seconds(1), held, waitedUs)
                    .IsOk());
    args.size = resource.GetMaxWriteSize() + 1;
    EXPECT_EQ(manager.UrmaWriteImpl(args, keys, nullptr, nullptr).GetCode(), K_URMA_TRY_AGAIN);
    EXPECT_TRUE(keys.empty());
    EXPECT_EQ(
        manager.UrmaRead(address, localBase, localSize, localData, resource.GetMaxReadSize() + 1, 0, keys).GetCode(),
        K_URMA_TRY_AGAIN);
    EXPECT_TRUE(keys.empty());
    EXPECT_EQ(inject::GetExecuteCount("UrmaManager.PostJettyRwWithPermit"), 2u);
    EXPECT_EQ(resource.wrTokenBucket_->Outstanding(), 1u);
    EXPECT_EQ(manager.tbbEventMap_.size(), originalEvents);
}

TEST(UrmaSendJettyFaultTest, WholeReservationRejectionKeepsHalfOpenPeerProbe)
{
    auto &manager = UrmaManager::Instance();
    const auto savedWaitUs = FLAGS_urma_wr_token_wait_us;
    Raii restoreWaitUs([&] { FLAGS_urma_wr_token_wait_us = savedWaitUs; });
    FLAGS_urma_wr_token_wait_us = 0;
    ASSERT_TRUE(InitManagerForFaultTest(manager, 1).IsOk());
    auto &resource = *manager.urmaResource_;
    ASSERT_TRUE(WaitForIdleSendLane(resource));
    auto connection = MakeTestConnection();
    urma_target_jetty_t target{};
    urma_target_seg_t remoteSegment{};
    connection->targetJetty_ = std::make_unique<UrmaTargetJetty>(&target);
    constexpr uint64_t remoteBase = 4096;
    UrmaRemoteSegmentMap::accessor remote;
    ASSERT_TRUE(connection->tsegs_.insert(remote, remoteBase));
    remote->second = std::make_unique<UrmaRemoteSegment>(&remoteSegment);
    auto *remoteWrapper = remote->second.get();
    remote.release();
    const std::string connectionId = "whole-reservation-half-open-test";
    TbbUrmaConnectionMap::accessor entry;
    ASSERT_TRUE(manager.urmaConnectionMap_.insert(entry, connectionId));
    entry->second = connection;
    entry.release();
    Raii restore([&] {
        inject::Clear("UrmaManager.PostJettyRwWithPermit");
        remoteWrapper->raw_ = nullptr;
        manager.urmaConnectionMap_.erase(connectionId);
        connection->targetJetty_->raw_ = nullptr;
    });
    uint64_t localBase = 0;
    uint64_t localSize = 0;
    uint64_t localData = 0;
    ASSERT_TRUE(manager.GetRecoveryProbeSourceInfo(localBase, localSize, localData).IsOk());
    UrmaRemoteAddrPb address;
    address.set_client_id(connectionId);
    address.set_seg_va(remoteBase);
    address.mutable_request_address()->set_host("127.0.0.1");
    address.mutable_request_address()->set_port(29100);
    UrmaManager::UrmaWriteArgs args;
    args.connection = connection;
    args.localDataAddress = localData;
    args.remoteDataAddress = remoteBase;
    // Two WRs against capacity 1: the whole-reservation admission rejects before any provider post.
    args.size = resource.GetMaxWriteSize() + 1;
    WrToken held;
    uint64_t waitedUs = 0;
    ASSERT_TRUE(resource.wrTokenBucket_
                    ->Acquire(1, 0, std::chrono::steady_clock::now() + std::chrono::seconds(1), held, waitedUs)
                    .IsOk());
    connection->peerState_->phase.store(UrmaConnection::BreakerPhase::HALF_OPEN);
    ASSERT_TRUE(inject::Set("UrmaManager.PostJettyRwWithPermit", "call()").IsOk());
    std::vector<uint64_t> keys;
    EXPECT_EQ(manager.UrmaWriteImpl(args, keys, nullptr, nullptr).GetCode(), K_URMA_TRY_AGAIN);
    EXPECT_TRUE(keys.empty());
    EXPECT_EQ(
        manager.UrmaRead(address, localBase, localSize, localData, resource.GetMaxReadSize() + 1, 0, keys).GetCode(),
        K_URMA_TRY_AGAIN);
    EXPECT_TRUE(keys.empty());
    EXPECT_EQ(inject::GetExecuteCount("UrmaManager.PostJettyRwWithPermit"), 0u);
    {
        std::lock_guard<bthread::Mutex> lock(connection->peerState_->mutex);
        EXPECT_EQ(connection->peerState_->phase.load(), UrmaConnection::BreakerPhase::HALF_OPEN);
    }
    EXPECT_EQ(connection->Inflight(), 0u);
    EXPECT_EQ(resource.wrTokenBucket_->Outstanding(), 1u);
}

TEST(UrmaSendJettyFaultTest, LedgerAllocationFailureReturnsUnsubmittedPrefix)
{
    auto &manager = UrmaManager::Instance();
    ASSERT_TRUE(InitManagerForFaultTest(manager, 3).IsOk());
    auto &resource = *manager.urmaResource_;
    ASSERT_TRUE(WaitForIdleSendLane(resource));
    std::shared_ptr<UrmaJetty> jetty;
    ASSERT_TRUE(resource.AcquireJetty(jetty).IsOk());
    Raii restore([&] {
        inject::Clear("WrTokenLedger.TrackAllocationFailure");
        inject::Clear("UrmaManager.PostJettyRwWithPermit");
        jetty->wrTokens_.ReleaseAfterQuiescence();
        resource.ReleaseJetty(jetty);
    });
    urma_jfs_wr_t chain[3]{};
    for (size_t i = 0; i < 3; ++i) {
        chain[i].user_ctx = manager.GenerateReqId();
        chain[i].next = i == 2 ? nullptr : &chain[i + 1];
    }
    auto owner = std::make_shared<int>(1);
    std::weak_ptr<int> observed = owner;
    ASSERT_TRUE(inject::Set("WrTokenLedger.TrackAllocationFailure", "1*off->1*call()").IsOk());
    ASSERT_TRUE(inject::Set("UrmaManager.PostJettyRwWithPermit", "call()").IsOk());
    UrmaPostResult result;
    EXPECT_NO_THROW(result = resource.PostSendWrWithAdmissionRetry(jetty, chain, 3, std::move(owner)));
    EXPECT_EQ(result.status.GetCode(), K_OUT_OF_MEMORY);
    EXPECT_EQ(result.submittedCount, 0u);
    EXPECT_EQ(inject::GetExecuteCount("UrmaManager.PostJettyRwWithPermit"), 0u);
    EXPECT_EQ(resource.wrTokenBucket_->Outstanding(), 0u);
    EXPECT_TRUE(observed.expired());
    EXPECT_FALSE(
        jetty->HasExpiredWr(std::chrono::steady_clock::now() + std::chrono::hours(1), std::chrono::milliseconds(1)));
    EXPECT_TRUE(jetty->IsValid());
}

TEST(UrmaSendJettyFaultTest, PartialPostReturnsOnlyUnacceptedSuffixCredits)
{
    auto &manager = UrmaManager::Instance();
    ASSERT_TRUE(InitManagerForFaultTest(manager, 3).IsOk());
    auto &resource = *manager.urmaResource_;
    ASSERT_TRUE(WaitForIdleSendLane(resource));
    std::shared_ptr<UrmaJetty> jetty;
    ASSERT_TRUE(resource.AcquireJetty(jetty).IsOk());
    Raii restore([&] {
        jetty->wrTokens_.ReleaseAfterQuiescence();
        resource.ReleaseJetty(jetty);
    });
    urma_jfs_wr_t chain[3]{};
    urma_target_jetty_t invalidTarget{};
    for (size_t i = 0; i < 3; ++i) {
        chain[i].user_ctx = manager.GenerateReqId();
        chain[i].next = i == 2 ? nullptr : &chain[i + 1];
    }
    // The mock accepts an unbound WR as a no-op, then rejects the bound WR with missing SGEs.
    chain[1].tjetty = &invalidTarget;
    const auto result = resource.PostSendWrWithAdmissionRetry(jetty, chain, 3, {});
    EXPECT_EQ(result.status.GetCode(), K_URMA_ERROR);
    EXPECT_EQ(result.submittedCount, 1u);
    EXPECT_EQ(resource.wrTokenBucket_->Outstanding(), 1u);
    EXPECT_FALSE(jetty->CompleteWr(chain[1].user_ctx));
    EXPECT_FALSE(jetty->CompleteWr(chain[2].user_ctx));
    EXPECT_TRUE(jetty->CompleteWr(chain[0].user_ctx));
    EXPECT_EQ(resource.wrTokenBucket_->Outstanding(), 0u);
}

TEST(UrmaSendJettyFaultTest, CompletionReturnsCreditOnceAfterEventDeletion)
{
    auto &manager = UrmaManager::Instance();
    ASSERT_TRUE(InitManagerForFaultTest(manager).IsOk());
    auto &resource = *manager.urmaResource_;
    ASSERT_TRUE(WaitForIdleSendLane(resource));
    std::shared_ptr<UrmaJetty> jetty;
    ASSERT_TRUE(resource.AcquireJetty(jetty).IsOk());
    Raii release([&] { resource.ReleaseJetty(jetty); });
    WrTokenBucket bucket(1);
    WrToken token;
    uint64_t waited = 0;
    const auto now = std::chrono::steady_clock::now();
    const auto requestId = manager.GenerateReqId();
    ASSERT_TRUE(bucket.Acquire(1, 0, now + std::chrono::seconds(1), token, waited).IsOk());
    ASSERT_TRUE(jetty->TrackWr(requestId, std::move(token), now).IsOk());
    auto connection = MakeTestConnection();
    auto lane = std::make_shared<UrmaSendLaneLease>(jetty, requestId, connection);
    ASSERT_TRUE(
        manager.CreateEvent(requestId, connection, lane, "fault-test", 1, UrmaEvent::OperationType::WRITE, nullptr)
            .IsOk());
    std::shared_ptr<UrmaEvent> event;
    ASSERT_TRUE(manager.GetEvent(requestId, event).IsOk());
    manager.DeleteEvent(requestId);
    EXPECT_EQ(manager.GetEvent(requestId, event).GetCode(), K_NOT_FOUND);
    EXPECT_EQ(bucket.Outstanding(), 1u);
    urma_cr_t completion{};
    completion.local_id = jetty->GetJettyId();
    completion.user_ctx = requestId;
    completion.status = URMA_CR_SUCCESS;
    std::unordered_set<uint64_t> successes;
    std::unordered_map<uint64_t, int> failures;
    ASSERT_TRUE(manager.CheckCompletionRecordStatus(&completion, 1, successes, failures).IsOk());
    EXPECT_EQ(bucket.Outstanding(), 0u);
    ASSERT_TRUE(manager.CheckCompletionRecordStatus(&completion, 1, successes, failures).IsOk());
    EXPECT_EQ(bucket.Outstanding(), 0u);
}

TEST(UrmaSendJettyFaultTest, MissingBadWrPreservesAllPotentiallyAcceptedCredits)
{
    auto &manager = UrmaManager::Instance();
    ASSERT_TRUE(InitManagerForFaultTest(manager, 2).IsOk());
    auto &resource = *manager.urmaResource_;
    ASSERT_TRUE(WaitForIdleSendLane(resource));
    std::shared_ptr<UrmaJetty> jetty;
    ASSERT_TRUE(resource.AcquireJetty(jetty).IsOk());
    Raii restore([&] {
        (void)inject::Clear("UrmaResource.PostSendWr.DropBadWr");
        jetty->wrTokens_.ReleaseAfterQuiescence();
        resource.ReleaseJetty(jetty);
    });
    urma_jfs_wr_t first{};
    urma_jfs_wr_t second{};
    urma_target_jetty_t invalidTarget{};
    first.user_ctx = manager.GenerateReqId();
    first.next = &second;
    second.user_ctx = manager.GenerateReqId();
    second.tjetty = &invalidTarget;
    ASSERT_TRUE(inject::Set("UrmaResource.PostSendWr.DropBadWr", "call()").IsOk());
    const auto result = resource.PostSendWrWithAdmissionRetry(jetty, &first, 2, {});
    EXPECT_EQ(result.status.GetCode(), K_URMA_ERROR);
    EXPECT_EQ(result.submittedCount, 2u);
    EXPECT_EQ(resource.wrTokenBucket_->Outstanding(), 2u);
}

TEST(UrmaSendJettyFaultTest, BackgroundRecoveryReturnsCreditsWithoutNewTraffic)
{
    auto &manager = UrmaManager::Instance();
    ASSERT_TRUE(InitManagerForFaultTest(manager).IsOk());
    auto &resource = *manager.urmaResource_;
    ASSERT_TRUE(WaitForIdleSendLane(resource));
    std::shared_ptr<UrmaJetty> jetty;
    ASSERT_TRUE(resource.AcquireJetty(jetty).IsOk());
    WrTokenBucket bucket(1);
    WrToken token;
    uint64_t waited = 0;
    const auto now = std::chrono::steady_clock::now();
    ASSERT_TRUE(bucket.Acquire(1, 0, now + std::chrono::seconds(1), token, waited).IsOk());
    ASSERT_TRUE(jetty->TrackWr(manager.GenerateReqId(), std::move(token), now - std::chrono::seconds(6)).IsOk());
    ASSERT_TRUE(WaitUntil([&] { return bucket.Outstanding() == 0; }, std::chrono::seconds(2)));
    EXPECT_EQ(jetty->GetLifecycleState(), UrmaJetty::LifecycleState::DESTROYED);
    EXPECT_TRUE(WaitForIdleSendLane(resource));
}

TEST(UrmaSendJettyFaultTest, PipelineRequestCannotBypassWrAdmission)
{
    auto &manager = UrmaManager::Instance();
    ASSERT_TRUE(InitManagerForFaultTest(manager).IsOk());
    UrmaRemoteAddrPb remote;
    remote.set_pipeline_rh2d_req_id(1);
    std::vector<uint64_t> events;
    const auto result =
        manager.UrmaWritePayload(remote, 0, 0, 0, 0, 1, 0, INVALID_CHIP_ID, INVALID_CHIP_ID, false, events);
    EXPECT_EQ(result.GetCode(), K_NOT_SUPPORTED);
    EXPECT_TRUE(events.empty());
}

TEST(UrmaSendJettyFaultTest, PipelineH2dSoftDisablesWrAdmission)
{
    auto &manager = UrmaManager::Instance();
    const auto savedH2d = FLAGS_enable_pipeline_h2d;
    Raii restoreH2d([&] { FLAGS_enable_pipeline_h2d = savedH2d; });
    FLAGS_enable_pipeline_h2d = true;
    const auto status = InitManagerForFaultTest(manager, 100);
    EXPECT_TRUE(status.IsOk());
    EXPECT_EQ(manager.urmaResource_->WrTokenCapacity(), 0u);
}
#endif

TEST(UrmaSendJettyFaultTest, TimedOutWriteRetainsEventButReleasesWaiterForLateCqe4)
{
    constexpr uint64_t kRequestId = 1001;
    constexpr uint64_t kOwnerToken = 77;
    auto observer = std::make_shared<RecordingLateCompletionObserver>();
    auto waiter = std::make_shared<EventWaiter>();
    std::weak_ptr<EventWaiter> waiterLifetime = waiter;
    UrmaLateCompletionContext context{ observer, kOwnerToken };
    auto event = std::make_shared<UrmaEvent>(kRequestId, nullptr, "127.0.0.1:29100", "remote-instance", 4096,
                                             UrmaEvent::OperationType::WRITE, nullptr, waiter, context);
    waiter.reset();
    bool retained = false;

    const auto timeout = event->WaitFor(std::chrono::milliseconds(0), nullptr, [&retained] { retained = true; });

    EXPECT_EQ(timeout.GetCode(), K_URMA_WAIT_TIMEOUT);
    EXPECT_TRUE(retained);
    EXPECT_TRUE(event->IsTimedOutRetained());
    EXPECT_TRUE(waiterLifetime.expired());
    event->SetFailed(URMA_PORT_UNAVAILABLE_STATUS);
    EXPECT_EQ(event->NotifyAllAndGetDisposition(), UrmaEvent::CompletionDisposition::RETAINED_TIMEOUT);
    UrmaManager::DispatchLateCompletion(event, URMA_PORT_UNAVAILABLE_STATUS);
    ASSERT_TRUE(observer->observed.has_value());
    EXPECT_EQ(observer->observed->requestId, kRequestId);
    EXPECT_EQ(observer->observed->cqeStatus, URMA_PORT_UNAVAILABLE_STATUS);
    EXPECT_EQ(observer->observed->remoteAddress, "127.0.0.1:29100");
    EXPECT_EQ(observer->observedOwnerToken, kOwnerToken);
    EXPECT_EQ(observer->observedPeerToken, 0U);
}

TEST(UrmaSendJettyFaultTest, TimedOutWriteDispatchesLateCqe9WithPeerFence)
{
    constexpr uint64_t kRequestId = 1008;
    constexpr uint64_t kOwnerToken = 78;
    constexpr uint64_t kPeerToken = 91;
    auto observer = std::make_shared<RecordingLateCompletionObserver>();
    UrmaLateCompletionContext context{ observer, kOwnerToken, kPeerToken };
    auto event = std::make_shared<UrmaEvent>(kRequestId, nullptr, "127.0.0.1:29101", "remote-instance", 4096,
                                             UrmaEvent::OperationType::WRITE, nullptr, nullptr, context);
    bool retained = false;

    const auto timeout =
        event->WaitFor(std::chrono::milliseconds(0), nullptr, [&retained] { retained = true; });

    EXPECT_EQ(timeout.GetCode(), K_URMA_WAIT_TIMEOUT);
    EXPECT_TRUE(retained);
    EXPECT_TRUE(event->IsTimedOutRetained());
    event->SetFailed(URMA_REMOTE_ACK_TIMEOUT_STATUS);
    EXPECT_EQ(event->NotifyAllAndGetDisposition(), UrmaEvent::CompletionDisposition::RETAINED_TIMEOUT);
    UrmaManager::DispatchLateCompletion(event, URMA_REMOTE_ACK_TIMEOUT_STATUS);

    ASSERT_TRUE(observer->observed.has_value());
    EXPECT_EQ(observer->observed->cqeStatus, URMA_REMOTE_ACK_TIMEOUT_STATUS);
    EXPECT_EQ(observer->observedOwnerToken, kOwnerToken);
    EXPECT_EQ(observer->observedPeerToken, kPeerToken);
}

TEST(UrmaSendJettyFaultTest, ImmediateCqe9DispatchHonorsContextOptInAndRunsOnce)
{
    for (const bool optIn : { false, true }) {
        constexpr uint64_t PEER_TOKEN = 92;
        auto observer = std::make_shared<RecordingLateCompletionObserver>();
        UrmaLateCompletionContext context{ observer, 79, PEER_TOKEN, optIn };
        auto event = std::make_shared<UrmaEvent>(1009 + optIn, nullptr, "127.0.0.1:29102",
                                                 "remote-instance", 4096, UrmaEvent::OperationType::WRITE,
                                                 nullptr, nullptr, context);
        event->SetFailed(URMA_REMOTE_ACK_TIMEOUT_STATUS);
        const auto disposition = event->NotifyAllAndGetDisposition();
        ASSERT_EQ(disposition, UrmaEvent::CompletionDisposition::WAKE_WAITER);

        UrmaManager::DispatchObservedCompletion(event, URMA_REMOTE_ACK_TIMEOUT_STATUS, disposition, false);
        UrmaManager::DispatchObservedCompletion(event, URMA_REMOTE_ACK_TIMEOUT_STATUS,
                                                event->NotifyAllAndGetDisposition(), false);

        EXPECT_EQ(observer->observationCount, optIn ? 1U : 0U);
        if (optIn) {
            ASSERT_TRUE(observer->observed.has_value());
            EXPECT_EQ(observer->observedPeerToken, PEER_TOKEN);
        }
    }
}

TEST(UrmaSendJettyFaultTest, TimedOutWriteWithoutManagerRegistrationIsDiscarded)
{
    constexpr uint64_t kRequestId = 1004;
    auto observer = std::make_shared<RecordingLateCompletionObserver>();
    UrmaLateCompletionContext context{ observer, 1 };
    auto event = std::make_shared<UrmaEvent>(kRequestId, nullptr, "127.0.0.1:29100", "remote-instance", 4096,
                                             UrmaEvent::OperationType::WRITE, nullptr, nullptr, context);

    const auto timeout = event->WaitFor(std::chrono::milliseconds(0));

    EXPECT_EQ(timeout.GetCode(), K_URMA_WAIT_TIMEOUT);
    EXPECT_FALSE(event->IsTimedOutRetained());
    EXPECT_EQ(event->NotifyAllAndGetDisposition(), UrmaEvent::CompletionDisposition::DISCARDED_TIMEOUT);
}

TEST(UrmaSendJettyFaultTest, EventWaitSupportsBthreadWaiterAndPthreadNotifier)
{
    constexpr uint64_t kRequestId = 1002;
    constexpr auto notifyDelay = std::chrono::milliseconds(10);
    struct WaitArgs {
        std::shared_ptr<UrmaEvent> event;
        std::atomic<bool> started{ false };
        Status status = Status::OK();
    };

    WaitArgs args{ std::make_shared<UrmaEvent>(kRequestId, nullptr, "fault-test", "fault-test", 0,
                                                UrmaEvent::OperationType::WRITE, nullptr) };
    bthread_t tid;
    auto waitEvent = [](void *arg) -> void * {
        auto *waitArgs = static_cast<WaitArgs *>(arg);
        waitArgs->started.store(true, std::memory_order_release);
        waitArgs->status = waitArgs->event->WaitFor(kBthreadEventWaitTimeout);
        return nullptr;
    };
    ASSERT_EQ(bthread_start_background(&tid, nullptr, waitEvent, &args), 0);
    const bool waitStarted = WaitUntil(
        [&args] { return args.started.load(std::memory_order_acquire); }, kBthreadEventWaitTimeout);
    if (waitStarted) {
        std::this_thread::sleep_for(notifyDelay);
        std::thread notifier([&args] {
            args.event->SetFailed(kNonRecoverableCqeStatus);
            args.event->NotifyAll();
        });
        notifier.join();
    } else {
        args.event->NotifyAll();
    }
    const int joinRc = bthread_join(tid, nullptr);

    ASSERT_TRUE(waitStarted);
    ASSERT_EQ(joinRc, 0);
    ASSERT_TRUE(args.status.IsOk()) << args.status.ToString();
    EXPECT_TRUE(args.event->IsFailed());
    EXPECT_EQ(args.event->GetStatusCode(), kNonRecoverableCqeStatus);
    const auto trace = args.event->GetWriteTrace();
    EXPECT_GT(trace.notifyUs, 0U);
    EXPECT_GE(trace.awakeUs, trace.notifyUs);
    EXPECT_EQ(trace.awakeUs, trace.observedUs);
    EXPECT_TRUE(trace.waitedForNotification);
    EXPECT_FALSE(trace.preCompletedBeforeWait);
    EXPECT_FALSE(trace.wokenByPreviousEvent);
    EXPECT_EQ(args.event->GetWakeSchedLatencyUs(), args.event->GetCompletionObservationLatencyUs());
}

TEST(UrmaSendJettyFaultTest, SequentialWaitReusesPreviousWakeLatencyForPreCompletedEvent)
{
    constexpr uint64_t kFirstRequestId = 1004;
    constexpr uint64_t kSecondRequestId = 1005;
    auto firstEvent = std::make_shared<UrmaEvent>(kFirstRequestId, nullptr, "fault-test", "fault-test", 0,
                                                  UrmaEvent::OperationType::WRITE, nullptr);
    auto secondEvent = std::make_shared<UrmaEvent>(kSecondRequestId, nullptr, "fault-test", "fault-test", 0,
                                                   UrmaEvent::OperationType::WRITE, nullptr);
    firstEvent->SetWriteChunkInfo(1, 2);
    secondEvent->SetWriteChunkInfo(2, 2);
    const auto nowUs = static_cast<uint64_t>(GetSteadyClockTimeStampUs());
    ASSERT_GT(nowUs, 2000U);
    PrimeCompletedEvent(secondEvent, nowUs - 2000);
    PrimeCompletedEvent(firstEvent, nowUs - 1000);
    UrmaSequentialWaitContext waitContext;
    RecordEventObservation(firstEvent, true, waitContext);
    RecordEventObservation(secondEvent, false, waitContext);

    const auto firstTrace = firstEvent->GetWriteTrace();
    const auto secondTrace = secondEvent->GetWriteTrace();
    const auto firstWakeSchedLatencyUs = firstEvent->GetWakeSchedLatencyUs();
    EXPECT_TRUE(firstTrace.waitedForNotification);
    EXPECT_FALSE(firstTrace.preCompletedBeforeWait);
    EXPECT_FALSE(firstTrace.wokenByPreviousEvent);
    EXPECT_FALSE(firstTrace.eventProcessingAndWaitLatencyValid);
    EXPECT_FALSE(secondTrace.waitedForNotification);
    EXPECT_TRUE(secondTrace.preCompletedBeforeWait);
    EXPECT_TRUE(secondTrace.wokenByPreviousEvent);
    EXPECT_TRUE(secondTrace.eventProcessingAndWaitLatencyValid);
    EXPECT_EQ(secondEvent->GetWakeSchedLatencyUs(), firstWakeSchedLatencyUs);
    EXPECT_EQ(secondTrace.awakeUs, secondTrace.notifyUs);
    EXPECT_EQ(secondEvent->GetEventProcessingAndWaitLatencyUs(),
              secondEvent->GetCompletionObservationLatencyUs() - firstWakeSchedLatencyUs);
}

TEST(UrmaSendJettyFaultTest, GroupEventProcessingClampsOverlappingWakeLatencies)
{
    auto firstEvent = std::make_shared<UrmaEvent>(1006, nullptr, "fault-test", "fault-test", 0,
                                                  UrmaEvent::OperationType::WRITE, nullptr);
    auto secondEvent = std::make_shared<UrmaEvent>(1007, nullptr, "fault-test", "fault-test", 0,
                                                   UrmaEvent::OperationType::WRITE, nullptr);
    firstEvent->SetWriteChunkInfo(1, 2);
    secondEvent->SetWriteChunkInfo(2, 2);
    const auto nowUs = static_cast<uint64_t>(GetSteadyClockTimeStampUs());
    ASSERT_GT(nowUs, 1000U);
    const auto firstNotifyUs = nowUs - 1000;
    PrimeCompletedEvent(firstEvent, firstNotifyUs);
    UrmaSequentialWaitContext waitContext;
    RecordEventObservation(firstEvent, true, waitContext);
    const auto firstTrace = firstEvent->GetWriteTrace();
    ASSERT_GT(firstTrace.observedUs, 100U);
    PrimeCompletedEvent(secondEvent, firstTrace.observedUs - 100);
    RecordEventObservation(secondEvent, true, waitContext);

    const auto secondTrace = secondEvent->GetWriteTrace();
    const auto firstWakeSchedLatencyUs = firstEvent->GetWakeSchedLatencyUs();
    const auto secondWakeSchedLatencyUs = secondEvent->GetWakeSchedLatencyUs();
    EXPECT_GT(firstWakeSchedLatencyUs, 0U);
    EXPECT_GT(secondWakeSchedLatencyUs, 0U);
    EXPECT_TRUE(firstTrace.waitedForNotification);
    EXPECT_TRUE(secondTrace.waitedForNotification);
    EXPECT_FALSE(secondTrace.preCompletedBeforeWait);
    EXPECT_FALSE(secondTrace.wokenByPreviousEvent);
    EXPECT_TRUE(secondTrace.eventProcessingAndWaitLatencyValid);
    EXPECT_EQ(waitContext.totalActualWakeSchedLatencyUs, firstWakeSchedLatencyUs + secondWakeSchedLatencyUs);
    EXPECT_LT(secondTrace.observedUs - firstTrace.notifyUs, firstWakeSchedLatencyUs + secondWakeSchedLatencyUs);
    EXPECT_EQ(secondEvent->GetEventProcessingAndWaitLatencyUs(), 0u);
}

TEST(UrmaSendJettyFaultTest, EventWaitTimeoutPreservesUrmaStatus)
{
    constexpr uint64_t kRequestId = 1003;
    struct WaitArgs {
        std::shared_ptr<UrmaEvent> event;
        Status status = Status::OK();
        std::chrono::steady_clock::duration elapsed{};
    } args{ std::make_shared<UrmaEvent>(kRequestId, nullptr, "fault-test", "fault-test", 0,
                                        UrmaEvent::OperationType::WRITE, nullptr) };

    bthread_t tid;
    auto waitEvent = [](void *arg) -> void * {
        auto *waitArgs = static_cast<WaitArgs *>(arg);
        const auto start = std::chrono::steady_clock::now();
        waitArgs->status = waitArgs->event->WaitFor(kEventCompletionTimeout);
        waitArgs->elapsed = std::chrono::steady_clock::now() - start;
        return nullptr;
    };
    ASSERT_EQ(bthread_start_background(&tid, nullptr, waitEvent, &args), 0);
    ASSERT_EQ(bthread_join(tid, nullptr), 0);

    EXPECT_EQ(args.status.GetCode(), K_URMA_WAIT_TIMEOUT);
    EXPECT_GE(args.elapsed, kEventCompletionTimeout);
    EXPECT_LT(args.elapsed, kBthreadEventWaitTimeout);
}

TEST(UrmaSendJettyFaultTest, PoolExhaustionReturnsUrmaBackpressureFromManagerAcquirePath)
{
    if (!IsUrmaFaultTestEnvAvailable()) {
        GTEST_SKIP() << "URMA environment test requires DS_URMA_DEV_NAME and a usable local URMA device.";
    }

    auto &manager = UrmaManager::Instance();
    ASSERT_TRUE(InitManagerForFaultTest(manager).IsOk());
    auto &resource = *manager.urmaResource_;
    ASSERT_TRUE(WaitForIdleSendLane(resource));

    std::shared_ptr<UrmaJetty> heldJetty;
    ASSERT_TRUE(resource.AcquireJetty(heldJetty).IsOk());
    std::shared_ptr<UrmaJetty> unavailableJetty;
    urma_target_jetty_t *targetJetty = nullptr;
    const auto status = manager.AcquireSendLaneFromConnection(MakeTestConnection(), unavailableJetty, targetJetty);
    EXPECT_EQ(status.GetCode(), K_URMA_TRY_AGAIN);
    ExpectStatusContains(status, { "srcAddress=", "targetAddress=127.0.0.1:29100",
                                   "remoteInstanceId=urma-send-jetty-fault-test" });
    EXPECT_EQ(unavailableJetty, nullptr);
    EXPECT_EQ(targetJetty, nullptr);
    resource.ReleaseJetty(heldJetty);
}

TEST(UrmaSendJettyFaultTest, CqeErrorRetiresAndRefillsJetty)
{
    if (!IsUrmaFaultTestEnvAvailable()) {
        GTEST_SKIP() << "URMA environment test requires DS_URMA_DEV_NAME and a usable local URMA device.";
    }

    auto &manager = UrmaManager::Instance();
    ASSERT_TRUE(InitManagerForFaultTest(manager).IsOk());
    auto &resource = *manager.urmaResource_;
    ASSERT_TRUE(WaitForIdleSendLane(resource));

    std::shared_ptr<UrmaJetty> failedJetty;
    ASSERT_TRUE(resource.AcquireJetty(failedJetty).IsOk());
    urma_cr_t completion{};
    completion.status = static_cast<urma_cr_status_t>(kRecoverableCqeStatus);
    completion.user_ctx = 1001;
    completion.local_id = failedJetty->GetJettyId();
    std::unordered_set<uint64_t> completedRequests;
    std::unordered_map<uint64_t, int> failedRequests;

    // This is a synthetic CR delivered to the real completion handler. It reaches the status policy, registry lookup,
    // RetireJetty, and asynchronous refill path without requiring a device-level data corruption fault.
    const auto status = manager.CheckCompletionRecordStatus(&completion, 1, completedRequests, failedRequests);
    EXPECT_EQ(status.GetCode(), K_URMA_ERROR);
    EXPECT_TRUE(completedRequests.empty());
    ASSERT_EQ(failedRequests.size(), 1u);
    EXPECT_EQ(failedRequests[completion.user_ctx], kRecoverableCqeStatus);
    EXPECT_FALSE(failedJetty->IsValid());
    resource.ReleaseJetty(failedJetty);
    ExpectReplacementAfterRetire(resource, failedJetty);
}

TEST(UrmaSendJettyFaultTest, RepeatedCqeStatus9RefillsWithoutExceedingUniqueJettyHeadroom)
{
    if (!IsUrmaFaultTestEnvAvailable()) {
        GTEST_SKIP() << "URMA environment test requires DS_URMA_DEV_NAME and a usable local URMA device.";
    }

    auto &manager = UrmaManager::Instance();
    ASSERT_TRUE(InitManagerForFaultTest(manager).IsOk());
    auto &resource = *manager.urmaResource_;
    ASSERT_TRUE(WaitForIdleSendLane(resource));

    constexpr uint32_t kFaultCount = 4;
    for (uint32_t i = 0; i < kFaultCount; ++i) {
        std::shared_ptr<UrmaJetty> failedJetty;
        ASSERT_TRUE(resource.AcquireJetty(failedJetty).IsOk());
        urma_cr_t completion{};
        completion.status = static_cast<urma_cr_status_t>(kRecoverableCqeStatus);
        completion.user_ctx = 2000 + i;
        completion.local_id = failedJetty->GetJettyId();
        std::unordered_set<uint64_t> completedRequests;
        std::unordered_map<uint64_t, int> failedRequests;

        EXPECT_EQ(manager.CheckCompletionRecordStatus(&completion, 1, completedRequests, failedRequests).GetCode(),
                  K_URMA_ERROR);
        EXPECT_FALSE(failedJetty->IsValid());
        resource.ReleaseJetty(failedJetty);
        ExpectReplacementAfterRetire(resource, failedJetty);
        // Count unique registry identities. The implementation now installs one pending-retire record
        // synchronously, so a retired Jetty is not double-counted as both "retiring" and "pending".
        EXPECT_LE(GetRegisteredJettyCount(resource),
                  FLAGS_urma_send_jetty_lane_pool_size + URMA_SEND_LANE_REFILL_HEADROOM);
    }
}

TEST(UrmaSendJettyFaultTest, PersistentCqeFailureKeepsBudgetAcrossConnectionGenerations)
{
    if (!IsUrmaFaultTestEnvAvailable()) {
        GTEST_SKIP() << "URMA fault test requires a usable device or URMA mock";
    }
    auto &manager = UrmaManager::Instance();
    ASSERT_TRUE(InitManagerForFaultTest(manager).IsOk());
    auto &resource = *manager.urmaResource_;
    const std::string key = "persistent-cqe-peer";
    Raii cleanup([&] { (void)manager.RemoveRemoteDevice(key); });
    auto connection = MakeTestConnection();
    auto install = [&](const std::shared_ptr<UrmaConnection> &current) {
        TbbUrmaConnectionMap::accessor accessor;
        manager.urmaConnectionMap_.insert(accessor, key);
        accessor->second = current;
    };
    install(connection);
    constexpr int64_t slotBudgetUs = 1000;
    constexpr uint32_t retireThreshold = 8;
    uint32_t retired = 0;
    auto failLane = [&] {
        ASSERT_TRUE(WaitForIdleSendLane(resource));
        ASSERT_TRUE(connection->AcquireInflightSlot(slotBudgetUs).IsOk());
        std::shared_ptr<UrmaJetty> jetty;
        ASSERT_TRUE(resource.AcquireJetty(jetty).IsOk());
        jetty->BindConnection(connection);
        constexpr uint64_t requestBase = 50000;
        const auto requestId = requestBase + retired;
        auto lane = std::make_shared<UrmaSendLaneLease>(jetty, requestId, connection);
        ASSERT_TRUE(resource.RegisterActiveSendLane(lane).IsOk());
        lane->AddWr();
        ASSERT_TRUE(resource.SealActiveSendLane(lane).IsOk());
        urma_cr_t completion{};
        completion.status = static_cast<urma_cr_status_t>(kRecoverableCqeStatus);
        completion.user_ctx = requestId;
        const auto jettyId = jetty->GetJettyId();
        completion.local_id = jettyId;
        std::unordered_set<uint64_t> completed;
        std::unordered_map<uint64_t, int> failed;
        EXPECT_EQ(manager.CheckCompletionRecordStatus(&completion, 1, completed, failed).GetCode(), K_URMA_ERROR);
        ASSERT_FALSE(jetty->IsValid());
        ASSERT_TRUE(resource.HandleFlushErrDone(jettyId).IsOk());
        ASSERT_TRUE(WaitUntil([&] {
            std::shared_ptr<UrmaJetty> registered;
            return resource.GetJettyById(jettyId, registered).IsError();
        }));
        ++retired;
    };
    for (uint32_t i = 0; i < retireThreshold; ++i) {
        ASSERT_NO_FATAL_FAILURE(failLane());
    }
    ASSERT_TRUE(connection->IsCircuitBroken());
    constexpr uint32_t recoveryGenerations = 2;
    for (uint32_t generation = 0; generation < recoveryGenerations; ++generation) {
        auto next = MakeTestConnection();
        EXPECT_EQ(next->PrepareReplacement(*connection).GetCode(), K_URMA_TRY_AGAIN);
        EXPECT_EQ(connection->AcquireInflightSlot(slotBudgetUs).GetCode(), K_URMA_TRY_AGAIN);
        ASSERT_TRUE(WaitForIdleSendLane(resource));
        UrmaJfrInfo healthyInfo;
        healthyInfo.uniqueInstanceId = "healthy-cqe-peer";
        auto healthy = std::make_shared<UrmaConnection>(nullptr, healthyInfo);
        ASSERT_TRUE(healthy->AcquireInflightSlot(slotBudgetUs).IsOk());
        std::shared_ptr<UrmaJetty> healthyJetty;
        ASSERT_TRUE(resource.AcquireJetty(healthyJetty).IsOk());
        resource.ReleaseJetty(healthyJetty);
        healthy->ReleaseInflightSlot();
        ASSERT_TRUE(WaitUntil([&] { return connection->CanReconnect(); }));
        ASSERT_TRUE(next->PrepareReplacement(*connection).IsOk());
        install(next);
        connection = std::move(next);
        ASSERT_NO_FATAL_FAILURE(failLane());
        EXPECT_TRUE(connection->IsCircuitBroken());
        EXPECT_FALSE(connection->CanReconnect());
        EXPECT_EQ(retired, retireThreshold + generation + 1);
    }
    ASSERT_TRUE(WaitForIdleSendLane(resource));
}

TEST(UrmaSendJettyFaultTest, NonRecoverableCqeDoesNotRecreateOrLeakLane)
{
    if (!IsUrmaFaultTestEnvAvailable()) {
        GTEST_SKIP() << "URMA environment test requires DS_URMA_DEV_NAME and a usable local URMA device.";
    }

    auto &manager = UrmaManager::Instance();
    ASSERT_TRUE(InitManagerForFaultTest(manager).IsOk());
    auto &resource = *manager.urmaResource_;
    ASSERT_TRUE(WaitForIdleSendLane(resource));

    std::shared_ptr<UrmaJetty> jetty;
    ASSERT_TRUE(resource.AcquireJetty(jetty).IsOk());
    const auto registryCount = GetRegisteredJettyCount(resource);
    auto lease = std::make_shared<UrmaSendLaneLease>(jetty);
    ASSERT_TRUE(resource.RegisterActiveSendLane(lease).IsOk());
    constexpr uint64_t kRequestId = 3001;
    ASSERT_TRUE(manager.CreateEvent(kRequestId, MakeTestConnection(), lease, "non-recoverable-cqe", 0,
                                    UrmaEvent::OperationType::WRITE, nullptr)
                    .IsOk());
    lease->AddWr();
    ASSERT_TRUE(manager.SealSendLaneLease(lease).IsOk());

    urma_cr_t completion{};
    completion.status = static_cast<urma_cr_status_t>(kNonRecoverableCqeStatus);
    completion.user_ctx = kRequestId;
    completion.local_id = jetty->GetJettyId();
    std::unordered_set<uint64_t> completedRequests;
    std::unordered_map<uint64_t, int> failedRequests;

    EXPECT_EQ(manager.CheckCompletionRecordStatus(&completion, 1, completedRequests, failedRequests).GetCode(),
              K_URMA_ERROR);
    const auto failedIt = failedRequests.find(kRequestId);
    EXPECT_NE(failedIt, failedRequests.end());
    if (failedIt != failedRequests.end()) {
        EXPECT_EQ(failedIt->second, kNonRecoverableCqeStatus);
    }
    EXPECT_TRUE(jetty->IsValid());
    EXPECT_EQ(GetRegisteredJettyCount(resource), registryCount);

    // CheckCompletionRecordStatus already settles the transport lane from local_id. Avoid racing the running server
    // event thread's single-owner finished/failed sets and drive only the remaining business-notify sequence directly.
    std::shared_ptr<UrmaEvent> event;
    ASSERT_TRUE(manager.GetEvent(kRequestId, event).IsOk());
    event->SetFailed(kNonRecoverableCqeStatus);
    event->NotifyAll();
    EXPECT_EQ(manager.WaitToFinish(kRequestId, 1).GetCode(), K_URMA_ERROR);

    ASSERT_TRUE(WaitForIdleSendLane(resource));
    std::shared_ptr<UrmaJetty> reacquired;
    ASSERT_TRUE(resource.AcquireJetty(reacquired).IsOk());
    EXPECT_EQ(reacquired.get(), jetty.get());
    resource.ReleaseJetty(reacquired);
}

TEST(UrmaSendJettyFaultTest, WaitToFinishReturnsRawCqeStatus)
{
    auto &manager = UrmaManager::Instance();
    constexpr uint64_t kRequestId = 1003;
    auto event = std::make_shared<UrmaEvent>(kRequestId, nullptr, "fault-test", "fault-test", 0,
                                             UrmaEvent::OperationType::WRITE, nullptr);
    // Deliberately bypass CreateEvent: this focused unit verifies raw CQE propagation without requiring a live
    // URMA connection, Jetty, or send-lane lease. Production-path event creation is covered by the lane tests above.
    TbbEventMap::accessor accessor;
    ASSERT_TRUE(manager.tbbEventMap_.insert(accessor, kRequestId));
    accessor->second = event;
    accessor.release();
    event->SetFailed(4);
    event->NotifyAll();
    UrmaWriteFailure failure;

    const auto status = manager.WaitToFinish(kRequestId, 1000, &failure);

    EXPECT_EQ(status.GetCode(), K_URMA_ERROR);
    EXPECT_FALSE(failure.providerStatus.has_value());
    ASSERT_TRUE(failure.cqeStatus.has_value());
    EXPECT_EQ(*failure.cqeStatus, 4);
}

TEST(UrmaSendJettyFaultTest, CleanupWaitPreservesEarlierCqe4WithLaterPostFailure)
{
    const bool originalEnableUrma = FLAGS_enable_urma;
    Raii restoreEnableUrma([originalEnableUrma] { FLAGS_enable_urma = originalEnableUrma; });
    FLAGS_enable_urma = true;
    auto &manager = UrmaManager::Instance();
    constexpr uint64_t kRequestId = 1004;
    auto event = std::make_shared<UrmaEvent>(kRequestId, nullptr, "fault-test", "fault-test", 0,
                                             UrmaEvent::OperationType::WRITE, nullptr);
    // As above, direct insertion isolates failure aggregation from hardware-backed event creation.
    TbbEventMap::accessor accessor;
    ASSERT_TRUE(manager.tbbEventMap_.insert(accessor, kRequestId));
    accessor->second = event;
    accessor.release();
    event->SetFailed(4);
    event->NotifyAll();
    UrmaWriteFailure failure{ .providerStatus = 5, .cqeStatus = std::nullopt };
    std::vector<uint64_t> eventKeys{ kRequestId };
    auto remainingTime = []() { return 1000; };
    auto preserveError = [](Status &status) { return status; };

    const auto status = WaitFastTransportEventWithFailure(eventKeys, remainingTime, preserveError, &failure);

    EXPECT_EQ(status.GetCode(), K_URMA_ERROR);
    ASSERT_TRUE(failure.providerStatus.has_value());
    EXPECT_EQ(*failure.providerStatus, 5);
    ASSERT_TRUE(failure.cqeStatus.has_value());
    EXPECT_EQ(*failure.cqeStatus, 4);
}

TEST(UrmaSendJettyFaultTest, AsyncJettyErrorRetiresAndRefillsJetty)
{
    if (!IsUrmaFaultTestEnvAvailable()) {
        GTEST_SKIP() << "URMA environment test requires DS_URMA_DEV_NAME and a usable local URMA device.";
    }

    auto &manager = UrmaManager::Instance();
    ASSERT_TRUE(InitManagerForFaultTest(manager).IsOk());
    auto &resource = *manager.urmaResource_;
    ASSERT_TRUE(WaitForIdleSendLane(resource));

    std::shared_ptr<UrmaJetty> failedJetty;
    ASSERT_TRUE(resource.AcquireJetty(failedJetty).IsOk());
    urma_async_event_t asyncEvent{};
    asyncEvent.event_type = URMA_EVENT_JETTY_ERR;
    asyncEvent.element.jetty = failedJetty->Raw();

    // Route a real Jetty through the async-event dispatcher instead of directly calling UrmaResource::RetireJetty.
    ASSERT_TRUE(manager.aeHandler_.HandleUrmaAsyncEvent(asyncEvent).IsOk());
    EXPECT_FALSE(failedJetty->IsValid());
    resource.ReleaseJetty(failedJetty);
    ExpectReplacementAfterRetire(resource, failedJetty);
}

TEST(UrmaSendJettyFaultTest, InFlightWaitTimeoutStatusIncludesPeerContext)
{
    if (!IsUrmaFaultTestEnvAvailable()) {
        GTEST_SKIP() << "URMA environment test requires DS_URMA_DEV_NAME and a usable local URMA device.";
    }

    auto &manager = UrmaManager::Instance();
    ASSERT_TRUE(InitManagerForFaultTest(manager).IsOk());
    auto &resource = *manager.urmaResource_;
    ASSERT_TRUE(WaitForIdleSendLane(resource));

    std::shared_ptr<UrmaJetty> timedOutJetty;
    ASSERT_TRUE(resource.AcquireJetty(timedOutJetty).IsOk());
    Raii cleanup([&resource, &timedOutJetty] {
        if (timedOutJetty != nullptr) {
            (void)resource.RetireActiveSendLane(timedOutJetty->GetJettyId());
            resource.ReleaseJetty(timedOutJetty);
        }
    });
    constexpr uint64_t kRequestId = 1003;
    constexpr uint64_t kDataSize = 4096;
    auto lease = std::make_shared<UrmaSendLaneLease>(timedOutJetty, kRequestId);
    ASSERT_TRUE(resource.RegisterActiveSendLane(lease).IsOk());
    lease->AddWr();
    ASSERT_TRUE(resource.SealActiveSendLane(lease).IsOk());
    ASSERT_TRUE(manager.CreateEvent(kRequestId, MakeTestConnection(), lease, "127.0.0.1:29100", kDataSize,
                                    UrmaEvent::OperationType::WRITE, nullptr)
                    .IsOk());

    const auto status = manager.WaitToFinish(kRequestId, 0);
    EXPECT_EQ(status.GetCode(), K_URMA_WAIT_TIMEOUT);
    EXPECT_EQ(status.GetMsg().find("RPC deadline exceeded"), std::string::npos) << status.ToString();
    ExpectStatusContains(status, { "urma_request_id:1003", "srcAddress=", "targetAddress=127.0.0.1:29100",
                                   "dataSize=4096", "op=WRITE" });
    EXPECT_TRUE(timedOutJetty->IsValid());
    ASSERT_TRUE(WaitForIdleSendLane(resource));
    EXPECT_TRUE(lease->IsForceReleased());
    EXPECT_EQ(timedOutJetty->GetOrphanWrCount(), 1u);
    ASSERT_TRUE(resource.CompleteActiveSendLane(timedOutJetty->GetJettyId(), kRequestId, URMA_CR_SUCCESS).IsOk());
    EXPECT_EQ(timedOutJetty->GetOrphanWrCount(), 0u);
    timedOutJetty.reset();
}

TEST(UrmaSendJettyFaultTest, TimedOutLaneIsForceReleasedAndLateCqeDoesNotCompleteReplacementLane)
{
    if (!IsUrmaFaultTestEnvAvailable()) {
        GTEST_SKIP() << "URMA environment test requires DS_URMA_DEV_NAME and a usable local URMA device.";
    }

    auto &manager = UrmaManager::Instance();
    ASSERT_TRUE(InitManagerForFaultTest(manager).IsOk());
    auto &resource = *manager.urmaResource_;
    ASSERT_TRUE(WaitForIdleSendLane(resource));

    std::shared_ptr<UrmaJetty> jetty;
    ASSERT_TRUE(resource.AcquireJetty(jetty).IsOk());
    Raii cleanup([&resource, &jetty] {
        if (jetty != nullptr) {
            (void)resource.RetireActiveSendLane(jetty->GetJettyId());
            resource.ReleaseJetty(jetty);
        }
    });

    constexpr uint64_t kOldRequestId = 1000;
    auto oldLane = std::make_shared<UrmaSendLaneLease>(jetty, kOldRequestId);
    ASSERT_TRUE(resource.RegisterActiveSendLane(oldLane).IsOk());
    oldLane->AddWr();
    ASSERT_TRUE(resource.SealActiveSendLane(oldLane).IsOk());
    resource.ScheduleTimedOutSendLane(oldLane, kOldRequestId, "127.0.0.1:29100", "timed-out-peer");

    ASSERT_TRUE(WaitForIdleSendLane(resource));
    EXPECT_TRUE(oldLane->IsForceReleased());
    EXPECT_EQ(jetty->GetOrphanWrCount(), 1u);

    std::shared_ptr<UrmaJetty> reusedJetty;
    ASSERT_TRUE(resource.AcquireJetty(reusedJetty).IsOk());
    ASSERT_EQ(reusedJetty.get(), jetty.get());
    constexpr uint64_t kNewRequestId = 2000;
    auto newLane = std::make_shared<UrmaSendLaneLease>(reusedJetty, kNewRequestId);
    ASSERT_TRUE(resource.RegisterActiveSendLane(newLane).IsOk());
    newLane->AddWr();
    ASSERT_TRUE(resource.SealActiveSendLane(newLane).IsOk());

    ASSERT_TRUE(resource.CompleteActiveSendLane(jetty->GetJettyId(), kOldRequestId, URMA_CR_SUCCESS).IsOk());
    EXPECT_EQ(newLane->GetPendingWrCount(), 1u);
    EXPECT_EQ(jetty->GetOrphanWrCount(), 0u);
    ASSERT_TRUE(resource.CompleteActiveSendLane(jetty->GetJettyId(), kNewRequestId, URMA_CR_SUCCESS).IsOk());
    EXPECT_TRUE(WaitForIdleSendLane(resource));
    reusedJetty.reset();
    jetty.reset();
}

TEST(UrmaSendJettyFaultTest, TimeoutBeforeSealForceReleasesImmediatelyWhenSealArrives)
{
    if (!IsUrmaFaultTestEnvAvailable()) {
        GTEST_SKIP() << "URMA environment test requires DS_URMA_DEV_NAME and a usable local URMA device.";
    }

    auto &manager = UrmaManager::Instance();
    ASSERT_TRUE(InitManagerForFaultTest(manager).IsOk());
    auto &resource = *manager.urmaResource_;
    ASSERT_TRUE(WaitForIdleSendLane(resource));

    std::shared_ptr<UrmaJetty> jetty;
    ASSERT_TRUE(resource.AcquireJetty(jetty).IsOk());
    Raii cleanup([&resource, &jetty] {
        if (jetty != nullptr) {
            (void)resource.RetireActiveSendLane(jetty->GetJettyId());
            resource.ReleaseJetty(jetty);
        }
    });

    constexpr uint64_t kRequestId = 2500;
    auto lane = std::make_shared<UrmaSendLaneLease>(jetty, kRequestId);
    ASSERT_TRUE(resource.RegisterActiveSendLane(lane).IsOk());
    lane->AddWr();

    resource.ScheduleTimedOutSendLane(lane, kRequestId, "127.0.0.1:29100", "timeout-before-seal-peer");
    EXPECT_TRUE(lane->IsTimedOut());
    EXPECT_FALSE(lane->IsForceReleased());
    EXPECT_EQ(resource.GetSendJettyPoolStats().inUseCount, 1u);

    ASSERT_TRUE(resource.SealActiveSendLane(lane).IsOk());
    EXPECT_TRUE(lane->IsForceReleased());
    EXPECT_EQ(jetty->GetOrphanWrCount(), 1u);
    EXPECT_EQ(resource.GetSendJettyPoolStats().idleCount, 1u);
    ASSERT_TRUE(resource.CompleteActiveSendLane(jetty->GetJettyId(), kRequestId, URMA_CR_SUCCESS).IsOk());
    EXPECT_EQ(jetty->GetOrphanWrCount(), 0u);
    jetty.reset();
}

TEST(UrmaSendJettyFaultTest, OrphanWrWarningThresholdKeepsJettyReusable)
{
    if (!IsUrmaFaultTestEnvAvailable()) {
        GTEST_SKIP() << "URMA environment test requires DS_URMA_DEV_NAME and a usable local URMA device.";
    }

    auto &manager = UrmaManager::Instance();
    ASSERT_TRUE(InitManagerForFaultTest(manager).IsOk());
    auto &resource = *manager.urmaResource_;
    ASSERT_TRUE(WaitForIdleSendLane(resource));

    std::shared_ptr<UrmaJetty> jetty;
    ASSERT_TRUE(resource.AcquireJetty(jetty).IsOk());
    Raii cleanup([&resource, &jetty] {
        if (jetty != nullptr) {
            (void)resource.RetireActiveSendLane(jetty->GetJettyId());
            resource.ReleaseJetty(jetty);
        }
    });

    constexpr uint64_t kRequestId = 2800;
    constexpr uint32_t kOrphanWrs = kOrphanWrWarningThreshold + 1;
    auto lane = std::make_shared<UrmaSendLaneLease>(jetty, kRequestId);
    ASSERT_TRUE(resource.RegisterActiveSendLane(lane).IsOk());
    for (uint32_t i = 0; i < kOrphanWrs; ++i) {
        lane->AddWr();
    }
    ASSERT_TRUE(resource.SealActiveSendLane(lane).IsOk());
    resource.ScheduleTimedOutSendLane(lane, kRequestId, "127.0.0.1:29100", "orphan-warning-peer");

    EXPECT_TRUE(lane->IsForceReleased());
    EXPECT_TRUE(jetty->IsValid());
    EXPECT_EQ(jetty->GetOrphanWrCount(), kOrphanWrs);
    EXPECT_EQ(resource.GetSendJettyPoolStats().idleCount, 1u);
    for (uint32_t i = 0; i < kOrphanWrs; ++i) {
        ASSERT_TRUE(resource.CompleteActiveSendLane(jetty->GetJettyId(), kRequestId, URMA_CR_SUCCESS).IsOk());
    }
    EXPECT_EQ(jetty->GetOrphanWrCount(), 0u);
    jetty.reset();
}

TEST(UrmaSendJettyFaultTest, OrphanWrThresholdRetiresJettyAndTriggersRefill)
{
    if (!IsUrmaFaultTestEnvAvailable()) {
        GTEST_SKIP() << "URMA environment test requires DS_URMA_DEV_NAME and a usable local URMA device.";
    }

    auto &manager = UrmaManager::Instance();
    ASSERT_TRUE(InitManagerForFaultTest(manager).IsOk());
    auto &resource = *manager.urmaResource_;
    ASSERT_TRUE(WaitForIdleSendLane(resource));

    std::shared_ptr<UrmaJetty> jetty;
    ASSERT_TRUE(resource.AcquireJetty(jetty).IsOk());
    Raii cleanup([&resource, &jetty] {
        if (jetty != nullptr) {
            (void)resource.RetireActiveSendLane(jetty->GetJettyId());
            resource.ReleaseJetty(jetty);
        }
    });

    constexpr uint64_t kRequestId = 3000;
    auto lane = std::make_shared<UrmaSendLaneLease>(jetty, kRequestId);
    ASSERT_TRUE(resource.RegisterActiveSendLane(lane).IsOk());
    for (uint32_t i = 0; i < kOrphanWrRetireThreshold; ++i) {
        lane->AddWr();
    }
    ASSERT_TRUE(resource.SealActiveSendLane(lane).IsOk());
    resource.ScheduleTimedOutSendLane(lane, kRequestId, "127.0.0.1:29100", "orphan-threshold-peer");

    ASSERT_TRUE(WaitUntil([&jetty] { return !jetty->IsValid(); }));
    EXPECT_TRUE(lane->IsForceReleased());
    EXPECT_EQ(jetty->GetOrphanWrCount(), kOrphanWrRetireThreshold);
    ExpectReplacementAfterRetire(resource, jetty);
    jetty.reset();
}

TEST(UrmaSendJettyFaultTest, DeletedProviderHandleSkipsTimeoutJettyIdLookup)
{
    if (!IsUrmaFaultTestEnvAvailable()) {
        GTEST_SKIP() << "URMA environment test requires DS_URMA_DEV_NAME and a usable local URMA device.";
    }

    auto &manager = UrmaManager::Instance();
    ASSERT_TRUE(InitManagerForFaultTest(manager).IsOk());
    auto &resource = *manager.urmaResource_;
    ASSERT_TRUE(WaitForIdleSendLane(resource));

    std::shared_ptr<UrmaJetty> jetty;
    ASSERT_TRUE(resource.AcquireJetty(jetty).IsOk());
    Raii cleanup([&resource, &jetty] {
        if (jetty != nullptr) {
            (void)resource.RetireActiveSendLane(jetty->GetJettyId());
            resource.ReleaseJetty(jetty);
        }
    });

    constexpr uint64_t kRequestId = 3100;
    auto lane = std::make_shared<UrmaSendLaneLease>(jetty, kRequestId);
    ASSERT_TRUE(resource.RegisterActiveSendLane(lane).IsOk());
    lane->AddWr();
    ASSERT_TRUE(resource.SealActiveSendLane(lane).IsOk());
    ASSERT_NE(jetty->raw_, nullptr);

    // DeleteAfterFlush() clears raw_ while shared_ptr owners such as this lease may remain alive.
    // Run the injection in a child so the parent retains its provider handle for normal cleanup.
    // Before the fix this dereferences raw_ in GetJettyId() and terminates with SIGSEGV.
    ASSERT_EXIT(
        {
            jetty->raw_ = nullptr;
            resource.ScheduleTimedOutSendLane(lane, kRequestId, "127.0.0.1:29100", "deleted-provider-handle");
            std::_Exit(0);
        },
        ::testing::ExitedWithCode(0), "");
}

TEST(UrmaSendJettyFaultTest, RefillCreateFailuresKeepSurvivingLaneAndRecoverAutomatically)
{
    if (!IsUrmaFaultTestEnvAvailable()) {
        GTEST_SKIP() << "URMA environment test requires DS_URMA_DEV_NAME and a usable local URMA device.";
    }

    auto &manager = UrmaManager::Instance();
    ASSERT_TRUE(InitManagerForFaultTest(manager).IsOk());
    auto &resource = *manager.urmaResource_;
    ASSERT_TRUE(WaitForIdleSendLane(resource));

    bool poolExpanded = false;
    Raii restoreGlobalState([&resource, &poolExpanded] {
        (void)inject::Clear("urma.RefillCreateSendJetty");
        (void)inject::Clear("urma.SendJettyPoolRefillAdded");
        FLAGS_urma_send_jetty_lane_pool_size = 1;
        while (poolExpanded && resource.GetSendJettyPoolStats().poolSize > 1) {
            std::shared_ptr<UrmaJetty> extraLane;
            if (resource.AcquireJetty(extraLane).IsError()) {
                break;
            }
            (void)resource.RetireJetty(extraLane);
            resource.ReleaseJetty(extraLane);
        }
    });

    // The process-global fault manager starts with one lane for the earlier tests. Add a second real Jetty so this case
    // can prove that refill failures do not take an unrelated surviving lane out of service.
    FLAGS_urma_send_jetty_lane_pool_size = 2;
    std::shared_ptr<UrmaJetty> extraJetty;
    ASSERT_TRUE(resource.CreateJetty(extraJetty).IsOk());
    {
        std::lock_guard<std::mutex> lock(resource.jettyPoolMutex_);
        resource.sendJettyPool_.Add(extraJetty);
    }
    poolExpanded = true;
    ASSERT_TRUE(WaitUntil([&resource] {
        const auto stats = resource.GetSendJettyPoolStats();
        return stats.poolSize == 2 && stats.idleCount == 2 && stats.inUseCount == 0;
    }));

    constexpr uint64_t kInjectedCreateFailures = 3;
    ASSERT_TRUE(inject::Set("urma.RefillCreateSendJetty", "return(K_URMA_ERROR)").IsOk());
    ASSERT_TRUE(inject::Set("urma.SendJettyPoolRefillAdded", "call()").IsOk());
    std::shared_ptr<UrmaJetty> failedJetty;
    ASSERT_TRUE(resource.AcquireJetty(failedJetty).IsOk());
    ASSERT_TRUE(resource.RetireJetty(failedJetty).IsOk());
    resource.ReleaseJetty(failedJetty);

    ASSERT_TRUE(WaitUntil([] {
        return inject::GetExecuteCount("urma.RefillCreateSendJetty") >= kInjectedCreateFailures;
    })) << "refill did not retry the injected CreateJetty failures";
    const auto degradedStats = resource.GetSendJettyPoolStats();
    EXPECT_EQ(degradedStats.poolSize, 1U);
    EXPECT_EQ(degradedStats.idleCount, 1U);
    EXPECT_EQ(degradedStats.inUseCount, 0U);
    EXPECT_LE(GetRegisteredJettyCount(resource),
              FLAGS_urma_send_jetty_lane_pool_size + URMA_SEND_LANE_REFILL_HEADROOM);

    std::shared_ptr<UrmaJetty> survivingJetty;
    ASSERT_TRUE(resource.AcquireJetty(survivingJetty).IsOk());
    EXPECT_TRUE(survivingJetty->IsValid());
    EXPECT_NE(survivingJetty.get(), failedJetty.get());
    resource.ReleaseJetty(survivingJetty);

    // Removing the fault is sufficient: the background loop must retry without another retirement notification.
    ASSERT_TRUE(inject::Clear("urma.RefillCreateSendJetty").IsOk());
    ASSERT_TRUE(WaitUntil([] { return inject::GetExecuteCount("urma.SendJettyPoolRefillAdded") >= 1; }));
    ASSERT_TRUE(WaitUntil([&resource] {
        const auto stats = resource.GetSendJettyPoolStats();
        return stats.poolSize == 2 && stats.idleCount == 2 && stats.inUseCount == 0;
    })) << "send Jetty pool did not automatically recover after CreateJetty failures stopped";

    std::shared_ptr<UrmaJetty> first;
    std::shared_ptr<UrmaJetty> second;
    ASSERT_TRUE(resource.AcquireJetty(first).IsOk());
    ASSERT_TRUE(resource.AcquireJetty(second).IsOk());
    EXPECT_NE(first.get(), second.get());
    EXPECT_TRUE(first->IsValid());
    EXPECT_TRUE(second->IsValid());
    resource.ReleaseJetty(first);
    resource.ReleaseJetty(second);
    ASSERT_TRUE(inject::Clear("urma.SendJettyPoolRefillAdded").IsOk());

    // Restore the singleton's original configured capacity so test ordering or repetition cannot inherit two lanes.
    FLAGS_urma_send_jetty_lane_pool_size = 1;
    ASSERT_TRUE(resource.RetireJetty(second).IsOk());
    resource.ReleaseJetty(second);
    ASSERT_TRUE(WaitForIdleSendLane(resource));
    poolExpanded = false;
}


TEST(UrmaSendJettyFaultTest, LocalAdmissionRejectionKeepsHalfOpenPeerProbe)
{
    auto &manager = UrmaManager::Instance();
    ASSERT_TRUE(InitManagerForFaultTest(manager, 1).IsOk());
    auto &resource = *manager.urmaResource_;
    ASSERT_TRUE(WaitForIdleSendLane(resource));
    std::shared_ptr<UrmaJetty> jetty;
    ASSERT_TRUE(resource.AcquireJetty(jetty).IsOk());
    auto connection = MakeTestConnection();
    ASSERT_TRUE(connection->AcquireInflightSlot(10000).IsOk());
    jetty->BindConnection(connection);
    connection->peerState_->phase.store(UrmaConnection::BreakerPhase::HALF_OPEN);
    {
        // A provider-less lane: admission rejected the transfer before any WR was submitted.
        auto lane = std::make_shared<UrmaSendLaneLease>(jetty, manager.GenerateReqId(), connection);
        lane->AddWr();
        lane->MarkLocalRejection();
        ASSERT_TRUE(resource.RegisterActiveSendLane(lane).IsOk());
        // The real failure path runs both the post-rejection cancel and the exit-guard seal.
        ASSERT_TRUE(resource.CancelActiveSendLane(lane).IsOk());
        ASSERT_TRUE(resource.SealActiveSendLane(lane).IsOk());
    }
    {
        std::lock_guard<bthread::Mutex> lock(connection->peerState_->mutex);
        EXPECT_EQ(connection->peerState_->phase.load(), UrmaConnection::BreakerPhase::HALF_OPEN);
    }
    EXPECT_EQ(connection->Inflight(), 0u);
    resource.ReleaseJetty(jetty);
}

TEST(UrmaSendJettyFaultTest, FailedProviderLaneStillConcludesHalfOpenProbe)
{
    auto &manager = UrmaManager::Instance();
    ASSERT_TRUE(InitManagerForFaultTest(manager, 1).IsOk());
    auto &resource = *manager.urmaResource_;
    ASSERT_TRUE(WaitForIdleSendLane(resource));
    std::shared_ptr<UrmaJetty> jetty;
    ASSERT_TRUE(resource.AcquireJetty(jetty).IsOk());
    auto connection = MakeTestConnection();
    ASSERT_TRUE(connection->AcquireInflightSlot(10000).IsOk());
    jetty->BindConnection(connection);
    connection->peerState_->phase.store(UrmaConnection::BreakerPhase::HALF_OPEN);
    {
        // A lane with a real failed submission must still report the failure to the peer.
        auto lane = std::make_shared<UrmaSendLaneLease>(jetty, manager.GenerateReqId(), connection);
        lane->AddWr();
        ASSERT_TRUE(resource.RegisterActiveSendLane(lane).IsOk());
        // The real failure path runs both the post-rejection cancel and the exit-guard seal.
        ASSERT_TRUE(resource.CancelActiveSendLane(lane).IsOk());
        ASSERT_TRUE(resource.SealActiveSendLane(lane).IsOk());
    }
    std::lock_guard<bthread::Mutex> lock(connection->peerState_->mutex);
    EXPECT_EQ(connection->peerState_->phase.load(), UrmaConnection::BreakerPhase::OPEN);
    resource.ReleaseJetty(jetty);
}

TEST(UrmaSendJettyFaultTest, StalledRetireAbortsWhenCompletionInvalidatesDecision)
{
    auto &manager = UrmaManager::Instance();
    ASSERT_TRUE(InitManagerForFaultTest(manager, 1).IsOk());
    auto &resource = *manager.urmaResource_;
    ASSERT_TRUE(WaitForIdleSendLane(resource));
    std::shared_ptr<UrmaJetty> jetty;
    ASSERT_TRUE(resource.AcquireJetty(jetty).IsOk());
    WrToken token;
    uint64_t waitedUs = 0;
    ASSERT_TRUE(resource.wrTokenBucket_
                    ->Acquire(1, 0, std::chrono::steady_clock::now() + std::chrono::seconds(1), token, waitedUs)
                    .IsOk());
    const auto requestId = manager.GenerateReqId();
    ASSERT_TRUE(jetty->TrackWr(requestId, std::move(token), std::chrono::steady_clock::now()).IsOk());
    uint64_t decisionEpoch = 0;
    EXPECT_TRUE(jetty->HasExpiredWrSnapshot(std::chrono::steady_clock::now(), std::chrono::milliseconds(0),
                                            decisionEpoch));
    // The stalled WR completes after the decision: the removal bumps the epoch, so the retire
    // decision no longer holds and the reused Jetty must stay open for new traffic.
    EXPECT_TRUE(jetty->CompleteWr(requestId));
    EXPECT_NE(jetty->WrRemovalEpoch(), decisionEpoch);
    ASSERT_TRUE(resource.RetireStalledJetty(jetty, decisionEpoch).IsOk());
    EXPECT_TRUE(jetty->IsValid());
    EXPECT_EQ(jetty->GetLifecycleState(), UrmaJetty::LifecycleState::ACTIVE);
    resource.ReleaseJetty(jetty);
}

TEST(UrmaSendJettyFaultTest, StalledRetireProceedsWhenDecisionStillHolds)
{
    auto &manager = UrmaManager::Instance();
    ASSERT_TRUE(InitManagerForFaultTest(manager, 1).IsOk());
    auto &resource = *manager.urmaResource_;
    ASSERT_TRUE(WaitForIdleSendLane(resource));
    std::shared_ptr<UrmaJetty> jetty;
    ASSERT_TRUE(resource.AcquireJetty(jetty).IsOk());
    WrToken token;
    uint64_t waitedUs = 0;
    ASSERT_TRUE(resource.wrTokenBucket_
                    ->Acquire(1, 0, std::chrono::steady_clock::now() + std::chrono::seconds(1), token, waitedUs)
                    .IsOk());
    const auto requestId = manager.GenerateReqId();
    ASSERT_TRUE(jetty->TrackWr(requestId, std::move(token), std::chrono::steady_clock::now()).IsOk());
    uint64_t decisionEpoch = 0;
    EXPECT_TRUE(jetty->HasExpiredWrSnapshot(std::chrono::steady_clock::now(), std::chrono::milliseconds(0),
                                            decisionEpoch));
    ASSERT_TRUE(resource.RetireStalledJetty(jetty, decisionEpoch).IsOk());
    EXPECT_FALSE(jetty->IsValid());
    EXPECT_NE(jetty->GetLifecycleState(), UrmaJetty::LifecycleState::ACTIVE);
}


TEST(UrmaSendJettyFaultTest, ProviderPostFailureCarriesStructuredErrorCode)
{
    auto &manager = UrmaManager::Instance();
    ASSERT_TRUE(InitManagerForFaultTest(manager, 2).IsOk());
    auto &resource = *manager.urmaResource_;
    ASSERT_TRUE(WaitForIdleSendLane(resource));
    std::shared_ptr<UrmaJetty> jetty;
    ASSERT_TRUE(resource.AcquireJetty(jetty).IsOk());
    Raii restore([&] {
        inject::Clear("UrmaManager.ProviderPostFailure");
        inject::Clear("UrmaManager.PostJettyRwWithPermit");
        jetty->wrTokens_.ReleaseAfterQuiescence();
        resource.ReleaseJetty(jetty);
    });
    // A forced provider post failure must carry the provider code in the returned status so
    // gather-write failure classification keeps working.
    ASSERT_TRUE(inject::Set("UrmaResource.PostSendWr.ForceFailure", "call()").IsOk());
    urma_jfs_wr_t wr{};
    wr.user_ctx = manager.GenerateReqId();
    const auto result = resource.PostSendWrWithAdmissionRetry(jetty, &wr, 1, {});
    EXPECT_EQ(result.status.GetCode(), K_URMA_ERROR);
    EXPECT_NE(result.providerStatus, URMA_SUCCESS);
    EXPECT_TRUE(result.status.HasExtra());
    EXPECT_EQ(result.status.GetExtra(), std::to_string(static_cast<int>(result.providerStatus)));
}
}  // namespace
}  // namespace datasystem

#else
TEST(UrmaSendJettyFaultTest, RequiresUrmaBuildConfiguration)
{
    GTEST_SKIP() << "Build this target with --config=urma.";
}
#endif
