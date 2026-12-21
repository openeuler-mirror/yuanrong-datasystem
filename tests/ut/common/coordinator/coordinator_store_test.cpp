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
 * Description: Unit tests for coordinator store.
 */

#include <algorithm>
#include <atomic>
#include <chrono>
#include <condition_variable>
#include <cstdint>
#include <memory>
#include <mutex>
#include <optional>
#include <stdexcept>
#include <string>
#include <thread>
#include <unordered_map>
#include <vector>

#include "ut/common.h"
#include "datasystem/common/coordinator/coordinator_leader_router.h"
#include "datasystem/common/coordinator/event_notify_executor.h"
#include "datasystem/common/coordinator/coordinator_store.h"
#include "datasystem/common/flags/common_flags.h"
#include "datasystem/coordinator/topology_recovery_manager.h"
#define private public
#include "datasystem/coordinator/coordinator_service_impl.h"
#undef private
#include "datasystem/coordinator/watch_dispatcher_impl.h"
#include "datasystem/common/coordinator/memory_kv_store.h"
#include "datasystem/common/coordinator/steady_clock.h"
#include "datasystem/common/coordinator/ttl_manager.h"
#include "datasystem/common/coordinator/watch_dispatcher.h"
#include "datasystem/common/coordinator/watch_registry.h"
#include "datasystem/common/flags/flags.h"
#include "datasystem/common/metrics/kv_metrics.h"
#include "datasystem/common/util/raii.h"
#include "datasystem/common/util/uuid_generator.h"

DS_DECLARE_uint32(coordinator_topology_max_active_clusters);

namespace datasystem {
namespace ut {
namespace {
constexpr int64_t CANCEL_RETRY_OBSERVE_MS = 350;
constexpr int64_t RETRY_QUEUE_SETTLE_MS = 20;
constexpr int64_t MAX_RETRY_SHUTDOWN_MS = 1000;
constexpr uint16_t OVERSIZED_RECOVERY_TEST_PORT = 18486;
constexpr uint16_t WATCH_RANGE_VALIDATION_TEST_PORT = 18487;
constexpr uint16_t RAW_SNAPSHOT_TEST_PORT = 18488;

void SetRecoveryReady(coordinator::CoordinatorServiceImpl &service)
{
    service.recoveryStateProvider_ = [](const std::string &) { return coordinator::TopologyRecoveryState::READY; };
}

TEST(WatchDispatcherImplTest, ExpiredProbeDeadlineIsNeutralAndUndispatched)
{
    coordinator::WatchDispatcherImpl dispatcher(
        nullptr, "coordinator-test", WatchDispatcher::DEFAULT_DISPATCH_THREAD_COUNT);
    const auto result = dispatcher.ProbeWorkerReachable("127.0.0.1:1", std::chrono::steady_clock::now());

    EXPECT_EQ(result.status.GetCode(), K_RPC_DEADLINE_EXCEEDED);
    EXPECT_FALSE(result.rpcDispatched);
}

TEST(WatchDispatcherImplTest, MalformedProbeAddressIsNeutralAndUndispatched)
{
    coordinator::WatchDispatcherImpl dispatcher(
        nullptr, "coordinator-test", WatchDispatcher::DEFAULT_DISPATCH_THREAD_COUNT);
    const auto result = dispatcher.ProbeWorkerReachable(
        "malformed-address", std::chrono::steady_clock::now() + std::chrono::seconds(1));

    EXPECT_TRUE(result.status.IsError());
    EXPECT_FALSE(result.rpcDispatched);
}

TEST(EventNotifyExecutorTest, RejectsEmptyWorker)
{
    EventNotifyExecutor executor;

    auto status = executor.Start(1, BTHREAD_TAG_DEFAULT, {});

    EXPECT_EQ(status.GetCode(), K_INVALID);
    executor.Stop();
}

class StartupFailWatchDispatcher : public WatchDispatcher {
public:
    explicit StartupFailWatchDispatcher(WatchRegistry *watchRegistry)
        : WatchDispatcher(watchRegistry, BTHREAD_TAG_DEFAULT, 0)
    {
    }
    ~StartupFailWatchDispatcher() override = default;

    Status DoNotify(int64_t, const std::string &, std::vector<std::shared_ptr<WatchEvent>> &) override
    {
        return Status::OK();
    }
};

TEST(CoordinatorStoreStartTest, PropagatesWatchDispatcherStartupFailure)
{
    auto memStore = std::make_shared<MemoryKvStore>();
    auto registry = std::make_shared<WatchRegistry>();
    auto dispatcher = std::make_shared<StartupFailWatchDispatcher>(registry.get());
    auto clock = std::make_shared<SteadyClockMock>();
    auto ttlManager = std::make_shared<TtlManager>(clock);
    CoordinatorStore store(memStore, registry, dispatcher, ttlManager);

    EXPECT_EQ(store.Start().GetCode(), K_INVALID);
}

class MockWatchDispatcher : public WatchDispatcher {
public:
    explicit MockWatchDispatcher(WatchRegistry *watchRegistry) : WatchDispatcher(watchRegistry)
    {
    }
    ~MockWatchDispatcher() override = default;

    Status DoNotify(int64_t watchId, const std::string &watcherAddr,
                    std::vector<std::shared_ptr<WatchEvent>> &events) override
    {
        (void)watcherAddr;
        {
            std::lock_guard<std::mutex> lock(mutex_);
            maxBatchSize_[watchId] = std::max(maxBatchSize_[watchId], events.size());
            batchSizes_[watchId].push_back(events.size());
            auto &target = events_[watchId];
            target.insert(target.end(), events.begin(), events.end());
        }
        cv_.notify_all();
        return Status::OK();
    }

    bool WaitEventCount(int64_t watchId, size_t expected, uint64_t timeoutMs = 2000)
    {
        std::unique_lock<std::mutex> lock(mutex_);
        return cv_.wait_for(lock, std::chrono::milliseconds(timeoutMs),
                            [this, watchId, expected] { return events_[watchId].size() >= expected; });
    }

    std::vector<std::shared_ptr<WatchEvent>> GetEvents(int64_t watchId)
    {
        std::lock_guard<std::mutex> lock(mutex_);
        return events_[watchId];
    }

    size_t GetMaxBatchSize(int64_t watchId)
    {
        std::lock_guard<std::mutex> lock(mutex_);
        return maxBatchSize_[watchId];
    }

    std::vector<size_t> GetBatchSizes(int64_t watchId)
    {
        std::lock_guard<std::mutex> lock(mutex_);
        return batchSizes_[watchId];
    }

private:
    std::mutex mutex_;
    std::condition_variable cv_;
    std::unordered_map<int64_t, std::vector<std::shared_ptr<WatchEvent>>> events_;
    std::unordered_map<int64_t, size_t> maxBatchSize_;
    std::unordered_map<int64_t, std::vector<size_t>> batchSizes_;
};

class FailingWatchDispatcher : public MockWatchDispatcher {
public:
    explicit FailingWatchDispatcher(WatchRegistry *watchRegistry) : MockWatchDispatcher(watchRegistry)
    {
    }

    Status DoNotify(int64_t watchId, const std::string &watcherAddr,
                    std::vector<std::shared_ptr<WatchEvent>> &events) override
    {
        ++notifyAttempts_;
        if (failNext_) {
            failNext_ = false;
            return Status(StatusCode::K_RUNTIME_ERROR, "injected notify failure");
        }
        return MockWatchDispatcher::DoNotify(watchId, watcherAddr, events);
    }

    int GetNotifyAttempts() const
    {
        return notifyAttempts_.load();
    }

private:
    std::atomic<int> notifyAttempts_{ 0 };
    bool failNext_ = true;
};

class AlwaysFailingWatchDispatcher : public WatchDispatcher {
public:
    explicit AlwaysFailingWatchDispatcher(WatchRegistry *watchRegistry) : WatchDispatcher(watchRegistry)
    {
    }

    ~AlwaysFailingWatchDispatcher() override = default;

    Status DoNotify(int64_t watchId, const std::string &watcherAddr,
                    std::vector<std::shared_ptr<WatchEvent>> &events) override
    {
        (void)watchId;
        (void)watcherAddr;
        (void)events;
        notifyAttempts_.fetch_add(1);
        cv_.notify_all();
        return Status(StatusCode::K_RUNTIME_ERROR, "injected persistent notify failure");
    }

    bool WaitNotifyAttempts(int expected, uint64_t timeoutMs = 2000)
    {
        std::unique_lock<std::mutex> lock(mutex_);
        return cv_.wait_for(lock, std::chrono::milliseconds(timeoutMs),
                            [this, expected] { return notifyAttempts_.load() >= expected; });
    }

    int GetNotifyAttempts() const
    {
        return notifyAttempts_.load();
    }

private:
    std::atomic<int> notifyAttempts_{ 0 };

    // Used only to coordinate condition-variable waits; notifyAttempts_ is atomic.
    std::mutex mutex_;
    std::condition_variable cv_;
};

class MissingOwnerWatchDispatcher : public AlwaysFailingWatchDispatcher {
public:
    explicit MissingOwnerWatchDispatcher(WatchRegistry *watchRegistry) : AlwaysFailingWatchDispatcher(watchRegistry)
    {
    }

    ~MissingOwnerWatchDispatcher() override = default;

    Status DoNotify(int64_t, const std::string &, std::vector<std::shared_ptr<WatchEvent>> &) override
    {
        return Status(K_NOT_FOUND, "watch owner disappeared");
    }
};

class FailingRewatchWatchDispatcher : public MockWatchDispatcher {
public:
    explicit FailingRewatchWatchDispatcher(WatchRegistry *watchRegistry) : MockWatchDispatcher(watchRegistry)
    {
    }

    Status DoNotify(int64_t watchId, const std::string &watcherAddr,
                    std::vector<std::shared_ptr<WatchEvent>> &events) override
    {
        if (failNextRewatch_ && std::any_of(events.begin(), events.end(), [](const auto &event) {
                return event->type == WatchEvent::Type::REWATCH;
            })) {
            failNextRewatch_ = false;
            return Status(StatusCode::K_RUNTIME_ERROR, "injected rewatch notify failure");
        }
        return MockWatchDispatcher::DoNotify(watchId, watcherAddr, events);
    }

private:
    bool failNextRewatch_ = true;
};

class BlockingWatchDispatcher : public MockWatchDispatcher {
public:
    explicit BlockingWatchDispatcher(WatchRegistry *watchRegistry) : MockWatchDispatcher(watchRegistry)
    {
    }

    Status DoNotify(int64_t watchId, const std::string &watcherAddr,
                    std::vector<std::shared_ptr<WatchEvent>> &events) override
    {
        {
            std::lock_guard<std::mutex> lock(mutex_);
            notifyStarted_ = true;
        }
        cv_.notify_all();

        std::unique_lock<std::mutex> lock(mutex_);
        cv_.wait(lock, [this] { return unblock_; });
        lock.unlock();
        return MockWatchDispatcher::DoNotify(watchId, watcherAddr, events);
    }

    bool WaitNotifyStarted(uint64_t timeoutMs = 2000)
    {
        std::unique_lock<std::mutex> lock(mutex_);
        return cv_.wait_for(lock, std::chrono::milliseconds(timeoutMs), [this] { return notifyStarted_; });
    }

    void Unblock()
    {
        {
            std::lock_guard<std::mutex> lock(mutex_);
            unblock_ = true;
        }
        cv_.notify_all();
    }

private:
    std::mutex mutex_;
    std::condition_variable cv_;
    bool notifyStarted_ = false;
    bool unblock_ = false;
};

class SelectivelyBlockingWatchDispatcher : public MockWatchDispatcher {
public:
    SelectivelyBlockingWatchDispatcher(WatchRegistry *watchRegistry, int64_t blockedWatchId)
        : MockWatchDispatcher(watchRegistry), blockedWatchId_(blockedWatchId)
    {
    }

    Status DoNotify(int64_t watchId, const std::string &watcherAddr,
                    std::vector<std::shared_ptr<WatchEvent>> &events) override
    {
        if (watchId == blockedWatchId_) {
            std::unique_lock<std::mutex> lock(mutex_);
            blockedNotifyStarted_ = true;
            cv_.notify_all();
            cv_.wait(lock, [this] { return unblock_; });
        }
        return MockWatchDispatcher::DoNotify(watchId, watcherAddr, events);
    }

    bool WaitBlockedNotifyStarted(uint64_t timeoutMs = 2000)
    {
        std::unique_lock<std::mutex> lock(mutex_);
        return cv_.wait_for(lock, std::chrono::milliseconds(timeoutMs), [this] { return blockedNotifyStarted_; });
    }

    void Unblock()
    {
        {
            std::lock_guard<std::mutex> lock(mutex_);
            unblock_ = true;
        }
        cv_.notify_all();
    }

private:
    const int64_t blockedWatchId_;
    std::mutex mutex_;
    std::condition_variable cv_;
    bool blockedNotifyStarted_ = false;
    bool unblock_ = false;
};

}  // namespace

class CoordinatorStoreTest : public CommonTest {
protected:
    void SetUp() override
    {
        CommonTest::SetUp();
        memStore_ = std::make_shared<MemoryKvStore>();
        registry_ = std::make_shared<WatchRegistry>();
        dispatcher_ = std::make_shared<MockWatchDispatcher>(registry_.get());
        clock_ = std::make_shared<SteadyClockMock>();
        ttlManager_ = std::make_shared<TtlManager>(clock_);
        store_ = std::make_unique<CoordinatorStore>(memStore_, registry_, dispatcher_, ttlManager_);
        ASSERT_TRUE(store_->Start().IsOk());
    }

    void TearDown() override
    {
        if (ttlManager_) {
            ttlManager_->Stop();
        }
        if (dispatcher_) {
            dispatcher_->Stop();
        }
        CommonTest::TearDown();
    }

    std::shared_ptr<MemoryKvStore> memStore_;
    std::shared_ptr<WatchRegistry> registry_;
    std::shared_ptr<MockWatchDispatcher> dispatcher_;
    std::shared_ptr<SteadyClockMock> clock_;
    std::shared_ptr<TtlManager> ttlManager_;
    std::unique_ptr<CoordinatorStore> store_;
};

class CoordinatorIdTest : public CommonTest {
};

TEST_F(CoordinatorIdTest, RawSnapshotReturnsMembershipWithoutTopology)
{
    coordinator::CoordinatorServiceImpl service(HostPort("127.0.0.1", RAW_SNAPSHOT_TEST_PORT));
    DS_ASSERT_OK(service.Init());
    SetRecoveryReady(service);
    DS_ASSERT_OK(service.Start());
    coordinator::PutReqPb putReq;
    putReq.set_key("/datasystem/cluster/127.0.0.1:31501");
    putReq.set_value("raw-membership");
    coordinator::PutRspPb putRsp;
    DS_ASSERT_OK(service.Put(putReq, putRsp));

    coordinator::GetClusterRawSnapshotReqPb request;
    coordinator::GetClusterRawSnapshotRspPb response;
    DS_ASSERT_OK(service.GetClusterRawSnapshot(request, response));
    EXPECT_FALSE(response.has_workers_registered());
    ASSERT_TRUE(response.topology_kvs().empty());
    ASSERT_EQ(response.membership_kvs_size(), 1);
    ASSERT_EQ(response.membership_kvs(0).key(), putReq.key());
    ASSERT_EQ(response.membership_kvs(0).value(), putReq.value());
    ASSERT_EQ(response.membership_kvs(0).mod_revision(), putRsp.revision());

    request.set_cluster_name("invalid/name");
    ASSERT_EQ(service.GetClusterRawSnapshot(request, response).GetCode(), K_INVALID);
    DS_ASSERT_OK(service.Shutdown());
}

TEST_F(CoordinatorIdTest, ReservesControllerCapacityBeforeMembershipCommit)
{
    const auto previousLimit = FLAGS_coordinator_topology_max_active_clusters;
    FLAGS_coordinator_topology_max_active_clusters = 2;
    Raii restoreLimit([previousLimit] { FLAGS_coordinator_topology_max_active_clusters = previousLimit; });
    coordinator::CoordinatorServiceImpl service(HostPort("127.0.0.1", 18489));
    DS_ASSERT_OK(service.Init());
    SetRecoveryReady(service);
    DS_ASSERT_OK(service.Start());
    auto putMembership = [&service](const std::string &clusterName, const std::string &address,
                                    coordinator::PutRspPb &response) {
        coordinator::PutReqPb request;
        request.set_key("/datasystem/" + clusterName + "/cluster/" + address);
        request.set_value("membership");
        return service.Put(request, response);
    };
    coordinator::PutRspPb blueResponse;
    coordinator::PutRspPb greenResponse;
    coordinator::PutRspPb redResponse;
    DS_ASSERT_OK(putMembership("blue", "127.0.0.1:31501", blueResponse));
    DS_ASSERT_OK(putMembership("green", "127.0.0.1:31501", greenResponse));
    DS_ASSERT_OK(putMembership("blue", "127.0.0.1:31502", blueResponse));
    EXPECT_EQ(putMembership("red", "127.0.0.1:31501", redResponse).GetCode(), K_TRY_AGAIN);

    coordinator::DeleteRangeReqPb deleteRequest;
    deleteRequest.set_key("/datasystem/blue/cluster/127.0.0.1:31501");
    deleteRequest.set_expected_coordinator_id(blueResponse.header().coordinator_id());
    coordinator::DeleteRangeRspPb deleteResponse;
    DS_ASSERT_OK(service.DeleteRange(deleteRequest, deleteResponse));
    deleteRequest.set_key("/datasystem/blue/cluster/127.0.0.1:31502");
    DS_ASSERT_OK(service.DeleteRange(deleteRequest, deleteResponse));
    const auto deadline = std::chrono::steady_clock::now() + std::chrono::seconds(2);
    Status redStatus(K_TRY_AGAIN, "waiting for released Controller capacity");
    while (std::chrono::steady_clock::now() < deadline && redStatus.GetCode() == K_TRY_AGAIN) {
        redStatus = putMembership("red", "127.0.0.1:31501", redResponse);
        std::this_thread::yield();
    }
    EXPECT_TRUE(redStatus.IsOk()) << redStatus.ToString();
    DS_ASSERT_OK(service.Shutdown());
}

TEST_F(CoordinatorIdTest, AddsStableCoordinatorIdToResponses)
{
    coordinator::CoordinatorServiceImpl service(HostPort("127.0.0.1", 18482));
    DS_ASSERT_OK(service.Init());
    SetRecoveryReady(service);
    DS_ASSERT_OK(service.Start());

    coordinator::PutReqPb putReq;
    putReq.set_key("/datasystem/id/probe/127.0.0.1:31521");
    putReq.set_value("value");
    coordinator::PutRspPb putRsp;
    DS_ASSERT_OK(service.Put(putReq, putRsp));
    ASSERT_EQ(putRsp.header().coordinator_id().size(), UUID_SIZE);

    coordinator::RangeReqPb rangeReq;
    rangeReq.set_key(putReq.key());
    coordinator::RangeRspPb rangeRsp;
    DS_ASSERT_OK(service.Range(rangeReq, rangeRsp));
    ASSERT_EQ(rangeRsp.header().coordinator_id(), putRsp.header().coordinator_id());

    coordinator::GetCoordinatorIdReqPb idReq;
    coordinator::GetCoordinatorIdRspPb idRsp;
    DS_ASSERT_OK(service.GetCoordinatorId(idReq, idRsp));
    ASSERT_EQ(idRsp.header().coordinator_id(), putRsp.header().coordinator_id());
    DS_ASSERT_OK(service.Shutdown());
}

TEST_F(CoordinatorIdTest, ExactRangeOmitsUnchangedValueByModificationRevision)
{
    coordinator::CoordinatorServiceImpl service(HostPort("127.0.0.1", 18510));
    DS_ASSERT_OK(service.Init());
    SetRecoveryReady(service);
    DS_ASSERT_OK(service.Start());

    coordinator::PutReqPb put;
    put.set_key("/datasystem/conditional/probe/127.0.0.1:31521");
    put.set_value("large-value");
    coordinator::PutRspPb firstPut;
    DS_ASSERT_OK(service.Put(put, firstPut));

    coordinator::RangeReqPb conditional;
    conditional.set_key(put.key());
    conditional.set_known_mod_revision(firstPut.revision());
    coordinator::RangeRspPb unchanged;
    DS_ASSERT_OK(service.Range(conditional, unchanged));
    EXPECT_TRUE(unchanged.unchanged());
    EXPECT_TRUE(unchanged.kvs().empty());

    coordinator::PutReqPb unrelatedPut;
    unrelatedPut.set_key("/datasystem/conditional/probe/127.0.0.1:31522");
    unrelatedPut.set_value("other");
    coordinator::PutRspPb unrelatedResponse;
    DS_ASSERT_OK(service.Put(unrelatedPut, unrelatedResponse));

    coordinator::RangeRspPb unchangedAfterUnrelatedMutation;
    DS_ASSERT_OK(service.Range(conditional, unchangedAfterUnrelatedMutation));
    EXPECT_TRUE(unchangedAfterUnrelatedMutation.unchanged());
    EXPECT_TRUE(unchangedAfterUnrelatedMutation.kvs().empty());
    EXPECT_GT(unchangedAfterUnrelatedMutation.revision(), firstPut.revision());

    put.set_value("new-value");
    put.set_expected_version(COORDINATOR_NO_VERSION_CHECK);
    coordinator::PutRspPb secondPut;
    DS_ASSERT_OK(service.Put(put, secondPut));
    coordinator::RangeRspPb changed;
    DS_ASSERT_OK(service.Range(conditional, changed));
    EXPECT_FALSE(changed.unchanged());
    ASSERT_EQ(changed.kvs_size(), 1);
    EXPECT_EQ(changed.kvs(0).value(), put.value());
    EXPECT_EQ(changed.kvs(0).mod_revision(), secondPut.revision());
    DS_ASSERT_OK(service.Shutdown());
}

TEST_F(CoordinatorIdTest, ConditionalRangeRejectsPrefixAndNegativeRevision)
{
    coordinator::CoordinatorServiceImpl service(HostPort("127.0.0.1", 18511));
    DS_ASSERT_OK(service.Init());
    DS_ASSERT_OK(service.Start());

    coordinator::RangeReqPb prefix;
    prefix.set_key("/conditional/");
    prefix.set_range_end("/conditional0");
    prefix.set_known_mod_revision(1);
    coordinator::RangeRspPb response;
    EXPECT_EQ(service.Range(prefix, response).GetCode(), K_INVALID);

    coordinator::RangeReqPb negative;
    negative.set_key("/conditional/key");
    negative.set_known_mod_revision(-1);
    EXPECT_EQ(service.Range(negative, response).GetCode(), K_INVALID);
    DS_ASSERT_OK(service.Shutdown());
}

TEST_F(CoordinatorIdTest, PutRejectsAStaleCoordinatorIdBeforeMutation)
{
    coordinator::CoordinatorServiceImpl service(HostPort("127.0.0.1", 18483));
    DS_ASSERT_OK(service.Init());
    SetRecoveryReady(service);
    DS_ASSERT_OK(service.Start());
    coordinator::GetCoordinatorIdReqPb idReq;
    coordinator::GetCoordinatorIdRspPb idRsp;
    DS_ASSERT_OK(service.GetCoordinatorId(idReq, idRsp));

    coordinator::PutReqPb request;
    request.set_key("/datasystem/fenced-put/probe/127.0.0.1:31522");
    request.set_value("value");
    request.set_expected_coordinator_id(std::string(UUID_SIZE, 'x'));
    coordinator::PutRspPb response;
    EXPECT_EQ(service.Put(request, response).GetCode(), K_TRY_AGAIN);

    request.set_expected_coordinator_id(idRsp.header().coordinator_id());
    DS_ASSERT_OK(service.Put(request, response));
    DS_ASSERT_OK(service.Shutdown());
}

TEST_F(CoordinatorIdTest, MembershipPutRejectsAStaleModificationRevision)
{
    coordinator::CoordinatorServiceImpl service(HostPort("127.0.0.1", 18491));
    DS_ASSERT_OK(service.Init());
    SetRecoveryReady(service);
    DS_ASSERT_OK(service.Start());
    coordinator::PutReqPb request;
    request.set_key("/datasystem/incarnation/cluster/127.0.0.1:31501");
    request.set_value("first");
    request.set_ttl(60'000);
    coordinator::PutRspPb first;
    DS_ASSERT_OK(service.Put(request, first));

    request.set_value("current");
    request.set_expected_version(COORDINATOR_NO_VERSION_CHECK);
    request.set_expected_mod_revision(first.revision());
    coordinator::PutRspPb current;
    DS_ASSERT_OK(service.Put(request, current));

    request.set_value("stale");
    request.set_expected_mod_revision(first.revision());
    coordinator::PutRspPb stale;
    EXPECT_EQ(service.Put(request, stale).GetCode(), K_DATA_INCONSISTENCY);
    coordinator::RangeReqPb range;
    range.set_key(request.key());
    coordinator::RangeRspPb response;
    DS_ASSERT_OK(service.Range(range, response));
    ASSERT_EQ(response.kvs_size(), 1);
    EXPECT_EQ(response.kvs(0).value(), "current");
    EXPECT_EQ(response.kvs(0).mod_revision(), current.revision());
    DS_ASSERT_OK(service.Shutdown());
}

TEST_F(CoordinatorIdTest, KeepAliveRejectsAStaleMembershipIncarnation)
{
    coordinator::CoordinatorServiceImpl service(HostPort("127.0.0.1", 18492));
    DS_ASSERT_OK(service.Init());
    SetRecoveryReady(service);
    DS_ASSERT_OK(service.Start());
    coordinator::PutReqPb put;
    put.set_key("/datasystem/keepalive-incarnation/cluster/127.0.0.1:31501");
    put.set_value("first");
    put.set_ttl(60'000);
    coordinator::PutRspPb first;
    DS_ASSERT_OK(service.Put(put, first));
    put.set_value("current");
    put.set_expected_version(COORDINATOR_NO_VERSION_CHECK);
    put.set_expected_mod_revision(first.revision());
    coordinator::PutRspPb current;
    DS_ASSERT_OK(service.Put(put, current));

    coordinator::KeepAliveReqPb keepAlive;
    keepAlive.set_key(put.key());
    keepAlive.set_expected_coordinator_id(std::string(UUID_SIZE, 'x'));
    keepAlive.set_expected_mod_revision(current.revision());
    coordinator::KeepAliveRspPb response;
    EXPECT_EQ(service.KeepAlive(keepAlive, response).GetCode(), K_TRY_AGAIN);
    keepAlive.set_expected_coordinator_id(current.header().coordinator_id());
    keepAlive.set_expected_mod_revision(first.revision());
    EXPECT_EQ(service.KeepAlive(keepAlive, response).GetCode(), K_TRY_AGAIN);
    keepAlive.set_expected_mod_revision(current.revision());
    DS_ASSERT_OK(service.KeepAlive(keepAlive, response));
    DS_ASSERT_OK(service.Shutdown());
}

TEST_F(CoordinatorIdTest, DeleteRejectsAStaleMembershipIncarnation)
{
    coordinator::CoordinatorServiceImpl service(HostPort("127.0.0.1", 18493));
    DS_ASSERT_OK(service.Init());
    SetRecoveryReady(service);
    DS_ASSERT_OK(service.Start());
    coordinator::PutReqPb put;
    put.set_key("/datasystem/delete-incarnation/cluster/127.0.0.1:31501");
    put.set_value("first");
    coordinator::PutRspPb first;
    DS_ASSERT_OK(service.Put(put, first));
    put.set_value("current");
    put.set_expected_version(COORDINATOR_NO_VERSION_CHECK);
    put.set_expected_mod_revision(first.revision());
    coordinator::PutRspPb current;
    DS_ASSERT_OK(service.Put(put, current));

    coordinator::DeleteRangeReqPb request;
    request.set_key(put.key());
    request.set_expected_mod_revision(first.revision());
    coordinator::DeleteRangeRspPb response;
    EXPECT_EQ(service.DeleteRange(request, response).GetCode(), K_TRY_AGAIN);
    request.set_range_end(put.key() + "0");
    request.set_expected_mod_revision(current.revision());
    EXPECT_EQ(service.DeleteRange(request, response).GetCode(), K_INVALID);

    coordinator::RangeReqPb range;
    range.set_key(put.key());
    coordinator::RangeRspPb snapshot;
    DS_ASSERT_OK(service.Range(range, snapshot));
    ASSERT_EQ(snapshot.kvs_size(), 1);
    EXPECT_EQ(snapshot.kvs(0).value(), "current");
    DS_ASSERT_OK(service.Shutdown());
}

TEST_F(CoordinatorIdTest, DeleteRejectsAStaleCoordinatorIdBeforeMutation)
{
    coordinator::CoordinatorServiceImpl service(HostPort("127.0.0.1", 18484));
    DS_ASSERT_OK(service.Init());
    SetRecoveryReady(service);
    DS_ASSERT_OK(service.Start());
    coordinator::PutReqPb putReq;
    putReq.set_key("/datasystem/fenced-delete/probe/127.0.0.1:31523");
    putReq.set_value("value");
    coordinator::PutRspPb putRsp;
    DS_ASSERT_OK(service.Put(putReq, putRsp));

    coordinator::DeleteRangeReqPb deleteReq;
    deleteReq.set_key(putReq.key());
    deleteReq.set_expected_coordinator_id(std::string(UUID_SIZE, 'x'));
    coordinator::DeleteRangeRspPb deleteRsp;
    EXPECT_EQ(service.DeleteRange(deleteReq, deleteRsp).GetCode(), K_TRY_AGAIN);
    deleteReq.set_expected_coordinator_id(putRsp.header().coordinator_id());
    DS_ASSERT_OK(service.DeleteRange(deleteReq, deleteRsp));
    EXPECT_EQ(deleteRsp.deleted(), 1);
    DS_ASSERT_OK(service.Shutdown());
}

TEST_F(CoordinatorIdTest, RejectsOversizedRecoveryPayloadAtServiceBoundary)
{
    coordinator::CoordinatorServiceImpl service(HostPort("127.0.0.1", OVERSIZED_RECOVERY_TEST_PORT));
    DS_ASSERT_OK(service.Init());
    SetRecoveryReady(service);
    DS_ASSERT_OK(service.Start());
    coordinator::ReportTopologyRecoveryCandidateReqPb request;
    request.set_result(coordinator::TOPOLOGY_RECOVERY_SNAPSHOT);
    request.mutable_canonical_topology()->assign(coordinator::MAX_TOPOLOGY_RECOVERY_PAYLOAD_BYTES + 1, 'x');
    coordinator::ReportTopologyRecoveryCandidateRspPb response;

    EXPECT_EQ(service.ReportTopologyRecoveryCandidate(request, response).GetCode(), K_INVALID);
    DS_ASSERT_OK(service.Shutdown());
}

TEST_F(CoordinatorIdTest, WatchRejectsADeletedTopologyMember)
{
    coordinator::CoordinatorServiceImpl service(HostPort("127.0.0.1", 18485));
    DS_ASSERT_OK(service.Init());
    SetRecoveryReady(service);
    DS_ASSERT_OK(service.Start());
    coordinator::PutReqPb putReq;
    putReq.set_key("/datasystem/watch-race/cluster/127.0.0.1:31501");
    putReq.set_value("membership");
    coordinator::PutRspPb putRsp;
    DS_ASSERT_OK(service.Put(putReq, putRsp));
    coordinator::DeleteRangeReqPb deleteReq;
    deleteReq.set_key(putReq.key());
    deleteReq.set_expected_coordinator_id(putRsp.header().coordinator_id());
    coordinator::DeleteRangeRspPb deleteRsp;
    DS_ASSERT_OK(service.DeleteRange(deleteReq, deleteRsp));

    coordinator::WatchRangeReqPb watchReq;
    watchReq.set_key("/datasystem/watch-race/topology/");
    watchReq.set_watcher_addr("127.0.0.1:31501");
    watchReq.set_registration_id("stale-registration");
    coordinator::WatchRangeRspPb watchRsp;
    EXPECT_EQ(service.WatchRange(watchReq, watchRsp).GetCode(), K_NOT_FOUND);
    DS_ASSERT_OK(service.Shutdown());
}

TEST_F(CoordinatorIdTest, WatchRangeCannotCrossClusterOrTopologyRoot)
{
    coordinator::CoordinatorServiceImpl service(HostPort("127.0.0.1", WATCH_RANGE_VALIDATION_TEST_PORT));
    DS_ASSERT_OK(service.Init());
    SetRecoveryReady(service);
    DS_ASSERT_OK(service.Start());
    coordinator::PutReqPb putReq;
    putReq.set_key("/datasystem/a/cluster/127.0.0.1:31502");
    putReq.set_value("membership");
    coordinator::PutRspPb putRsp;
    DS_ASSERT_OK(service.Put(putReq, putRsp));

    coordinator::WatchRangeReqPb watchReq;
    watchReq.set_key("/datasystem/a/topology/");
    watchReq.set_range_end("/datasystem/b/topology0");
    watchReq.set_watcher_addr("127.0.0.1:31502");
    watchReq.set_registration_id("cross-cluster");
    coordinator::WatchRangeRspPb watchRsp;
    EXPECT_EQ(service.WatchRange(watchReq, watchRsp).GetCode(), K_INVALID);

    watchReq.set_key("/");
    watchReq.set_range_end(std::string(1, static_cast<char>(0x7f)));
    watchReq.set_registration_id("cross-root");
    EXPECT_EQ(service.WatchRange(watchReq, watchRsp).GetCode(), K_INVALID);

    watchReq.set_key("/datasystem/a/topology/");
    watchReq.set_range_end("/datasystem/a/topology0");
    watchReq.set_registration_id("valid-topology-prefix");
    DS_ASSERT_OK(service.WatchRange(watchReq, watchRsp));
    DS_ASSERT_OK(service.Shutdown());
}

TEST_F(CoordinatorIdTest, WatchRangeForwardsSkipInitialKvs)
{
    coordinator::CoordinatorServiceImpl service(HostPort("127.0.0.1", WATCH_RANGE_VALIDATION_TEST_PORT));
    DS_ASSERT_OK(service.Init());
    SetRecoveryReady(service);
    DS_ASSERT_OK(service.Start());
    coordinator::PutReqPb putReq;
    putReq.set_key("/datasystem/a/cluster/127.0.0.1:31502");
    putReq.set_value("membership");
    coordinator::PutRspPb putRsp;
    DS_ASSERT_OK(service.Put(putReq, putRsp));

    coordinator::WatchRangeReqPb watchReq;
    watchReq.set_key(putReq.key());
    watchReq.set_watcher_addr("127.0.0.1:31502");
    watchReq.set_registration_id("with-initial");
    coordinator::WatchRangeRspPb watchRsp;
    DS_ASSERT_OK(service.WatchRange(watchReq, watchRsp));
    ASSERT_EQ(watchRsp.initial_kvs_size(), 1);
    EXPECT_EQ(watchRsp.initial_kvs(0).value(), "membership");

    watchReq.set_registration_id("without-initial");
    watchReq.set_skip_initial_kvs(true);
    watchRsp.Clear();
    DS_ASSERT_OK(service.WatchRange(watchReq, watchRsp));
    EXPECT_GT(watchRsp.watch_id(), 0);
    EXPECT_TRUE(watchRsp.initial_kvs().empty());
    DS_ASSERT_OK(service.Shutdown());
}

TEST_F(CoordinatorStoreTest, CoordinatorServiceForwardsStoreOperationsAndMarksLeader)
{
    coordinator::CoordinatorServiceImpl service(HostPort("127.0.0.1", 18480));
    DS_ASSERT_OK(service.Init());
    SetRecoveryReady(service);
    DS_ASSERT_OK(service.Start());

    coordinator::PutReqPb putReq;
    putReq.set_key("/datasystem/store-forwarding/cluster/127.0.0.1:31501");
    putReq.set_value("value");
    coordinator::PutRspPb putRsp;
    DS_ASSERT_OK(service.Put(putReq, putRsp));
    ASSERT_EQ(putRsp.header().state(), coordinator::ResponseHeader::SERVING);
    ASSERT_TRUE(putRsp.header().leader_address().empty());
    ASSERT_EQ(putRsp.version(), 1);
    ASSERT_GT(putRsp.revision(), 0);

    coordinator::RangeReqPb rangeReq;
    rangeReq.set_key(putReq.key());
    coordinator::RangeRspPb rangeRsp;
    DS_ASSERT_OK(service.Range(rangeReq, rangeRsp));
    ASSERT_EQ(rangeRsp.header().state(), coordinator::ResponseHeader::SERVING);
    ASSERT_EQ(rangeRsp.kvs_size(), 1);
    ASSERT_EQ(rangeRsp.kvs(0).key(), putReq.key());
    ASSERT_EQ(rangeRsp.kvs(0).value(), "value");
    ASSERT_EQ(rangeRsp.kvs(0).version(), putRsp.version());
}

TEST_F(CoordinatorStoreTest, MemoryKvStoreSupportsPutRangeCasAndDelete)
{
    MemoryKvStore store;
    std::vector<std::shared_ptr<WatchEvent>> events;
    store.SetMutationCallback([&events](std::shared_ptr<WatchEvent> event) { events.push_back(std::move(event)); });

    int64_t version = 0;
    int64_t revision = 0;
    uint64_t ttlGeneration = 0;
    DS_ASSERT_OK(store.Put("/a", "1", 0, 0, version, revision, ttlGeneration));
    ASSERT_EQ(version, 1);
    ASSERT_EQ(revision, 2);

    DS_ASSERT_OK(store.Put("/a", "2", 0, version, version, revision, ttlGeneration));
    ASSERT_EQ(version, 2);

    int64_t badVersion = 0;
    int64_t badRevision = 0;
    uint64_t badTtlGeneration = 0;
    ASSERT_TRUE(store.Put("/a", "3", 0, 1, badVersion, badRevision, badTtlGeneration).IsError());

    std::vector<KeyValueEntry> kvs;
    int64_t rangeRevision = 0;
    store.Range("/a", "", kvs, rangeRevision);
    ASSERT_EQ(kvs.size(), 1ul);
    EXPECT_TRUE(store.HasKeyInRange("/a", ""));
    EXPECT_TRUE(store.HasKeyInRange("/a", "/b"));
    EXPECT_FALSE(store.HasKeyInRange("/", "/a"));
    ASSERT_EQ(kvs[0].value, "2");

    int64_t deleted = 0;
    std::vector<KeyValueEntry> deletedEntries;
    store.Delete("/a", "", deleted, revision, deletedEntries);
    ASSERT_EQ(deleted, 1);
    ASSERT_EQ(deletedEntries.size(), 1ul);
    ASSERT_EQ(events.size(), 3ul);
    ASSERT_EQ(events[0]->type, WatchEvent::Type::PUT);
    ASSERT_EQ(events[2]->type, WatchEvent::Type::DELETE);
}

TEST_F(CoordinatorStoreTest, MemoryKvStoreRejectsPutFromStaleMembershipIncarnation)
{
    MemoryKvStore store;
    int64_t version = 0;
    int64_t firstRevision = 0;
    uint64_t ttlGeneration = 0;
    DS_ASSERT_OK(store.Put("/membership", "old", 100, COORDINATOR_KEY_NOT_EXISTS_VERSION, version, firstRevision,
                           ttlGeneration));

    int64_t deleted = 0;
    int64_t deleteRevision = 0;
    std::vector<KeyValueEntry> deletedEntries;
    store.Delete("/membership", "", deleted, deleteRevision, deletedEntries);
    ASSERT_EQ(deleted, 1);

    int64_t currentRevision = 0;
    DS_ASSERT_OK(store.Put("/membership", "current", 100, COORDINATOR_KEY_NOT_EXISTS_VERSION, version,
                           currentRevision, ttlGeneration));
    int64_t staleVersion = 0;
    int64_t staleRevision = 0;
    uint64_t staleTtlGeneration = 0;
    EXPECT_EQ(store.Put("/membership", "stale", 100, COORDINATOR_NO_VERSION_CHECK, staleVersion, staleRevision,
                        staleTtlGeneration, firstRevision)
                  .GetCode(),
              K_DATA_INCONSISTENCY);

    std::vector<KeyValueEntry> entries;
    int64_t snapshotRevision = 0;
    store.Range("/membership", "", entries, snapshotRevision);
    ASSERT_EQ(entries.size(), 1);
    EXPECT_EQ(entries.front().value, "current");
    EXPECT_EQ(entries.front().modRevision, currentRevision);
}

TEST_F(CoordinatorStoreTest, MemoryKvStoreRejectsPutAfterGlobalRevisionChanges)
{
    MemoryKvStore store;
    int64_t version = 0;
    int64_t revision = 0;
    uint64_t ttlGeneration = 0;
    DS_ASSERT_OK(store.Put("/membership", "ready", 100, COORDINATOR_KEY_NOT_EXISTS_VERSION, version, revision,
                           ttlGeneration));
    const int64_t membershipSnapshotRevision = store.CurrentRevision();
    DS_ASSERT_OK(store.Put("/other", "changed", 0, COORDINATOR_KEY_NOT_EXISTS_VERSION, version, revision,
                           ttlGeneration));

    int64_t topologyVersion = 0;
    int64_t topologyRevision = 0;
    uint64_t topologyTtlGeneration = 0;
    EXPECT_EQ(store.Put("/topology", "next", 0, COORDINATOR_KEY_NOT_EXISTS_VERSION, topologyVersion,
                        topologyRevision, topologyTtlGeneration, COORDINATOR_NO_MOD_REVISION_CHECK,
                        membershipSnapshotRevision)
                  .GetCode(),
              K_DATA_INCONSISTENCY);

    std::vector<KeyValueEntry> entries;
    int64_t rangeRevision = 0;
    store.Range("/topology", "", entries, rangeRevision);
    EXPECT_TRUE(entries.empty());
}

TEST_F(CoordinatorStoreTest, MemoryKvStoreRejectsKeepAliveFromStaleMembershipIncarnation)
{
    MemoryKvStore store;
    int64_t version = 0;
    int64_t firstRevision = 0;
    uint64_t ttlGeneration = 0;
    DS_ASSERT_OK(store.Put("/membership", "old", 100, COORDINATOR_KEY_NOT_EXISTS_VERSION, version, firstRevision,
                           ttlGeneration));

    int64_t currentRevision = 0;
    DS_ASSERT_OK(store.Put("/membership", "current", 100, COORDINATOR_NO_VERSION_CHECK, version, currentRevision,
                           ttlGeneration));
    int64_t ttlMs = 0;
    int64_t remainingTtlMs = 0;
    int64_t keepAliveRevision = 0;
    uint64_t keepAliveGeneration = 0;
    EXPECT_EQ(store.KeepAlive("/membership", ttlMs, remainingTtlMs, keepAliveRevision, keepAliveGeneration,
                              firstRevision)
                  .GetCode(),
              K_TRY_AGAIN);
    DS_ASSERT_OK(store.KeepAlive("/membership", ttlMs, remainingTtlMs, keepAliveRevision, keepAliveGeneration,
                                currentRevision));
}

TEST_F(CoordinatorStoreTest, MemoryKvStoreRejectsDeleteFromStaleMembershipIncarnation)
{
    MemoryKvStore store;
    int64_t version = 0;
    int64_t firstRevision = 0;
    uint64_t ttlGeneration = 0;
    DS_ASSERT_OK(store.Put("/membership", "old", 100, COORDINATOR_KEY_NOT_EXISTS_VERSION, version, firstRevision,
                           ttlGeneration));
    int64_t currentRevision = 0;
    DS_ASSERT_OK(store.Put("/membership", "current", 100, COORDINATOR_NO_VERSION_CHECK, version, currentRevision,
                           ttlGeneration));

    int64_t deleted = 0;
    int64_t deleteRevision = 0;
    std::vector<KeyValueEntry> deletedEntries;
    EXPECT_EQ(store.Delete("/membership", "", deleted, deleteRevision, deletedEntries, firstRevision).GetCode(),
              K_TRY_AGAIN);
    std::vector<KeyValueEntry> entries;
    int64_t snapshotRevision = 0;
    store.Range("/membership", "", entries, snapshotRevision);
    ASSERT_EQ(entries.size(), 1);
    EXPECT_EQ(entries.front().value, "current");
    EXPECT_EQ(entries.front().modRevision, currentRevision);
}

TEST_F(CoordinatorStoreTest, MemoryKvStorePutWithZeroVersionRequiresMissingKey)
{
    MemoryKvStore store;
    std::vector<std::shared_ptr<WatchEvent>> events;
    store.SetMutationCallback([&events](std::shared_ptr<WatchEvent> event) { events.push_back(std::move(event)); });

    int64_t version = 0;
    int64_t revision = 0;
    uint64_t ttlGeneration = 0;
    DS_ASSERT_OK(store.Put("/cas/create", "1", 0, 0, version, revision, ttlGeneration));
    ASSERT_EQ(version, 1);

    int64_t overwriteVersion = 0;
    int64_t overwriteRevision = 0;
    uint64_t overwriteTtlGeneration = 0;
    auto status = store.Put("/cas/create", "2", 0, 0, overwriteVersion, overwriteRevision, overwriteTtlGeneration);
    ASSERT_EQ(status.GetCode(), K_DUPLICATED);

    std::vector<KeyValueEntry> kvs;
    int64_t rangeRevision = 0;
    store.Range("/cas/create", "", kvs, rangeRevision);
    ASSERT_EQ(kvs.size(), 1ul);
    ASSERT_EQ(kvs[0].value, "1");
    ASSERT_EQ(events.size(), 1ul);
    ASSERT_EQ(events[0]->type, WatchEvent::Type::PUT);
}

TEST_F(CoordinatorStoreTest, MemoryKvStorePutWithoutVersionCheckCreatesAndOverwrites)
{
    MemoryKvStore store;

    int64_t version = 0;
    int64_t revision = 0;
    uint64_t ttlGeneration = 0;
    DS_ASSERT_OK(store.Put("/put/no-check", "1", 0, COORDINATOR_NO_VERSION_CHECK, version, revision, ttlGeneration));
    ASSERT_EQ(version, 1);

    DS_ASSERT_OK(store.Put("/put/no-check", "2", 0, COORDINATOR_NO_VERSION_CHECK, version, revision, ttlGeneration));
    ASSERT_EQ(version, 2);

    std::vector<KeyValueEntry> kvs;
    int64_t rangeRevision = 0;
    store.Range("/put/no-check", "", kvs, rangeRevision);
    ASSERT_EQ(kvs.size(), 1ul);
    ASSERT_EQ(kvs[0].value, "2");
}

TEST_F(CoordinatorStoreTest, CoordinatorStorePutPropagatesExpectedVersionSemantics)
{
    int64_t version = 0;
    int64_t revision = 0;
    DS_ASSERT_OK(store_->Put("/coordinator/cas", "1", 0, 0, version, revision));
    ASSERT_EQ(version, 1);

    int64_t overwriteVersion = 0;
    int64_t overwriteRevision = 0;
    auto status = store_->Put("/coordinator/cas", "2", 0, 0, overwriteVersion, overwriteRevision);
    ASSERT_EQ(status.GetCode(), K_DUPLICATED);

    DS_ASSERT_OK(store_->Put("/coordinator/cas", "2", 0, COORDINATOR_NO_VERSION_CHECK, version, revision));
    ASSERT_EQ(version, 2);

    std::vector<KeyValueEntry> kvs;
    int64_t rangeRevision = 0;
    DS_ASSERT_OK(store_->Range("/coordinator/cas", "", kvs, rangeRevision));
    ASSERT_EQ(kvs.size(), 1ul);
    ASSERT_EQ(kvs[0].value, "2");
}

TEST_F(CoordinatorStoreTest, CoordinatorStoreCreateIfAbsentAllowsOnlyOneConcurrentWriter)
{
    constexpr int THREAD_COUNT = 8;
    std::atomic<int> successCount{ 0 };
    std::vector<std::thread> threads;

    for (int i = 0; i < THREAD_COUNT; ++i) {
        threads.emplace_back([this, i, &successCount] {
            int64_t version = 0;
            int64_t revision = 0;
            auto status = store_->Put("/coordinator/create-once", std::to_string(i), 0, 0, version, revision);
            if (status.IsOk()) {
                ASSERT_EQ(version, 1);
                successCount.fetch_add(1);
            } else {
                ASSERT_EQ(status.GetCode(), K_DUPLICATED);
            }
        });
    }

    for (auto &thread : threads) {
        thread.join();
    }

    ASSERT_EQ(successCount.load(), 1);

    std::vector<KeyValueEntry> kvs;
    int64_t rangeRevision = 0;
    DS_ASSERT_OK(store_->Range("/coordinator/create-once", "", kvs, rangeRevision));
    ASSERT_EQ(kvs.size(), 1ul);
    ASSERT_EQ(kvs[0].version, 1);
}

TEST_F(CoordinatorStoreTest, WatchRegistryMatchesSingleKeyAndRange)
{
    WatchRegistry registry;
    int64_t single = registry.Register("/ring/1/key", "", "single");
    int64_t range = registry.Register("/ring/1", "/ring/9", "range");
    int64_t outside = registry.Register("/node/1", "/node/9", "outside");

    std::vector<std::shared_ptr<WatcherEntry>> matched;
    registry.MatchWatchers("/ring/1/key", matched);
    ASSERT_EQ(matched.size(), 2ul);

    std::vector<int64_t> ids;
    for (auto &entry : matched) {
        ids.push_back(entry->watchId);
    }
    ASSERT_NE(std::find(ids.begin(), ids.end(), single), ids.end());
    ASSERT_NE(std::find(ids.begin(), ids.end(), range), ids.end());
    ASSERT_EQ(std::find(ids.begin(), ids.end(), outside), ids.end());

    DS_ASSERT_OK(registry.Cancel(single, "single"));
    matched.clear();
    registry.MatchWatchers("/ring/1/key", matched);
    ASSERT_EQ(matched.size(), 1ul);
    ASSERT_EQ(matched[0]->watchId, range);
}

TEST_F(CoordinatorStoreTest, WatchRegistryHandlesGroupedRangeAndHighFrequencyCancel)
{
    WatchRegistry registry;
    constexpr int WATCHER_COUNT = 1000;
    std::vector<int64_t> watchIds;
    watchIds.reserve(WATCHER_COUNT);

    for (int i = 0; i < WATCHER_COUNT; ++i) {
        watchIds.push_back(registry.Register("/ring/1", "/ring/9", "addr" + std::to_string(i)));
    }

    for (int i = 0; i < WATCHER_COUNT; i += 2) {
        DS_ASSERT_OK(registry.Cancel(watchIds[i], "addr" + std::to_string(i)));
    }

    std::vector<std::shared_ptr<WatcherEntry>> matched;
    registry.MatchWatchers("/ring/1/key", matched);
    ASSERT_EQ(matched.size(), static_cast<size_t>(WATCHER_COUNT / 2));

    std::unordered_set<int64_t> matchedIds;
    for (const auto &entry : matched) {
        matchedIds.insert(entry->watchId);
    }
    for (int i = 0; i < WATCHER_COUNT; ++i) {
        if (i % 2 == 0) {
            ASSERT_EQ(matchedIds.count(watchIds[i]), 0ul);
        } else {
            ASSERT_EQ(matchedIds.count(watchIds[i]), 1ul);
        }
    }
}

TEST_F(CoordinatorStoreTest, WatchDispatcherTracksChannelCount)
{
    metrics::ResetKvMetricsForTest();
    DS_ASSERT_OK(metrics::InitKvMetrics());
    Raii resetMetrics([] { metrics::ResetKvMetricsForTest(); });
    const auto expectChannelCount = [](uint64_t count) {
        const auto expected = "\"name\":\"coordinator_watch_channels\",\"total\":" + std::to_string(count);
        for (int i = 0; i < 200; ++i) {
            std::string summary;
            for (const auto &part : metrics::DumpSummariesForTest()) {
                summary += part;
            }
            if (summary.find(expected) != std::string::npos) {
                return;
            }
            std::this_thread::sleep_for(std::chrono::milliseconds(10));
        }
        FAIL() << "Expected channel count metric: " << count;
    };
    const auto enqueueEvent = [this](int64_t revision) {
        auto event = std::make_shared<WatchEvent>();
        event->type = WatchEvent::Type::PUT;
        event->entry = KeyValueEntry{ "/metrics", "value", revision, revision };
        event->revision = revision;
        dispatcher_->Enqueue(std::move(event));
    };

    dispatcher_->AddChannel(1, "worker-a");
    dispatcher_->AddChannel(1, "worker-b");
    dispatcher_->AddChannel(2, "worker-b");
    expectChannelCount(2);
    enqueueEvent(1);
    dispatcher_->RemoveChannel(1);
    dispatcher_->RemoveChannelsByWatcher("worker-b");
    enqueueEvent(2);
    expectChannelCount(0);

    std::string summary;
    for (const auto &part : metrics::DumpSummariesForTest()) {
        summary += part;
    }
    EXPECT_NE(summary.find("\"name\":\"coordinator_watch_fan_out_events_total\",\"total\":2"), std::string::npos);
}

TEST_F(CoordinatorStoreTest, WatchDispatcherWaitsForSnapshotRevisionBeforeDispatch)
{
    int64_t watchId = registry_->Register("/barrier", "", "addr");
    dispatcher_->AddChannel(watchId, "addr");

    auto oldEvent = std::make_shared<WatchEvent>();
    oldEvent->type = WatchEvent::Type::PUT;
    oldEvent->entry = KeyValueEntry{ "/barrier", "old", 1, 2 };
    oldEvent->revision = 2;
    dispatcher_->Enqueue(oldEvent);

    auto newEvent = std::make_shared<WatchEvent>();
    newEvent->type = WatchEvent::Type::PUT;
    newEvent->entry = KeyValueEntry{ "/barrier", "new", 2, 3 };
    newEvent->revision = 3;
    dispatcher_->Enqueue(newEvent);

    ASSERT_FALSE(dispatcher_->WaitEventCount(watchId, 1, 200));

    dispatcher_->SetSnapshotRevision(watchId, 2);
    ASSERT_TRUE(dispatcher_->WaitEventCount(watchId, 1));
    auto events = dispatcher_->GetEvents(watchId);
    ASSERT_EQ(events.size(), 1ul);
    ASSERT_EQ(events[0]->entry.value, "new");
}

TEST_F(CoordinatorStoreTest, WatchDispatcherFansOutEventsAndFiltersSnapshotRevision)
{
    int64_t watchId = registry_->Register("/k", "", "addr");
    dispatcher_->AddChannel(watchId, "addr");
    dispatcher_->SetSnapshotRevision(watchId, 10);

    auto oldEvent = std::make_shared<WatchEvent>();
    oldEvent->type = WatchEvent::Type::PUT;
    oldEvent->entry = KeyValueEntry{ "/k", "old", 1, 9 };
    oldEvent->revision = 9;
    dispatcher_->Enqueue(oldEvent);

    auto newEvent = std::make_shared<WatchEvent>();
    newEvent->type = WatchEvent::Type::PUT;
    newEvent->entry = KeyValueEntry{ "/k", "new", 2, 11 };
    newEvent->revision = 11;
    dispatcher_->Enqueue(newEvent);

    ASSERT_TRUE(dispatcher_->WaitEventCount(watchId, 1));
    auto events = dispatcher_->GetEvents(watchId);
    ASSERT_EQ(events.size(), 1ul);
    ASSERT_EQ(events[0]->entry.value, "new");
}

TEST_F(CoordinatorStoreTest, WatchDispatcherLimitsDoNotifyBatchSize)
{
    int64_t watchId = registry_->Register("/batch", "", "addr");
    dispatcher_->AddChannel(watchId, "addr");
    dispatcher_->SetSnapshotRevision(watchId, 1);

    constexpr int EVENT_COUNT = 100;
    constexpr size_t MAX_BATCH_SIZE = 32;
    for (int i = 0; i < EVENT_COUNT; ++i) {
        auto event = std::make_shared<WatchEvent>();
        event->type = WatchEvent::Type::PUT;
        event->entry = KeyValueEntry{ "/batch", std::to_string(i), i + 1, i + 2 };
        event->revision = i + 2;
        dispatcher_->Enqueue(event);
    }

    ASSERT_TRUE(dispatcher_->WaitEventCount(watchId, EVENT_COUNT));
    ASSERT_LE(dispatcher_->GetMaxBatchSize(watchId), MAX_BATCH_SIZE);
}

TEST_F(CoordinatorStoreTest, WatchDispatcherStopsMergingAfterBatchCrossesByteThreshold)
{
    int64_t watchId = registry_->Register("/large", "", "addr");
    dispatcher_->AddChannel(watchId, "addr");
    constexpr size_t FIRST_EVENT_BYTES = 200 * 1'024;
    constexpr size_t SECOND_EVENT_BYTES = 100 * 1'024;
    const std::vector<size_t> valueSizes{ FIRST_EVENT_BYTES, SECOND_EVENT_BYTES, 1 };
    for (int64_t revision = 2; revision <= 4; ++revision) {
        auto event = std::make_shared<WatchEvent>();
        event->type = WatchEvent::Type::PUT;
        event->entry = KeyValueEntry{ "/large", std::string(valueSizes[revision - 2], 'x'), revision - 1, revision };
        event->revision = revision;
        dispatcher_->Enqueue(std::move(event));
    }
    dispatcher_->SetSnapshotRevision(watchId, 1);

    ASSERT_TRUE(dispatcher_->WaitEventCount(watchId, 3));
    const auto events = dispatcher_->GetEvents(watchId);
    ASSERT_EQ(events.size(), 3UL);
    EXPECT_EQ(events[0]->revision, 2);
    EXPECT_EQ(events[1]->revision, 3);
    EXPECT_EQ(events[2]->revision, 4);
    const auto batchSizes = dispatcher_->GetBatchSizes(watchId);
    ASSERT_EQ(batchSizes.size(), 2UL);
    EXPECT_EQ(batchSizes[0] + batchSizes[1], 3UL);
    EXPECT_LE(*std::max_element(batchSizes.begin(), batchSizes.end()), 2UL);
}

TEST_F(CoordinatorStoreTest, WatchDispatcherSendsSingleEventLargerThanLegacyLimit)
{
    int64_t watchId = registry_->Register("/oversized", "", "addr");
    dispatcher_->AddChannel(watchId, "addr");
    constexpr size_t LEGACY_BATCH_LIMIT_BYTES = 8 * 1'024 * 1'024;
    auto event = std::make_shared<WatchEvent>();
    event->type = WatchEvent::Type::PUT;
    event->entry = KeyValueEntry{ "/oversized", std::string(LEGACY_BATCH_LIMIT_BYTES + 1, 'x'), 1, 2 };
    event->revision = 2;
    dispatcher_->Enqueue(std::move(event));
    dispatcher_->SetSnapshotRevision(watchId, 1);

    ASSERT_TRUE(dispatcher_->WaitEventCount(watchId, 1));
    const auto events = dispatcher_->GetEvents(watchId);
    ASSERT_EQ(events.size(), 1UL);
    EXPECT_EQ(events.front()->type, WatchEvent::Type::PUT);
    EXPECT_EQ(events.front()->entry.value.size(), LEGACY_BATCH_LIMIT_BYTES + 1);
    EXPECT_EQ(dispatcher_->GetBatchSizes(watchId), (std::vector<size_t>{ 1 }));
}

TEST_F(CoordinatorStoreTest, WatchDispatcherRetriesFailedNotify)
{
    auto registry = std::make_shared<WatchRegistry>();
    auto dispatcher = std::make_shared<FailingWatchDispatcher>(registry.get());
    dispatcher->Start();

    int64_t watchId = registry->Register("/retry", "", "addr");
    dispatcher->AddChannel(watchId, "addr");
    dispatcher->SetSnapshotRevision(watchId, 1);

    auto event = std::make_shared<WatchEvent>();
    event->type = WatchEvent::Type::PUT;
    event->entry = KeyValueEntry{ "/retry", "value", 1, 2 };
    event->revision = 2;
    dispatcher->Enqueue(event);

    ASSERT_TRUE(dispatcher->WaitEventCount(watchId, 1));
    ASSERT_GE(dispatcher->GetNotifyAttempts(), 2);
    dispatcher->Stop();
}

TEST_F(CoordinatorStoreTest, WatchDispatcherCommitsSuccessfulBatchByMaxRevision)
{
    auto registry = std::make_shared<WatchRegistry>();
    auto dispatcher = std::make_shared<BlockingWatchDispatcher>(registry.get());
    dispatcher->Start();

    int64_t watchId = registry->Register("/same-revision", "", "addr");
    dispatcher->AddChannel(watchId, "addr");
    dispatcher->SetSnapshotRevision(watchId, 1);

    auto firstEvent = std::make_shared<WatchEvent>();
    firstEvent->type = WatchEvent::Type::PUT;
    firstEvent->entry = KeyValueEntry{ "/same-revision", "first", 1, 2 };
    firstEvent->revision = 2;
    dispatcher->Enqueue(firstEvent);
    ASSERT_TRUE(dispatcher->WaitNotifyStarted());

    constexpr int QUEUED_EVENT_COUNT = 100;
    for (int i = 0; i < QUEUED_EVENT_COUNT; ++i) {
        auto event = std::make_shared<WatchEvent>();
        event->type = WatchEvent::Type::PUT;
        event->entry = KeyValueEntry{ "/same-revision", std::to_string(i), i + 2, 2 };
        event->revision = 2;
        dispatcher->Enqueue(event);
    }

    std::this_thread::sleep_for(std::chrono::milliseconds(200));
    dispatcher->Unblock();
    ASSERT_TRUE(dispatcher->WaitEventCount(watchId, 1));
    std::this_thread::sleep_for(std::chrono::milliseconds(200));
    auto events = dispatcher->GetEvents(watchId);
    ASSERT_EQ(events.size(), 1ul);
    ASSERT_EQ(events[0]->entry.value, "first");
    dispatcher->Stop();
}

TEST_F(CoordinatorStoreTest, MemoryKvStoreTtlGenerationProtectsKeepAliveFromStaleExpiry)
{
    MemoryKvStore store;
    int64_t version = 0;
    int64_t revision = 0;
    uint64_t ttlGeneration = 0;
    DS_ASSERT_OK(store.Put("/ttl/generation", "v", 100, 0, version, revision, ttlGeneration));
    ASSERT_EQ(ttlGeneration, 1ul);

    int64_t ttlMs = 0;
    int64_t remainingTtlMs = 0;
    int64_t keepAliveRevision = 0;
    uint64_t keepAliveGeneration = 0;
    DS_ASSERT_OK(store.KeepAlive("/ttl/generation", ttlMs, remainingTtlMs, keepAliveRevision, keepAliveGeneration));
    ASSERT_EQ(keepAliveRevision, revision);
    ASSERT_GT(keepAliveGeneration, ttlGeneration);

    ASSERT_FALSE(store.DeleteIfTtlExpired("/ttl/generation", revision, ttlGeneration));

    std::vector<KeyValueEntry> kvs;
    int64_t rangeRevision = 0;
    store.Range("/ttl/generation", "", kvs, rangeRevision);
    ASSERT_EQ(kvs.size(), 1ul);
    ASSERT_EQ(kvs[0].value, "v");

    ASSERT_TRUE(store.DeleteIfTtlExpired("/ttl/generation", keepAliveRevision, keepAliveGeneration));
    kvs.clear();
    store.Range("/ttl/generation", "", kvs, rangeRevision);
    ASSERT_TRUE(kvs.empty());
}

TEST_F(CoordinatorStoreTest, KeepAliveInvalidatesStaleExpirySchedule)
{
    int64_t version = 0;
    int64_t revision = 0;
    DS_ASSERT_OK(store_->Put("/ttl/keepalive", "v", 100, 0, version, revision));

    clock_->AdvanceMs(90);
    int64_t ttlMs = 0;
    int64_t remainingTtlMs = 0;
    DS_ASSERT_OK(store_->KeepAlive("/ttl/keepalive", ttlMs, remainingTtlMs));
    ASSERT_EQ(ttlMs, 100);
    ASSERT_EQ(remainingTtlMs, 100);

    clock_->AdvanceMs(20);
    std::vector<KeyValueEntry> kvs;
    int64_t rangeRevision = 0;
    DS_ASSERT_OK(store_->Range("/ttl/keepalive", "", kvs, rangeRevision));
    ASSERT_EQ(kvs.size(), 1ul);
    ASSERT_EQ(kvs[0].value, "v");

    clock_->AdvanceMs(100);
    bool expired = false;
    for (int i = 0; i < 20; ++i) {
        kvs.clear();
        DS_ASSERT_OK(store_->Range("/ttl/keepalive", "", kvs, rangeRevision));
        if (kvs.empty()) {
            expired = true;
            break;
        }
        std::this_thread::sleep_for(std::chrono::milliseconds(50));
    }
    ASSERT_TRUE(expired);
}

TEST_F(CoordinatorStoreTest, TtlManagerScheduleUpdatesSameKeyExpiry)
{
    std::vector<std::string> expiredKeys;
    std::mutex mutex;
    std::condition_variable cv;
    TtlManager manager(clock_);
    manager.SetExpireCallback([&](const std::string &key, int64_t revision, uint64_t ttlGeneration) {
        (void)revision;
        (void)ttlGeneration;
        {
            std::lock_guard<std::mutex> lock(mutex);
            expiredKeys.push_back(key);
        }
        cv.notify_all();
        return true;
    });
    manager.Start();

    DS_ASSERT_OK(manager.Schedule("/ttl/key1", 100, 1, 1));
    DS_ASSERT_OK(manager.Schedule("/ttl/key2", 100, 2, 1));

    clock_->AdvanceMs(90);
    DS_ASSERT_OK(manager.Schedule("/ttl/key1", 100, 1, 2));

    clock_->AdvanceMs(20);
    {
        std::unique_lock<std::mutex> lock(mutex);
        ASSERT_TRUE(cv.wait_for(lock, std::chrono::milliseconds(1000), [&] { return expiredKeys.size() == 1; }));
    }
    ASSERT_EQ(expiredKeys[0], "/ttl/key2");

    clock_->AdvanceMs(100);
    {
        std::unique_lock<std::mutex> lock(mutex);
        ASSERT_TRUE(cv.wait_for(lock, std::chrono::milliseconds(1000), [&] { return expiredKeys.size() == 2; }));
    }
    ASSERT_EQ(expiredKeys[1], "/ttl/key1");

    manager.Stop();
}

TEST_F(CoordinatorStoreTest, TtlManagerScheduleReplacesPreviousExpiry)
{
    std::vector<std::string> expiredKeys;
    std::mutex mutex;
    std::condition_variable cv;
    TtlManager manager(clock_);
    manager.SetExpireCallback([&](const std::string &key, int64_t revision, uint64_t ttlGeneration) {
        (void)revision;
        (void)ttlGeneration;
        {
            std::lock_guard<std::mutex> lock(mutex);
            expiredKeys.push_back(key);
        }
        cv.notify_all();
        return true;
    });
    manager.Start();

    DS_ASSERT_OK(manager.Schedule("/ttl", 100, 1, 1));
    clock_->AdvanceMs(50);
    DS_ASSERT_OK(manager.Schedule("/ttl", 100, 1, 2));

    clock_->AdvanceMs(60);
    {
        std::unique_lock<std::mutex> lock(mutex);
        ASSERT_FALSE(cv.wait_for(lock, std::chrono::milliseconds(120), [&] { return !expiredKeys.empty(); }));
    }

    clock_->AdvanceMs(50);
    {
        std::unique_lock<std::mutex> lock(mutex);
        ASSERT_TRUE(cv.wait_for(lock, std::chrono::milliseconds(1000), [&] { return expiredKeys.size() == 1; }));
    }
    ASSERT_EQ(expiredKeys[0], "/ttl");

    manager.Stop();
}

TEST_F(CoordinatorStoreTest, CoordinatorStoreIntegratesPutRangeWatchDeleteAndTtl)
{
    int64_t version = 0;
    int64_t revision = 0;
    DS_ASSERT_OK(store_->Put("/ring/1/key", "v1", 100, 0, version, revision));

    std::vector<KeyValueEntry> initial;
    int64_t watchId = 0;
    DS_ASSERT_OK(store_->WatchRange("/ring/1", "/ring/9", "addr", "", watchId, initial));
    ASSERT_EQ(initial.size(), 1ul);
    ASSERT_EQ(initial[0].key, "/ring/1/key");

    DS_ASSERT_OK(store_->Put("/ring/1/key", "v2", 0, version, version, revision));
    ASSERT_TRUE(dispatcher_->WaitEventCount(watchId, 1));
    auto events = dispatcher_->GetEvents(watchId);
    ASSERT_EQ(events.back()->type, WatchEvent::Type::PUT);
    ASSERT_EQ(events.back()->entry.value, "v2");

    int64_t ttlMs = 0;
    int64_t remainingTtlMs = 0;
    ASSERT_TRUE(store_->KeepAlive("/ring/1/key", ttlMs, remainingTtlMs).IsError());

    DS_ASSERT_OK(store_->Put("/ring/1/key", "v3", 100, version, version, revision));
    DS_ASSERT_OK(store_->KeepAlive("/ring/1/key", ttlMs, remainingTtlMs));
    ASSERT_EQ(ttlMs, 100);

    clock_->AdvanceMs(150);
    ASSERT_TRUE(dispatcher_->WaitEventCount(watchId, 3));
    events = dispatcher_->GetEvents(watchId);
    ASSERT_EQ(events.back()->type, WatchEvent::Type::DELETE);

    std::vector<KeyValueEntry> kvs;
    int64_t rangeRevision = 0;
    DS_ASSERT_OK(store_->Range("/ring/1/key", "", kvs, rangeRevision));
    ASSERT_TRUE(kvs.empty());
}

TEST_F(CoordinatorStoreTest, WatchDispatcherDropsDoorbellWhenPendingQueueIsFull)
{
    dispatcher_->Stop();
    constexpr size_t WATCH_PENDING_QUEUE_LIMIT = 10000;
    for (size_t i = 0; i < WATCH_PENDING_QUEUE_LIMIT; ++i) {
        auto event = std::make_shared<WatchEvent>();
        event->type = WatchEvent::Type::PUT;
        event->entry = KeyValueEntry{ "/pending/" + std::to_string(i), "v", 1, static_cast<int64_t>(i + 2) };
        event->revision = static_cast<int64_t>(i + 2);
        dispatcher_->Enqueue(std::move(event));
    }
    ASSERT_EQ(dispatcher_->GetPendingEventCount(), WATCH_PENDING_QUEUE_LIMIT);

    std::atomic<bool> enqueueDone{ false };
    std::thread writer([this, &enqueueDone] {
        auto event = std::make_shared<WatchEvent>();
        event->type = WatchEvent::Type::PUT;
        event->entry = KeyValueEntry{ "/pending/blocked", "v", 1, 10002 };
        event->revision = 10002;
        dispatcher_->Enqueue(std::move(event));
        enqueueDone.store(true, std::memory_order_release);
    });

    for (int i = 0; i < 10 && !enqueueDone.load(std::memory_order_acquire); ++i) {
        std::this_thread::sleep_for(std::chrono::milliseconds(10));
    }
    const bool completedWithoutDrain = enqueueDone.load(std::memory_order_acquire);
    const size_t pendingBeforeDrain = dispatcher_->GetPendingEventCount();

    dispatcher_->Start();
    for (int i = 0; i < 100 && !enqueueDone.load(std::memory_order_acquire); ++i) {
        std::this_thread::sleep_for(std::chrono::milliseconds(10));
    }
    ASSERT_TRUE(enqueueDone.load(std::memory_order_acquire));
    writer.join();
    ASSERT_TRUE(completedWithoutDrain);
    ASSERT_EQ(pendingBeforeDrain, WATCH_PENDING_QUEUE_LIMIT);
}

TEST_F(CoordinatorStoreTest, StartRunsTtlAndWatchDispatcher)
{
    auto memStore = std::make_shared<MemoryKvStore>();
    auto registry = std::make_shared<WatchRegistry>();
    auto dispatcher = std::make_shared<MockWatchDispatcher>(registry.get());
    auto clock = std::make_shared<SteadyClockMock>();
    auto ttlManager = std::make_shared<TtlManager>(clock);
    auto store = std::make_unique<CoordinatorStore>(memStore, registry, dispatcher, ttlManager);
    DS_ASSERT_OK(store->Start());

    int64_t watchId = 0;
    std::vector<KeyValueEntry> initial;
    DS_ASSERT_OK(store->WatchRange("/auto/key", "", "addr", "", watchId, initial));

    int64_t version = 0;
    int64_t revision = 0;
    DS_ASSERT_OK(store->Put("/auto/key", "v", 100, 0, version, revision));
    ASSERT_TRUE(dispatcher->WaitEventCount(watchId, 1));

    clock->AdvanceMs(150);
    ASSERT_TRUE(dispatcher->WaitEventCount(watchId, 2));
    auto events = dispatcher->GetEvents(watchId);
    ASSERT_EQ(events.back()->type, WatchEvent::Type::DELETE);
}

TEST_F(CoordinatorStoreTest, WatchRangeSnapshotDoesNotReplayInitialData)
{
    int64_t version = 0;
    int64_t revision = 0;
    DS_ASSERT_OK(store_->Put("/snapshot/key", "v1", 0, 0, version, revision));

    int64_t watchId = 0;
    std::vector<KeyValueEntry> initial;
    DS_ASSERT_OK(store_->WatchRange("/snapshot/", "/snapshot0", "addr", "", watchId, initial));
    ASSERT_EQ(initial.size(), 1ul);
    ASSERT_EQ(initial[0].value, "v1");
    ASSERT_FALSE(dispatcher_->WaitEventCount(watchId, 1, 200));

    DS_ASSERT_OK(store_->Put("/snapshot/key", "v2", 0, version, version, revision));
    ASSERT_TRUE(dispatcher_->WaitEventCount(watchId, 1));
    auto events = dispatcher_->GetEvents(watchId);
    ASSERT_EQ(events.size(), 1ul);
    ASSERT_EQ(events[0]->entry.value, "v2");
}

TEST_F(CoordinatorStoreTest, WatchSnapshotRevisionIncludesDeletedKeysAndEmptyRanges)
{
    int64_t version = 0;
    int64_t revision = 0;
    DS_ASSERT_OK(store_->Put("/initial/a", "a", 0, 0, version, revision));
    const auto firstRevision = revision;
    DS_ASSERT_OK(store_->Put("/initial/b", "b", 0, 0, version, revision));
    int64_t deleted = 0;
    DS_ASSERT_OK(store_->DeleteRange("/initial/b", "", deleted, revision));
    int64_t watchId = 0;
    int64_t initialRevision = 0;
    std::vector<KeyValueEntry> initial;
    DS_ASSERT_OK(store_->WatchRange("/initial/", "/initial0", "addr", "", watchId, initial, false,
                                    &initialRevision));
    ASSERT_EQ(initial.size(), 1U);
    EXPECT_EQ(initial.front().modRevision, firstRevision);
    EXPECT_EQ(initialRevision, revision);
    EXPECT_GT(initialRevision, firstRevision);
    initial.clear();
    DS_ASSERT_OK(store_->WatchRange("/empty/", "/empty0", "addr", "", watchId, initial, false,
                                    &initialRevision));
    EXPECT_TRUE(initial.empty());
    EXPECT_EQ(initialRevision, revision);
}

TEST_F(CoordinatorStoreTest, WatchRangeSkipsInitialSnapshotAndDeliversSubsequentChanges)
{
    int64_t version = 0;
    int64_t revision = 0;
    DS_ASSERT_OK(store_->Put("/skip/key", "v1", 0, 0, version, revision));

    int64_t watchId = 0;
    std::vector<KeyValueEntry> initial(1);
    DS_ASSERT_OK(store_->WatchRange("/skip/", "/skip0", "addr", "skip-initial", watchId, initial, true));
    EXPECT_TRUE(initial.empty());
    int64_t retriedWatchId = 0;
    DS_ASSERT_OK(store_->WatchRange("/skip/", "/skip0", "addr", "skip-initial", retriedWatchId, initial, true));
    EXPECT_EQ(retriedWatchId, watchId);
    EXPECT_TRUE(initial.empty());

    DS_ASSERT_OK(store_->Put("/skip/key", "v2", 0, version, version, revision));
    ASSERT_TRUE(dispatcher_->WaitEventCount(watchId, 1));
    auto events = dispatcher_->GetEvents(watchId);
    ASSERT_EQ(events.size(), 1ul);
    EXPECT_EQ(events[0]->entry.value, "v2");
}

TEST_F(CoordinatorStoreTest, DeleteRangeUsesOneRevisionForDeliveredDeleteEvents)
{
    int64_t version = 0;
    int64_t revision = 0;
    DS_ASSERT_OK(store_->Put("/delete/1", "v1", 0, 0, version, revision));
    DS_ASSERT_OK(store_->Put("/delete/2", "v2", 0, 0, version, revision));
    DS_ASSERT_OK(store_->Put("/delete/3", "v3", 0, 0, version, revision));

    int64_t watchId = 0;
    std::vector<KeyValueEntry> initial;
    DS_ASSERT_OK(store_->WatchRange("/delete/", "/delete0", "addr", "", watchId, initial));
    ASSERT_EQ(initial.size(), 3ul);

    int64_t deleted = 0;
    int64_t deleteRevision = 0;
    DS_ASSERT_OK(store_->DeleteRange("/delete/", "/delete0", deleted, deleteRevision));
    ASSERT_EQ(deleted, 3);
    ASSERT_TRUE(dispatcher_->WaitEventCount(watchId, 1));

    auto events = dispatcher_->GetEvents(watchId);
    ASSERT_FALSE(events.empty());
    for (const auto &event : events) {
        ASSERT_EQ(event->type, WatchEvent::Type::DELETE);
        ASSERT_EQ(event->revision, deleteRevision);
    }
}

TEST_F(CoordinatorStoreTest, WatchRegistryHandlesGroupedSingleKeyAndHighFrequencyCancel)
{
    WatchRegistry registry;
    constexpr int WATCHER_COUNT = 1000;
    std::vector<int64_t> watchIds;
    watchIds.reserve(WATCHER_COUNT);

    for (int i = 0; i < WATCHER_COUNT; ++i) {
        watchIds.push_back(registry.Register("/single/key", "", "addr" + std::to_string(i)));
    }

    for (int i = 0; i < WATCHER_COUNT; i += 2) {
        DS_ASSERT_OK(registry.Cancel(watchIds[i], "addr" + std::to_string(i)));
    }

    std::vector<std::shared_ptr<WatcherEntry>> matched;
    registry.MatchWatchers("/single/key", matched);
    ASSERT_EQ(matched.size(), static_cast<size_t>(WATCHER_COUNT / 2));

    matched.clear();
    registry.MatchWatchers("/single/other", matched);
    ASSERT_TRUE(matched.empty());
}

TEST_F(CoordinatorStoreTest, TtlExpirationUsesRevisionToAvoidDeletingNewerValue)
{
    auto memStore = std::make_shared<MemoryKvStore>();
    TtlManager manager(clock_);
    std::mutex mutex;
    std::condition_variable cv;
    bool callbackStarted = false;
    bool allowDelete = false;
    manager.SetExpireCallback([&](const std::string &key, int64_t revision, uint64_t ttlGeneration) {
        {
            std::lock_guard<std::mutex> lock(mutex);
            callbackStarted = true;
        }
        cv.notify_all();

        std::unique_lock<std::mutex> lock(mutex);
        cv.wait(lock, [&] { return allowDelete; });
        lock.unlock();
        return memStore->DeleteIfTtlExpired(key, revision, ttlGeneration);
    });
    manager.Start();

    int64_t version = 0;
    int64_t oldRevision = 0;
    uint64_t oldTtlGeneration = 0;
    DS_ASSERT_OK(memStore->Put("/ttl/race", "old", 100, 0, version, oldRevision, oldTtlGeneration));
    DS_ASSERT_OK(manager.Schedule("/ttl/race", 100, oldRevision, oldTtlGeneration));

    clock_->AdvanceMs(150);
    {
        std::unique_lock<std::mutex> lock(mutex);
        ASSERT_TRUE(cv.wait_for(lock, std::chrono::milliseconds(1000), [&] { return callbackStarted; }));
    }

    int64_t newRevision = 0;
    uint64_t newTtlGeneration = 0;
    DS_ASSERT_OK(
        memStore->Put("/ttl/race", "new", 100, COORDINATOR_NO_VERSION_CHECK, version, newRevision, newTtlGeneration));
    DS_ASSERT_OK(manager.Schedule("/ttl/race", 100, newRevision, newTtlGeneration));
    {
        std::lock_guard<std::mutex> lock(mutex);
        allowDelete = true;
    }
    cv.notify_all();

    std::this_thread::sleep_for(std::chrono::milliseconds(100));
    std::vector<KeyValueEntry> kvs;
    int64_t rangeRevision = 0;
    memStore->Range("/ttl/race", "", kvs, rangeRevision);
    ASSERT_EQ(kvs.size(), 1ul);
    ASSERT_EQ(kvs[0].value, "new");

    manager.Stop();
}

TEST_F(CoordinatorStoreTest, TtlManagerIgnoresStaleScheduleForSameKey)
{
    std::vector<std::string> expiredKeys;
    std::mutex mutex;
    std::condition_variable cv;
    TtlManager manager(clock_);
    manager.SetExpireCallback([&](const std::string &key, int64_t revision, uint64_t ttlGeneration) {
        (void)revision;
        (void)ttlGeneration;
        {
            std::lock_guard<std::mutex> lock(mutex);
            expiredKeys.push_back(key);
        }
        cv.notify_all();
        return true;
    });
    manager.Start();

    DS_ASSERT_OK(manager.Schedule("/ttl/stale", 200, 2, 1));
    DS_ASSERT_OK(manager.Schedule("/ttl/stale", 50, 1, 1));

    clock_->AdvanceMs(60);
    {
        std::unique_lock<std::mutex> lock(mutex);
        ASSERT_FALSE(cv.wait_for(lock, std::chrono::milliseconds(120), [&] { return !expiredKeys.empty(); }));
    }

    clock_->AdvanceMs(150);
    {
        std::unique_lock<std::mutex> lock(mutex);
        ASSERT_TRUE(cv.wait_for(lock, std::chrono::milliseconds(1000), [&] { return expiredKeys.size() == 1; }));
    }
    ASSERT_EQ(expiredKeys[0], "/ttl/stale");
    manager.Stop();
}

TEST_F(CoordinatorStoreTest, TtlManagerScheduleSameKeyUpdatesExpiry)
{
    std::vector<std::string> expiredKeys;
    std::mutex mutex;
    std::condition_variable cv;
    TtlManager manager(clock_);
    manager.SetExpireCallback([&](const std::string &key, int64_t revision, uint64_t ttlGeneration) {
        (void)revision;
        (void)ttlGeneration;
        {
            std::lock_guard<std::mutex> lock(mutex);
            expiredKeys.push_back(key);
        }
        cv.notify_all();
        return true;
    });
    manager.Start();

    DS_ASSERT_OK(manager.Schedule("/ttl/update", 100, 1, 1));
    clock_->AdvanceMs(50);
    DS_ASSERT_OK(manager.Schedule("/ttl/update", 200, 2, 1));

    clock_->AdvanceMs(60);
    {
        std::unique_lock<std::mutex> lock(mutex);
        ASSERT_FALSE(cv.wait_for(lock, std::chrono::milliseconds(120), [&] { return !expiredKeys.empty(); }));
    }

    clock_->AdvanceMs(150);
    {
        std::unique_lock<std::mutex> lock(mutex);
        ASSERT_TRUE(cv.wait_for(lock, std::chrono::milliseconds(1000), [&] { return expiredKeys.size() == 1; }));
    }
    ASSERT_EQ(expiredKeys[0], "/ttl/update");
    manager.Stop();
}

TEST_F(CoordinatorStoreTest, PutWithoutTtlRevokesPreviousTtl)
{
    int64_t version = 0;
    int64_t revision = 0;
    DS_ASSERT_OK(store_->Put("/ttl/revoke-by-put", "ttl", 100, 0, version, revision));
    DS_ASSERT_OK(store_->Put("/ttl/revoke-by-put", "persist", 0, version, version, revision));

    clock_->AdvanceMs(150);
    std::vector<KeyValueEntry> kvs;
    int64_t rangeRevision = 0;
    DS_ASSERT_OK(store_->Range("/ttl/revoke-by-put", "", kvs, rangeRevision));
    ASSERT_EQ(kvs.size(), 1ul);
    ASSERT_EQ(kvs[0].value, "persist");
}

TEST_F(CoordinatorStoreTest, TtlExpiredKeyCannotBeKeptAlive)
{
    int64_t version = 0;
    int64_t revision = 0;
    DS_ASSERT_OK(store_->Put("/ttl/expire", "v", 100, 0, version, revision));

    clock_->AdvanceMs(150);
    bool expired = false;
    for (int i = 0; i < 20; ++i) {
        std::vector<KeyValueEntry> kvs;
        int64_t rangeRevision = 0;
        DS_ASSERT_OK(store_->Range("/ttl/expire", "", kvs, rangeRevision));
        if (kvs.empty()) {
            expired = true;
            break;
        }
        std::this_thread::sleep_for(std::chrono::milliseconds(50));
    }
    ASSERT_TRUE(expired);

    int64_t ttlMs = 0;
    int64_t remainingTtlMs = 0;
    ASSERT_TRUE(store_->KeepAlive("/ttl/expire", ttlMs, remainingTtlMs).IsError());
}

TEST_F(CoordinatorStoreTest, RemoveChannelStopsFurtherNotifications)
{
    int64_t watchId = registry_->Register("/remove", "", "addr");
    dispatcher_->AddChannel(watchId, "addr");
    dispatcher_->SetSnapshotRevision(watchId, 1);
    dispatcher_->RemoveChannel(watchId);

    auto event = std::make_shared<WatchEvent>();
    event->type = WatchEvent::Type::PUT;
    event->entry = KeyValueEntry{ "/remove", "v", 1, 2 };
    event->revision = 2;
    dispatcher_->Enqueue(event);

    ASSERT_FALSE(dispatcher_->WaitEventCount(watchId, 1, 200));
}

TEST_F(CoordinatorStoreTest, RemoveChannelsByWatcherCancelsOnlyOwnedChannels)
{
    int64_t firstWatchId = registry_->Register("/remove-owner/first", "", "failed-worker");
    int64_t secondWatchId = registry_->Register("/remove-owner/second", "", "failed-worker");
    int64_t retainedWatchId = registry_->Register("/remove-owner/retained", "", "healthy-worker");
    for (int64_t watchId : { firstWatchId, secondWatchId, retainedWatchId }) {
        dispatcher_->AddChannel(watchId, watchId == retainedWatchId ? "healthy-worker" : "failed-worker");
        dispatcher_->SetSnapshotRevision(watchId, 1);
    }

    dispatcher_->RemoveChannelsByWatcher("failed-worker");

    std::vector<std::shared_ptr<WatcherEntry>> matched;
    registry_->MatchWatchers("/remove-owner/first", matched);
    ASSERT_TRUE(matched.empty());
    registry_->MatchWatchers("/remove-owner/second", matched);
    ASSERT_TRUE(matched.empty());
    registry_->MatchWatchers("/remove-owner/retained", matched);
    ASSERT_EQ(matched.size(), 1UL);
    ASSERT_EQ(matched.front()->watchId, retainedWatchId);

    auto cancelledEvent = std::make_shared<WatchEvent>();
    cancelledEvent->type = WatchEvent::Type::PUT;
    cancelledEvent->entry = KeyValueEntry{ "/remove-owner/second", "value", 1, 2 };
    cancelledEvent->revision = 2;
    dispatcher_->Enqueue(cancelledEvent);

    auto retainedEvent = std::make_shared<WatchEvent>();
    retainedEvent->type = WatchEvent::Type::PUT;
    retainedEvent->entry = KeyValueEntry{ "/remove-owner/retained", "value", 1, 2 };
    retainedEvent->revision = 2;
    dispatcher_->Enqueue(retainedEvent);
    ASSERT_TRUE(dispatcher_->WaitEventCount(retainedWatchId, 1));
    ASSERT_FALSE(dispatcher_->WaitEventCount(firstWatchId, 1, 200));
    ASSERT_FALSE(dispatcher_->WaitEventCount(secondWatchId, 1, 200));
}

TEST_F(CoordinatorStoreTest, RemoveChannelsByWatcherKeepsOtherClusterScopes)
{
    constexpr char watcher[] = "shared-worker";
    const int64_t blueTopology = registry_->Register("/datasystem/blue/topology/", "", watcher);
    const int64_t blueNotify =
        registry_->Register("/datasystem/blue/notify/shared-worker", "", watcher);
    const int64_t greenTopology = registry_->Register("/datasystem/green/topology/", "", watcher);
    dispatcher_->AddChannel(blueTopology, watcher);
    dispatcher_->AddChannel(blueNotify, watcher);
    dispatcher_->AddChannel(greenTopology, watcher);

    dispatcher_->RemoveChannelsByWatcherInScopes(
        watcher, { "/datasystem/blue/topology", "/datasystem/blue/notify" });

    std::vector<std::shared_ptr<WatcherEntry>> matched;
    registry_->MatchWatchers("/datasystem/blue/topology/", matched);
    EXPECT_TRUE(matched.empty());
    registry_->MatchWatchers("/datasystem/blue/notify/shared-worker", matched);
    EXPECT_TRUE(matched.empty());
    registry_->MatchWatchers("/datasystem/green/topology/", matched);
    ASSERT_EQ(matched.size(), 1U);
    EXPECT_EQ(matched.front()->watchId, greenTopology);
}

TEST_F(CoordinatorStoreTest, CancelWatchContinuesAfterAnAlreadyMissingId)
{
    const std::string watcher = "cancel-worker";
    const int64_t missing = registry_->Register("/cancel/missing", "", watcher);
    const int64_t remaining = registry_->Register("/cancel/remaining", "", watcher);
    dispatcher_->AddChannel(missing, watcher);
    dispatcher_->AddChannel(remaining, watcher);
    DS_ASSERT_OK(registry_->Cancel(missing, watcher));

    DS_ASSERT_OK(store_->CancelWatch(watcher, { missing, remaining }));

    std::vector<std::shared_ptr<WatcherEntry>> matched;
    registry_->MatchWatchers("/cancel/remaining", matched);
    EXPECT_TRUE(matched.empty());
}

TEST_F(CoordinatorStoreTest, RegistrationIdMakesAmbiguousWatchRetryIdempotent)
{
    int64_t firstWatchId = 0;
    int64_t retriedWatchId = 0;
    std::vector<KeyValueEntry> initial;
    DS_ASSERT_OK(store_->WatchRange("/idempotent", "", "worker", "registration-a", firstWatchId, initial));

    DS_ASSERT_OK(store_->WatchRange("/idempotent", "", "worker", "registration-a", retriedWatchId, initial));

    EXPECT_EQ(retriedWatchId, firstWatchId);
    std::vector<std::shared_ptr<WatcherEntry>> matched;
    registry_->MatchWatchers("/idempotent", matched);
    ASSERT_EQ(matched.size(), 1UL);
    EXPECT_EQ(matched.front()->watchId, firstWatchId);
}

TEST_F(CoordinatorStoreTest, RouterRecoversLostWatchResponseWithoutDuplicateRegistration)
{
    using Router = CoordinatorLeaderRouter;
    Router::TimePoint now{};
    Router router({
        [] { return std::vector<std::string>{ "127.0.0.1:30001" }; },
        [] {},
        [](const Router::LeaderIdentity &) {},
        [&] { return now; },
        [&](std::chrono::milliseconds delay) { now += delay; },
    });
    Router::RpcResponseHeader header;
    header.state = Router::RpcResponseHeader::State::SERVING;
    header.coordinatorId = "0123456789abcdef";
    header.leaderTerm = 1;
    const auto deadline = now + std::chrono::seconds(3);
    DS_ASSERT_OK(router.Execute(
        [&](const HostPort &, std::chrono::milliseconds) { return Router::RpcResult{ Status::OK(), header }; },
        deadline, std::chrono::milliseconds(100), std::chrono::milliseconds(1)));

    int64_t firstWatchId = 0;
    int64_t watchId = 0;
    int64_t version = 0;
    int64_t revision = 0;
    std::vector<KeyValueEntry> initial;
    size_t attempts = 0;
    DS_ASSERT_OK(store_->Put("/lost-response", "v1", 0, 0, version, revision));
    const auto status = router.Execute(
        [&](const HostPort &, std::chrono::milliseconds timeout) -> Router::RpcResult {
            ++attempts;
            initial.clear();
            auto rc = store_->WatchRange("/lost-response", "", "worker", "same-registration", watchId, initial);
            if (rc.IsError()) {
                return { rc, header };
            }
            if (attempts == 1) {
                firstWatchId = watchId;
                rc = store_->Put("/lost-response", "v2", 0, version, version, revision);
                if (rc.IsError()) {
                    return { rc, header };
                }
                now += timeout;
                return { Status(K_RPC_DEADLINE_EXCEEDED, "lost registration response"), std::nullopt };
            }
            return { Status::OK(), header };
        },
        deadline, std::chrono::milliseconds(100), std::chrono::milliseconds(1), false);
    DS_ASSERT_OK(status);
    EXPECT_EQ(attempts, 2U);
    EXPECT_EQ(watchId, firstWatchId);
    ASSERT_EQ(initial.size(), 1U);
    EXPECT_EQ(initial.front().value, "v2");
    std::vector<std::shared_ptr<WatcherEntry>> matched;
    registry_->MatchWatchers("/lost-response", matched);
    ASSERT_EQ(matched.size(), 1U);
    EXPECT_EQ(matched.front()->watchId, watchId);
}

TEST_F(CoordinatorStoreTest, LostConditionalPutResponseReturnsConflictWithoutRepeatingMutation)
{
    using Router = CoordinatorLeaderRouter;
    Router::TimePoint now{};
    Router router({
        [] { return std::vector<std::string>{ "127.0.0.1:30001" }; },
        [] {},
        [](const Router::LeaderIdentity &) {},
        [&] { return now; },
        [&](std::chrono::milliseconds delay) { now += delay; },
    });
    Router::RpcResponseHeader header;
    header.state = Router::RpcResponseHeader::State::SERVING;
    header.coordinatorId = "0123456789abcdef";
    header.leaderTerm = 1;
    int64_t version = 0;
    int64_t revision = 0;
    DS_ASSERT_OK(store_->Put("/conditional-retry", "before", 0, COORDINATOR_KEY_NOT_EXISTS_VERSION, version, revision));
    const auto expectedVersion = version;
    size_t attempts = 0;
    const auto status = router.Execute(
        [&](const HostPort &, std::chrono::milliseconds timeout) -> Router::RpcResult {
            ++attempts;
            auto rc = store_->Put("/conditional-retry", "after", 0, expectedVersion, version, revision);
            if (rc.IsError()) {
                return { rc, header };
            }
            now += timeout;
            return { Status(K_RPC_DEADLINE_EXCEEDED, "lost put response"), std::nullopt };
        }, now + std::chrono::seconds(3), std::chrono::milliseconds(100), std::chrono::milliseconds(1));
    EXPECT_EQ(status.GetCode(), K_DATA_INCONSISTENCY);
    EXPECT_EQ(attempts, 2U);
    std::vector<KeyValueEntry> current;
    DS_ASSERT_OK(store_->Range("/conditional-retry", "", current, revision));
    ASSERT_EQ(current.size(), 1U);
    EXPECT_EQ(current.front().value, "after");
    EXPECT_EQ(current.front().version, expectedVersion + 1);
}

TEST_F(CoordinatorStoreTest, RegistrationIdCannotBeReusedForAnotherRange)
{
    int64_t watchId = 0;
    std::vector<KeyValueEntry> initial;
    DS_ASSERT_OK(store_->WatchRange("/scope/a", "", "worker", "registration-scope", watchId, initial));

    int64_t reusedWatchId = 0;
    EXPECT_EQ(store_->WatchRange("/scope/b", "", "worker", "registration-scope", reusedWatchId, initial).GetCode(),
              K_INVALID);
    EXPECT_EQ(store_->WatchRange("/scope/a", "/scope/z", "worker", "registration-scope", reusedWatchId, initial)
                  .GetCode(),
              K_INVALID);
}

TEST_F(CoordinatorStoreTest, MissingCallbackOwnerCancelsTheOrphanChannel)
{
    auto registry = std::make_shared<WatchRegistry>();
    auto dispatcher = std::make_shared<MissingOwnerWatchDispatcher>(registry.get());
    dispatcher->Start();
    const int64_t watchId = registry->Register("/orphan", "", "worker");
    dispatcher->AddChannel(watchId, "worker");
    dispatcher->SetSnapshotRevision(watchId, 1);
    auto event = std::make_shared<WatchEvent>();
    event->type = WatchEvent::Type::PUT;
    event->entry = KeyValueEntry{ "/orphan", "value", 1, 2 };
    event->revision = 2;

    std::vector<std::shared_ptr<WatcherEntry>> matched;
    dispatcher->Enqueue(std::move(event));
    const auto deadline = std::chrono::steady_clock::now() + std::chrono::seconds(2);
    do {
        matched.clear();
        registry->MatchWatchers("/orphan", matched);
        std::this_thread::sleep_for(std::chrono::milliseconds(RETRY_QUEUE_SETTLE_MS));
    } while (!matched.empty() && std::chrono::steady_clock::now() < deadline);
    EXPECT_TRUE(matched.empty());
    dispatcher->Stop();
}

TEST_F(CoordinatorStoreTest, RemoveChannelsByWatcherCancelsQueuedRetry)
{
    auto registry = std::make_shared<WatchRegistry>();
    auto dispatcher = std::make_shared<AlwaysFailingWatchDispatcher>(registry.get());
    dispatcher->Start();

    int64_t watchId = registry->Register("/cancel-retry", "", "failed-worker");
    dispatcher->AddChannel(watchId, "failed-worker");
    dispatcher->SetSnapshotRevision(watchId, 1);

    auto event = std::make_shared<WatchEvent>();
    event->type = WatchEvent::Type::PUT;
    event->entry = KeyValueEntry{ "/cancel-retry", "value", 1, 2 };
    event->revision = 2;
    dispatcher->Enqueue(event);
    ASSERT_TRUE(dispatcher->WaitNotifyAttempts(1));

    dispatcher->RemoveChannelsByWatcher("failed-worker");
    const int attemptsAfterCancel = dispatcher->GetNotifyAttempts();
    std::this_thread::sleep_for(std::chrono::milliseconds(CANCEL_RETRY_OBSERVE_MS));
    ASSERT_EQ(dispatcher->GetNotifyAttempts(), attemptsAfterCancel);
    std::vector<std::shared_ptr<WatcherEntry>> matched;
    registry->MatchWatchers("/cancel-retry", matched);
    ASSERT_TRUE(matched.empty());
    dispatcher->Stop();
}

TEST_F(CoordinatorStoreTest, WatchDispatcherStopCancelsRetryBackoff)
{
    auto registry = std::make_shared<WatchRegistry>();
    auto dispatcher = std::make_shared<AlwaysFailingWatchDispatcher>(registry.get());
    dispatcher->Start();

    int64_t watchId = registry->Register("/stop-retry", "", "worker");
    dispatcher->AddChannel(watchId, "worker");
    dispatcher->SetSnapshotRevision(watchId, 1);

    auto event = std::make_shared<WatchEvent>();
    event->type = WatchEvent::Type::PUT;
    event->entry = KeyValueEntry{ "/stop-retry", "value", 1, 2 };
    event->revision = 2;
    dispatcher->Enqueue(event);
    ASSERT_TRUE(dispatcher->WaitNotifyAttempts(2));
    std::this_thread::sleep_for(std::chrono::milliseconds(RETRY_QUEUE_SETTLE_MS));

    const auto begin = std::chrono::steady_clock::now();
    dispatcher->Stop();
    const auto elapsedMs = std::chrono::duration_cast<std::chrono::milliseconds>(
                               std::chrono::steady_clock::now() - begin)
                               .count();
    ASSERT_LT(elapsedMs, MAX_RETRY_SHUTDOWN_MS);
}

TEST_F(CoordinatorStoreTest, DoNotifyFailureKeepsBatchForRetry)
{
    auto registry = std::make_shared<WatchRegistry>();
    auto dispatcher = std::make_shared<FailingWatchDispatcher>(registry.get());
    dispatcher->Start();

    int64_t watchId = registry->Register("/fail", "", "addr");
    dispatcher->AddChannel(watchId, "addr");
    dispatcher->SetSnapshotRevision(watchId, 1);

    auto event = std::make_shared<WatchEvent>();
    event->type = WatchEvent::Type::PUT;
    event->entry = KeyValueEntry{ "/fail", "retry", 1, 2 };
    event->revision = 2;
    dispatcher->Enqueue(event);

    ASSERT_TRUE(dispatcher->WaitEventCount(watchId, 1));
    auto events = dispatcher->GetEvents(watchId);
    ASSERT_EQ(events.size(), 1ul);
    ASSERT_EQ(events[0]->entry.value, "retry");
    dispatcher->Stop();
}

TEST_F(CoordinatorStoreTest, BackpressureEnqueuesRewatchEventAndRemovesWatcher)
{
    auto registry = std::make_shared<WatchRegistry>();
    auto dispatcher = std::make_shared<BlockingWatchDispatcher>(registry.get());
    dispatcher->Start();

    int64_t watchId = registry->Register("/pressure", "", "addr");
    dispatcher->AddChannel(watchId, "addr");
    dispatcher->SetSnapshotRevision(watchId, 1);

    auto firstEvent = std::make_shared<WatchEvent>();
    firstEvent->type = WatchEvent::Type::PUT;
    firstEvent->entry = KeyValueEntry{ "/pressure", "first", 1, 2 };
    firstEvent->revision = 2;
    dispatcher->Enqueue(firstEvent);
    ASSERT_TRUE(dispatcher->WaitNotifyStarted());

    constexpr int OVERFLOW_EVENTS = 1500;
    int64_t lastOverflowRevision = 0;
    for (int i = 0; i < OVERFLOW_EVENTS; ++i) {
        auto event = std::make_shared<WatchEvent>();
        event->type = WatchEvent::Type::PUT;
        event->entry = KeyValueEntry{ "/pressure", std::to_string(i), i + 2, i + 3 };
        event->revision = i + 3;
        lastOverflowRevision = event->revision;
        dispatcher->Enqueue(event);
    }

    std::this_thread::sleep_for(std::chrono::milliseconds(200));
    dispatcher->Unblock();
    ASSERT_TRUE(dispatcher->WaitEventCount(watchId, 2));
    auto events = dispatcher->GetEvents(watchId);
    ASSERT_EQ(events.size(), 2ul);
    ASSERT_EQ(events[0]->type, WatchEvent::Type::PUT);
    ASSERT_EQ(events[1]->type, WatchEvent::Type::REWATCH);
    ASSERT_LE(events[1]->revision, lastOverflowRevision);

    bool removed = false;
    for (int i = 0; i < 20; ++i) {
        std::vector<std::shared_ptr<WatcherEntry>> matched;
        registry->MatchWatchers("/pressure", matched);
        if (matched.empty()) {
            removed = true;
            break;
        }
        std::this_thread::sleep_for(std::chrono::milliseconds(50));
    }
    ASSERT_TRUE(removed);
    dispatcher->Stop();
}

TEST_F(CoordinatorStoreTest, RewatchNotifyFailureKeepsWatcherForRetry)
{
    auto registry = std::make_shared<WatchRegistry>();
    auto dispatcher = std::make_shared<FailingRewatchWatchDispatcher>(registry.get());
    dispatcher->Start();

    int64_t watchId = registry->Register("/rebuild-fail", "", "addr");
    dispatcher->AddChannel(watchId, "addr");

    constexpr int OVERFLOW_EVENTS = 1100;
    for (int i = 0; i < OVERFLOW_EVENTS; ++i) {
        auto event = std::make_shared<WatchEvent>();
        event->type = WatchEvent::Type::PUT;
        event->entry = KeyValueEntry{ "/rebuild-fail", std::to_string(i), i + 1, i + 2 };
        event->revision = i + 2;
        dispatcher->Enqueue(event);
    }

    ASSERT_TRUE(dispatcher->WaitEventCount(watchId, 1));
    auto events = dispatcher->GetEvents(watchId);
    ASSERT_EQ(events.size(), 1ul);
    ASSERT_EQ(events[0]->type, WatchEvent::Type::REWATCH);

    bool removed = false;
    for (int i = 0; i < 20; ++i) {
        std::vector<std::shared_ptr<WatcherEntry>> matched;
        registry->MatchWatchers("/rebuild-fail", matched);
        if (matched.empty()) {
            removed = true;
            break;
        }
        std::this_thread::sleep_for(std::chrono::milliseconds(50));
    }
    ASSERT_TRUE(removed);
    dispatcher->Stop();
}

TEST_F(CoordinatorStoreTest, ConcurrentPutsAndRangesRemainConsistent)
{
    constexpr int THREAD_COUNT = 8;
    constexpr int OPS_PER_THREAD = 200;
    std::atomic<int> okPuts{ 0 };
    std::vector<std::thread> threads;

    for (int t = 0; t < THREAD_COUNT; ++t) {
        threads.emplace_back([this, t, &okPuts] {
            for (int i = 0; i < OPS_PER_THREAD; ++i) {
                int64_t version = 0;
                int64_t revision = 0;
                std::string key = "/concurrent/" + std::to_string(t) + "/" + std::to_string(i);
                Status status = store_->Put(key, std::to_string(i), 0, 0, version, revision);
                if (status.IsOk()) {
                    okPuts.fetch_add(1);
                }

                std::vector<KeyValueEntry> kvs;
                int64_t rangeRevision = 0;
                DS_ASSERT_OK(store_->Range("/concurrent/", "/concurrent0", kvs, rangeRevision));
            }
        });
    }

    for (auto &thread : threads) {
        thread.join();
    }

    ASSERT_EQ(okPuts.load(), THREAD_COUNT * OPS_PER_THREAD);
    std::vector<KeyValueEntry> all;
    int64_t rangeRevision = 0;
    DS_ASSERT_OK(store_->Range("/concurrent/", "/concurrent0", all, rangeRevision));
    ASSERT_EQ(all.size(), static_cast<size_t>(THREAD_COUNT * OPS_PER_THREAD));
}

TEST_F(CoordinatorStoreTest, ConcurrentWatchRegistrationAndEventsAreSafe)
{
    constexpr int WATCHER_COUNT = 64;
    std::vector<int64_t> watchIds(WATCHER_COUNT);
    std::vector<std::thread> registerThreads;

    for (int i = 0; i < WATCHER_COUNT; ++i) {
        registerThreads.emplace_back([this, i, &watchIds] {
            std::vector<KeyValueEntry> initial;
            DS_ASSERT_OK(
                store_->WatchRange("/watch/", "/watch0", "addr" + std::to_string(i), "", watchIds[i], initial));
        });
    }
    for (auto &thread : registerThreads) {
        thread.join();
    }

    int64_t version = 0;
    int64_t revision = 0;
    DS_ASSERT_OK(store_->Put("/watch/key", "v", 0, 0, version, revision));

    for (auto watchId : watchIds) {
        ASSERT_TRUE(dispatcher_->WaitEventCount(watchId, 1));
        auto events = dispatcher_->GetEvents(watchId);
        ASSERT_EQ(events.size(), 1ul);
        ASSERT_EQ(events[0]->entry.key, "/watch/key");
    }

    std::vector<std::thread> cancelThreads;
    for (int i = 0; i < WATCHER_COUNT; ++i) {
        cancelThreads.emplace_back([this, watchId = watchIds[i], watcherAddr = "addr" + std::to_string(i)] {
            DS_ASSERT_OK(registry_->Cancel(watchId, watcherAddr));
            dispatcher_->RemoveChannel(watchId);
        });
    }
    for (auto &thread : cancelThreads) {
        thread.join();
    }
}

TEST_F(CoordinatorStoreTest, RangeReturnsLexicographicHalfOpenInterval)
{
    int64_t version = 0;
    int64_t revision = 0;
    DS_ASSERT_OK(store_->Put("/range/1", "v1", 0, 0, version, revision));
    DS_ASSERT_OK(store_->Put("/range/2", "v2", 0, 0, version, revision));
    DS_ASSERT_OK(store_->Put("/range/3", "v3", 0, 0, version, revision));

    std::vector<KeyValueEntry> kvs;
    int64_t rangeRevision = 0;
    DS_ASSERT_OK(store_->Range("/range/1", "/range/3", kvs, rangeRevision));

    ASSERT_EQ(kvs.size(), 2UL);
    ASSERT_EQ(kvs[0].key, "/range/1");
    ASSERT_EQ(kvs[1].key, "/range/2");
    ASSERT_EQ(kvs[0].value, "v1");
    ASSERT_EQ(kvs[1].value, "v2");
    ASSERT_EQ(rangeRevision, revision);
}

TEST_F(CoordinatorStoreTest, DeleteRangeDeletesHalfOpenIntervalAndNoopDoesNotBumpRevision)
{
    int64_t version = 0;
    int64_t revision = 0;
    DS_ASSERT_OK(store_->Put("/delete-half-open/1", "v1", 0, 0, version, revision));
    DS_ASSERT_OK(store_->Put("/delete-half-open/2", "v2", 0, 0, version, revision));
    DS_ASSERT_OK(store_->Put("/delete-half-open/3", "v3", 0, 0, version, revision));
    int64_t revisionBeforeDelete = revision;

    int64_t deleted = 0;
    int64_t deleteRevision = 0;
    DS_ASSERT_OK(store_->DeleteRange("/delete-half-open/1", "/delete-half-open/3", deleted, deleteRevision));
    ASSERT_EQ(deleted, 2);
    ASSERT_GT(deleteRevision, revisionBeforeDelete);

    std::vector<KeyValueEntry> kvs;
    int64_t rangeRevision = 0;
    DS_ASSERT_OK(store_->Range("/delete-half-open/", "/delete-half-open0", kvs, rangeRevision));
    ASSERT_EQ(kvs.size(), 1UL);
    ASSERT_EQ(kvs[0].key, "/delete-half-open/3");

    int64_t noopDeleted = 0;
    int64_t noopRevision = 0;
    DS_ASSERT_OK(store_->DeleteRange("/delete-half-open/missing", "", noopDeleted, noopRevision));
    ASSERT_EQ(noopDeleted, 0);
    ASSERT_EQ(noopRevision, deleteRevision);
}

TEST_F(CoordinatorStoreTest, DefaultConstructedCoordinatorStoreReturnsNotReady)
{
    CoordinatorStore store;
    int64_t version = 0;
    int64_t revision = 0;
    ASSERT_TRUE(store.Put("/not-ready", "v", 0, 0, version, revision).IsError());

    std::vector<KeyValueEntry> kvs;
    ASSERT_TRUE(store.Range("/not-ready", "", kvs, revision).IsError());

    int64_t deleted = 0;
    ASSERT_TRUE(store.DeleteRange("/not-ready", "", deleted, revision).IsError());

    int64_t watchId = 0;
    ASSERT_TRUE(store.WatchRange("/not-ready", "", "addr", "", watchId, kvs).IsError());

    int64_t ttlMs = 0;
    int64_t remainingTtlMs = 0;
    ASSERT_TRUE(store.KeepAlive("/not-ready", ttlMs, remainingTtlMs).IsError());
}

TEST_F(CoordinatorStoreTest, TtlManagerNonPositiveTtlDoesNotScheduleExpiry)
{
    std::vector<std::string> expiredKeys;
    std::mutex mutex;
    std::condition_variable cv;
    TtlManager manager(clock_);
    manager.SetExpireCallback([&](const std::string &key, int64_t revision, uint64_t ttlGeneration) {
        (void)revision;
        (void)ttlGeneration;
        {
            std::lock_guard<std::mutex> lock(mutex);
            expiredKeys.push_back(key);
        }
        cv.notify_all();
        return true;
    });
    manager.Start();
    DS_ASSERT_OK(manager.Schedule("/ttl/zero", 0, 1, 1));
    DS_ASSERT_OK(manager.Schedule("/ttl/negative", -1, 1, 1));

    clock_->AdvanceMs(100);
    {
        std::unique_lock<std::mutex> lock(mutex);
        ASSERT_FALSE(cv.wait_for(lock, std::chrono::milliseconds(120), [&] { return !expiredKeys.empty(); }));
    }
    manager.Stop();
}

TEST_F(CoordinatorStoreTest, PutWithoutTtlCannotBeKeptAlive)
{
    int64_t version = 0;
    int64_t revision = 0;
    DS_ASSERT_OK(store_->Put("/ttl/no-lease", "v", 0, 0, version, revision));

    int64_t ttlMs = 0;
    int64_t remainingTtlMs = 0;
    ASSERT_TRUE(store_->KeepAlive("/ttl/no-lease", ttlMs, remainingTtlMs).IsError());
}

TEST_F(CoordinatorStoreTest, WatchRegistryCancelUnknownReturnsErrorAndLastCancelCleansGroup)
{
    WatchRegistry registry;
    int64_t watchId = registry.Register("/registry/key", "", "addr");

    ASSERT_TRUE(registry.Cancel(watchId + 1, "addr").IsError());
    DS_ASSERT_OK(registry.Cancel(watchId, "addr"));

    std::vector<std::shared_ptr<WatcherEntry>> matched;
    registry.MatchWatchers("/registry/key", matched);
    ASSERT_TRUE(matched.empty());
}

TEST_F(CoordinatorStoreTest, WatchRegistryRangeBoundaryMatchingIsHalfOpen)
{
    WatchRegistry registry;
    int64_t watchId = registry.Register("/ring/1", "/ring/9", "addr");

    std::vector<std::shared_ptr<WatcherEntry>> matched;
    registry.MatchWatchers("/ring/1", matched);
    ASSERT_EQ(matched.size(), 1UL);
    ASSERT_EQ(matched[0]->watchId, watchId);

    matched.clear();
    registry.MatchWatchers("/ring/1/key", matched);
    ASSERT_EQ(matched.size(), 1UL);
    ASSERT_EQ(matched[0]->watchId, watchId);

    matched.clear();
    registry.MatchWatchers("/ring/9", matched);
    ASSERT_TRUE(matched.empty());
}

TEST_F(CoordinatorStoreTest, WatchDispatcherStartStopAreIdempotent)
{
    auto registry = std::make_shared<WatchRegistry>();
    auto dispatcher = std::make_shared<MockWatchDispatcher>(registry.get());
    dispatcher->Start();
    dispatcher->Start();
    dispatcher->Stop();
    dispatcher->Stop();
}

TEST_F(CoordinatorStoreTest, WatchDispatcherDispatchesEventsEnqueuedBeforeStart)
{
    auto registry = std::make_shared<WatchRegistry>();
    auto dispatcher = std::make_shared<MockWatchDispatcher>(registry.get());

    int64_t watchId = registry->Register("/before-start", "", "addr");
    dispatcher->AddChannel(watchId, "addr");
    dispatcher->SetSnapshotRevision(watchId, 1);

    auto event = std::make_shared<WatchEvent>();
    event->type = WatchEvent::Type::PUT;
    event->entry = KeyValueEntry{ "/before-start", "v", 1, 2 };
    event->revision = 2;
    dispatcher->Enqueue(event);

    dispatcher->Start();
    ASSERT_TRUE(dispatcher->WaitEventCount(watchId, 1));
    auto events = dispatcher->GetEvents(watchId);
    ASSERT_EQ(events.size(), 1UL);
    ASSERT_EQ(events[0]->entry.value, "v");
    dispatcher->Stop();
}

TEST_F(CoordinatorStoreTest, SlowChannelDoesNotBlockOtherChannel)
{
    auto registry = std::make_shared<WatchRegistry>();
    const int64_t blockedWatchId = registry->Register("/blocked", "", "worker-a");
    const int64_t readyWatchId = registry->Register("/ready", "", "worker-b");
    auto dispatcher = std::make_shared<SelectivelyBlockingWatchDispatcher>(registry.get(), blockedWatchId);
    dispatcher->AddChannel(blockedWatchId, "worker-a");
    dispatcher->AddChannel(readyWatchId, "worker-b");
    dispatcher->SetSnapshotRevision(blockedWatchId, 1);
    dispatcher->SetSnapshotRevision(readyWatchId, 1);
    dispatcher->Start();

    auto blockedEvent = std::make_shared<WatchEvent>();
    blockedEvent->type = WatchEvent::Type::PUT;
    blockedEvent->entry = KeyValueEntry{ "/blocked", "blocked-value", 1, 2 };
    blockedEvent->revision = 2;
    dispatcher->Enqueue(std::move(blockedEvent));
    ASSERT_TRUE(dispatcher->WaitBlockedNotifyStarted());

    auto readyEvent = std::make_shared<WatchEvent>();
    readyEvent->type = WatchEvent::Type::PUT;
    readyEvent->entry = KeyValueEntry{ "/ready", "ready-value", 1, 3 };
    readyEvent->revision = 3;
    dispatcher->Enqueue(std::move(readyEvent));
    EXPECT_TRUE(dispatcher->WaitEventCount(readyWatchId, 1));

    dispatcher->Unblock();
    EXPECT_TRUE(dispatcher->WaitEventCount(blockedWatchId, 1));
    dispatcher->Stop();
}

TEST_F(CoordinatorStoreTest, PendingQueueOverflowRewatchesEveryLiveChannel)
{
    constexpr size_t pendingQueueLimit = 10'000;
    auto registry = std::make_shared<WatchRegistry>();
    auto dispatcher = std::make_shared<MockWatchDispatcher>(registry.get());
    const int64_t first = registry->Register("/overflow/a", "", "worker-a");
    const int64_t second = registry->Register("/overflow/b", "", "worker-b");
    dispatcher->AddChannel(first, "worker-a");
    dispatcher->AddChannel(second, "worker-b");
    dispatcher->SetSnapshotRevision(first, 1);
    dispatcher->SetSnapshotRevision(second, 1);
    for (size_t i = 0; i <= pendingQueueLimit; ++i) {
        auto event = std::make_shared<WatchEvent>();
        event->type = WatchEvent::Type::PUT;
        event->entry = KeyValueEntry{ "/unmatched/" + std::to_string(i), "value", 1,
                                     static_cast<int64_t>(i + 2) };
        event->revision = static_cast<int64_t>(i + 2);
        dispatcher->Enqueue(std::move(event));
    }

    dispatcher->Start();
    ASSERT_TRUE(dispatcher->WaitEventCount(first, 1));
    ASSERT_TRUE(dispatcher->WaitEventCount(second, 1));
    EXPECT_EQ(dispatcher->GetEvents(first).front()->type, WatchEvent::Type::REWATCH);
    EXPECT_EQ(dispatcher->GetEvents(second).front()->type, WatchEvent::Type::REWATCH);
    dispatcher->Stop();
}

TEST_F(CoordinatorStoreTest, CasFailureDoesNotChangeValueRevisionEventOrTtl)
{
    int64_t version = 0;
    int64_t revision = 0;
    DS_ASSERT_OK(store_->Put("/cas/key", "v1", 100, 0, version, revision));
    int64_t revisionAfterPut = revision;

    int64_t watchId = 0;
    std::vector<KeyValueEntry> initial;
    DS_ASSERT_OK(store_->WatchRange("/cas/key", "", "addr", "", watchId, initial));
    ASSERT_EQ(initial.size(), 1UL);

    int64_t failedVersion = 0;
    int64_t failedRevision = 0;
    ASSERT_TRUE(store_->Put("/cas/key", "bad", 0, version + 1, failedVersion, failedRevision).IsError());

    std::vector<KeyValueEntry> kvs;
    int64_t rangeRevision = 0;
    DS_ASSERT_OK(store_->Range("/cas/key", "", kvs, rangeRevision));
    ASSERT_EQ(kvs.size(), 1UL);
    ASSERT_EQ(kvs[0].value, "v1");
    ASSERT_EQ(kvs[0].version, version);
    ASSERT_EQ(rangeRevision, revisionAfterPut);
    ASSERT_FALSE(dispatcher_->WaitEventCount(watchId, 1, 200));

    int64_t ttlMs = 0;
    int64_t remainingTtlMs = 0;
    DS_ASSERT_OK(store_->KeepAlive("/cas/key", ttlMs, remainingTtlMs));
    ASSERT_EQ(ttlMs, 100);
    ASSERT_EQ(remainingTtlMs, 100);
}

TEST_F(CoordinatorStoreTest, ExplicitDeleteRevokesTtl)
{
    int64_t version = 0;
    int64_t revision = 0;
    DS_ASSERT_OK(store_->Put("/ttl/delete", "v", 100, 0, version, revision));

    int64_t deleted = 0;
    int64_t deleteRevision = 0;
    DS_ASSERT_OK(store_->DeleteRange("/ttl/delete", "", deleted, deleteRevision));
    ASSERT_EQ(deleted, 1);

    int64_t ttlMs = 0;
    int64_t remainingTtlMs = 0;
    ASSERT_TRUE(store_->KeepAlive("/ttl/delete", ttlMs, remainingTtlMs).IsError());
}

TEST_F(CoordinatorStoreTest, TtlManagerStartStopAreIdempotent)
{
    TtlManager manager(clock_);
    manager.Start();
    manager.Start();
    manager.Stop();
    manager.Stop();
}

TEST_F(CoordinatorStoreTest, MemoryKvStoreCasConflictsPreserveCommittedRecord)
{
    MemoryKvStore store;
    size_t eventCount = 0;
    store.SetMutationCallback([&eventCount](std::shared_ptr<WatchEvent>) { ++eventCount; });
    int64_t version = 0;
    int64_t revision = 0;
    uint64_t ttlGeneration = 0;
    constexpr int64_t ttlMs = 1'000;
    DS_ASSERT_OK(store.Put("/cas/key", "committed", ttlMs, COORDINATOR_KEY_NOT_EXISTS_VERSION,
                           version, revision, ttlGeneration));
    const auto committedRevision = revision;
    const auto committedVersion = version;
    const auto committedTtlGeneration = ttlGeneration;
    EXPECT_EQ(store.Put("/cas/key", "duplicate", 0, COORDINATOR_KEY_NOT_EXISTS_VERSION,
                        version, revision, ttlGeneration).GetCode(), K_DUPLICATED);
    EXPECT_EQ(store.Put("/cas/key", "stale", 0, committedVersion + 1,
                        version, revision, ttlGeneration).GetCode(), K_DATA_INCONSISTENCY);
    EXPECT_EQ(store.Put("/cas/key", "stale", 0, COORDINATOR_NO_VERSION_CHECK,
                        version, revision, ttlGeneration, committedRevision + 1).GetCode(), K_DATA_INCONSISTENCY);
    EXPECT_EQ(store.Put("/cas/key", "stale", 0, COORDINATOR_NO_VERSION_CHECK,
                        version, revision, ttlGeneration, COORDINATOR_NO_MOD_REVISION_CHECK,
                        committedRevision + 1).GetCode(), K_DATA_INCONSISTENCY);
    EXPECT_EQ(store.Put("/missing", "stale", 0, committedVersion,
                        version, revision, ttlGeneration).GetCode(), K_NOT_FOUND);
    EXPECT_EQ(store.Put("/missing", "stale", 0, COORDINATOR_NO_VERSION_CHECK,
                        version, revision, ttlGeneration, committedRevision).GetCode(), K_NOT_FOUND);
    EXPECT_EQ(store.CurrentRevision(), committedRevision);
    EXPECT_EQ(eventCount, 1U);
    EXPECT_EQ(version, committedVersion);
    EXPECT_EQ(revision, committedRevision);
    EXPECT_EQ(ttlGeneration, committedTtlGeneration);
    std::vector<KeyValueEntry> entries;
    store.Range("/cas/key", "", entries, revision);
    ASSERT_EQ(entries.size(), 1U);
    EXPECT_EQ(entries.front().value, "committed");
    int64_t currentTtlMs = 0;
    int64_t remainingTtlMs = 0;
    DS_ASSERT_OK(store.KeepAlive("/cas/key", currentTtlMs, remainingTtlMs, revision, ttlGeneration));
    EXPECT_EQ(currentTtlMs, ttlMs);
}

TEST_F(CoordinatorStoreTest, MemoryKvStoreCasMissingKeyDoesNotBumpRevisionOrEmitEvent)
{
    MemoryKvStore store;
    std::vector<std::shared_ptr<WatchEvent>> events;
    store.SetMutationCallback([&events](std::shared_ptr<WatchEvent> event) { events.push_back(std::move(event)); });

    int64_t version = 0;
    int64_t revision = 0;
    uint64_t ttlGeneration = 0;
    ASSERT_TRUE(store.Put("/missing", "v", 0, 1, version, revision, ttlGeneration).IsError());

    ASSERT_EQ(store.CurrentRevision(), 1);
    ASSERT_TRUE(events.empty());
}

TEST_F(CoordinatorStoreTest, CoordinatorServiceBrpcModeInitAndStartAndShutdown)
{

    coordinator::CoordinatorServiceImpl service(HostPort("127.0.0.1", 18481));
    DS_ASSERT_OK(service.Init());
    SetRecoveryReady(service);
    DS_ASSERT_OK(service.Start());

    // Verify the service can handle RPC in brpc mode.
    coordinator::PutReqPb putReq;
    putReq.set_key("/datasystem/brpc/probe/127.0.0.1:31524");
    putReq.set_value("brpc_value");
    coordinator::PutRspPb putRsp;
    DS_ASSERT_OK(service.Put(putReq, putRsp));
    ASSERT_EQ(putRsp.header().state(), coordinator::ResponseHeader::SERVING);
    ASSERT_EQ(putRsp.version(), 1);

    coordinator::RangeReqPb rangeReq;
    rangeReq.set_key(putReq.key());
    coordinator::RangeRspPb rangeRsp;
    DS_ASSERT_OK(service.Range(rangeReq, rangeRsp));
    ASSERT_EQ(rangeRsp.kvs_size(), 1);
    ASSERT_EQ(rangeRsp.kvs(0).value(), "brpc_value");

    DS_ASSERT_OK(service.Shutdown());
}
}  // namespace ut
}  // namespace datasystem
