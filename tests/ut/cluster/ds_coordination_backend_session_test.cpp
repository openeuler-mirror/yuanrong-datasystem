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

/**
 * Description: Coordinator-backed watch session and CoordinatorId fence tests.
 */
#include "datasystem/cluster/coordination_backend/ds_coordination_backend.h"
#include "datasystem/cluster/membership/membership_value_codec.h"
#include "datasystem/common/coordinator/coordinator_status.h"

#include <algorithm>
#include <atomic>
#include <chrono>
#include <condition_variable>
#include <cstdint>
#include <functional>
#include <future>
#include <mutex>
#include <string>
#include <thread>
#include <utility>
#include <vector>

#include "datasystem/common/flags/common_flags.h"
#include "datasystem/common/inject/inject_point.h"
#include "datasystem/common/util/raii.h"

#include "gtest/gtest.h"

DS_DECLARE_uint32(node_dead_timeout_s);

namespace datasystem::cluster {
namespace {

TEST(CoordinatorCasConflictTest, OnlyConditionalWriteConflictCodesMatch)
{
    for (auto code : { K_DATA_INCONSISTENCY, K_DUPLICATED, K_NOT_FOUND }) {
        EXPECT_TRUE(IsCoordinatorCasConflict(Status(code, "conflict")));
    }
    for (auto code : { K_OK, K_TRY_AGAIN, K_NOT_READY, K_INVALID, K_RPC_UNAVAILABLE }) {
        EXPECT_FALSE(IsCoordinatorCasConflict(Status(code, "not a CAS conflict")));
    }
}

constexpr char COORDINATOR_A[] = "coordinator-a";
constexpr char COORDINATOR_B[] = "coordinator-b";
constexpr char WATCHER_ADDRESS[] = "127.0.0.1:31501";

class DeterministicCoordinatorProxy final : public ICoordinatorServiceProxy {
public:
    struct WatchStep {
        Status status;
        std::string coordinatorId;
        std::vector<KeyValueEntry> initialKvs;
    };

    struct WatchCall {
        std::string key;
        std::string rangeEnd;
        int64_t watchId;
        std::string registrationId;
    };

    struct CancelCall {
        std::vector<int64_t> watchIds;
        std::string expectedCoordinatorId;
    };

    ~DeterministicCoordinatorProxy() override = default;

    Status Init() override
    {
        return Status::OK();
    }

    Status Put(const std::string &, const std::string &value, int64_t ttlMs, int64_t, int64_t &version,
               int64_t &revision,
               int32_t timeoutMs, std::string *coordinatorId, const std::string &expectedCoordinatorId,
               int64_t expectedModRevision) override
    {
        std::unique_lock<std::mutex> lock(mutex_);
        ++putCalls_;
        lastPutTimeoutMs_ = timeoutMs;
        lastPutTtlMs_ = ttlMs;
        if (blockNextPutBeforeCommit_) {
            blockNextPutBeforeCommit_ = false;
            putEntered_ = true;
            watchCv_.notify_all();
            const bool released = watchCv_.wait_for(lock, std::chrono::milliseconds(timeoutMs),
                                                    [this] { return !blockPutBeforeCommit_; });
            if (!released) {
                blockPutBeforeCommit_ = false;
                return Status(K_RPC_DEADLINE_EXCEEDED, "injected Put deadline exceeded");
            }
        }
        if (!putStatuses_.empty()) {
            auto status = std::move(putStatuses_.front());
            putStatuses_.erase(putStatuses_.begin());
            if (status.IsError()) {
                return status;
            }
        }
        if (putStatus_.IsError()) {
            return putStatus_;
        }
        lastExpectedCoordinatorId_ = expectedCoordinatorId;
        lastExpectedModRevision_ = expectedModRevision;
        if (!expectedCoordinatorId.empty() && expectedCoordinatorId != putCoordinatorId_) {
            return Status(K_TRY_AGAIN, "membership Coordinator changed");
        }
        if (expectedModRevision != COORDINATOR_NO_MOD_REVISION_CHECK && expectedModRevision != putRevision_) {
            return Status(K_TRY_AGAIN, "membership incarnation changed");
        }
        version = ++putVersion_;
        revision = ++putRevision_;
        lastPutValue_ = value;
        observedCoordinatorId_ = putCoordinatorId_;
        if (blockNextPutAfterCommit_) {
            blockNextPutAfterCommit_ = false;
            putCommitted_ = true;
            watchCv_.notify_all();
            watchCv_.wait(lock, [this] { return !blockPutAfterCommit_; });
        }
        if (coordinatorId != nullptr) {
            *coordinatorId = putCoordinatorId_;
        }
        return Status::OK();
    }

    Status Range(const std::string &, const std::string &, std::vector<KeyValueEntry> &entries, int64_t &revision,
                 int32_t, std::string *coordinatorId) override
    {
        std::unique_lock<std::mutex> lock(mutex_);
        ++rangeCalls_;
        if (rangeFailure_.IsError()) {
            rangeFailureEntered_.set_value();
            return rangeFailure_;
        }
        if (blockNextRange_) {
            blockNextRange_ = false;
            rangeEntered_ = true;
            watchCv_.notify_all();
            watchCv_.wait(lock, [this] { return !blockRange_; });
        }
        entries = rangeEntries_;
        revision = putRevision_;
        observedCoordinatorId_ = putCoordinatorId_;
        if (coordinatorId != nullptr) {
            *coordinatorId = putCoordinatorId_;
        }
        return Status::OK();
    }

    Status DeleteRange(const std::string &, const std::string &, int64_t &deleted, int64_t &, int32_t,
                       int64_t expectedModRevision) override
    {
        std::unique_lock<std::mutex> lock(mutex_);
        if (blockNextDelete_) {
            blockNextDelete_ = false;
            deleteEntered_ = true;
            watchCv_.notify_all();
            watchCv_.wait(lock, [this] { return !blockDelete_; });
        }
        lastDeleteModRevision_ = expectedModRevision;
        if (putRevision_ != 0 && expectedModRevision != COORDINATOR_NO_MOD_REVISION_CHECK
            && expectedModRevision != putRevision_) {
            return Status(K_TRY_AGAIN, "membership incarnation changed");
        }
        deleted = putRevision_ == 0 ? 0 : 1;
        putRevision_ = 0;
        return Status::OK();
    }

    Status DeleteMembership(const std::string &key, int64_t &deleted, int64_t &revision, int32_t timeoutMs,
                            const std::string &expectedCoordinatorId, int64_t expectedModRevision) override
    {
        {
            std::lock_guard<std::mutex> lock(mutex_);
            lastDeleteCoordinatorId_ = expectedCoordinatorId;
            lastDeleteModRevision_ = expectedModRevision;
            membershipDeleteUsed_ = true;
            if (expectedCoordinatorId != putCoordinatorId_) {
                return Status(K_TRY_AGAIN, "membership Coordinator changed");
            }
        }
        auto status = DeleteRange(key, "", deleted, revision, timeoutMs, expectedModRevision);
        return status;
    }

    Status WatchRange(const std::string &key, const std::string &rangeEnd, const std::string &, const std::string &registrationId,
                      int64_t &watchId, std::vector<KeyValueEntry> &initialKvs, int32_t,
                      std::string *coordinatorId, bool skipInitialKvs = false, int64_t * = nullptr) override
    {
        WatchStep step{ Status::OK(), COORDINATOR_A, {} };
        std::function<void()> hook;
        {
            std::unique_lock<std::mutex> lock(mutex_);
            watchEntered_ = true;
            watchCv_.notify_all();
            watchCv_.wait(lock, [this] { return !blockWatch_; });
            if (nextWatchStep_ < watchSteps_.size()) {
                step = watchSteps_[nextWatchStep_++];
            }
            watchId = nextWatchId_++;
            watchCalls_.push_back({ key, rangeEnd, watchId, registrationId });
            hook = beforeWatchReturn_;
            if (step.status.IsOk()) {
                observedCoordinatorId_ = step.coordinatorId;
                initialKvs = skipInitialKvs ? std::vector<KeyValueEntry>{} : step.initialKvs;
                if (coordinatorId != nullptr) {
                    *coordinatorId = step.coordinatorId;
                }
            }
        }
        if (hook != nullptr) {
            hook();
        }
        return step.status;
    }

    Status CancelWatch(const std::string &, const std::vector<int64_t> &watchIds,
                       const std::string &expectedCoordinatorId, int32_t) override
    {
        std::lock_guard<std::mutex> lock(mutex_);
        cancelCalls_.push_back({ watchIds, expectedCoordinatorId });
        return Status::OK();
    }

    Status KeepAlive(const std::string &, int64_t &ttlMs, int64_t &remainingTtlMs, int32_t, std::string *coordinatorId,
                     const std::string &expectedCoordinatorId, int64_t expectedModRevision,
                     const std::vector<std::string> &failedTargets = {}, uint64_t summaryVersion = 0,
                     const std::vector<uint64_t> &failedTargetGenerations = {}) override
    {
        std::unique_lock<std::mutex> lock(mutex_);
        lastKeepAliveCoordinatorId_ = expectedCoordinatorId;
        lastKeepAliveModRevision_ = expectedModRevision;
        lastFailedTargets_ = failedTargets;
        lastFailedTargetGenerations_ = failedTargetGenerations;
        lastKeepAliveSummaryVersion_ = summaryVersion;
        ++keepAliveCalls_;
        keepAliveEntered_ = true;
        watchCv_.notify_all();
        watchCv_.wait(lock, [this] { return !blockKeepAlive_; });
        if (keepAliveStatus_.IsError()) {
            return keepAliveStatus_;
        }
        if (putRevision_ == 0) {
            return Status(K_NOT_FOUND, "membership does not exist");
        }
        if (expectedModRevision != COORDINATOR_NO_MOD_REVISION_CHECK && expectedModRevision != putRevision_) {
            return Status(K_TRY_AGAIN, "membership incarnation changed");
        }
        remainingTtlMs = ttlMs;
        observedCoordinatorId_ = putCoordinatorId_;
        if (coordinatorId != nullptr) {
            *coordinatorId = putCoordinatorId_;
        }
        return Status::OK();
    }

    Status CAS(const std::string &, const CasProcessFunc &, int64_t &, int64_t &) override
    {
        return Status(K_RUNTIME_ERROR, "unused fake CAS");
    }

    Status GetCoordinatorId(std::string &coordinatorId, int32_t) override
    {
        std::lock_guard<std::mutex> lock(mutex_);
        ++identityProbes_;
        coordinatorId = probeCoordinatorId_.empty() ? observedCoordinatorId_ : probeCoordinatorId_;
        observedCoordinatorId_ = coordinatorId;
        return Status::OK();
    }

    Status ReportTopologyRecoveryCandidate(const coordinator::ReportTopologyRecoveryCandidateReqPb &,
                                           coordinator::ReportTopologyRecoveryCandidateRspPb &, int32_t) override
    {
        return Status(K_RUNTIME_ERROR, "unused fake recovery report");
    }

    Status GetClusterRawSnapshot(const coordinator::GetClusterRawSnapshotReqPb &,
                                 coordinator::GetClusterRawSnapshotRspPb &, int32_t) override
    {
        return Status(K_RUNTIME_ERROR, "unused fake GetClusterRawSnapshot");
    }

    void GetObservedCoordinatorId(std::string &coordinatorId) const override
    {
        std::lock_guard<std::mutex> lock(mutex_);
        coordinatorId = observedCoordinatorId_;
    }

    void AddWatchStep(Status status, std::string coordinatorId, std::vector<KeyValueEntry> initialKvs = {})
    {
        std::lock_guard<std::mutex> lock(mutex_);
        watchSteps_.push_back({ std::move(status), std::move(coordinatorId), std::move(initialKvs) });
    }

    void SetPutCoordinatorId(std::string coordinatorId)
    {
        std::lock_guard<std::mutex> lock(mutex_);
        putCoordinatorId_ = std::move(coordinatorId);
    }

    void SetPutStatus(Status status)
    {
        std::lock_guard<std::mutex> lock(mutex_);
        putStatus_ = std::move(status);
    }

    void AddPutStatus(Status status)
    {
        std::lock_guard<std::mutex> lock(mutex_);
        putStatuses_.push_back(std::move(status));
    }

    void SetKeepAliveStatus(Status status)
    {
        std::lock_guard<std::mutex> lock(mutex_);
        keepAliveStatus_ = std::move(status);
    }

    void BlockNextKeepAlive()
    {
        std::lock_guard<std::mutex> lock(mutex_);
        keepAliveEntered_ = false;
        blockKeepAlive_ = true;
    }

    bool WaitForBlockedKeepAlive(std::chrono::milliseconds timeout)
    {
        std::unique_lock<std::mutex> lock(mutex_);
        return watchCv_.wait_for(lock, timeout, [this] { return keepAliveEntered_; });
    }

    void ReleaseBlockedKeepAlive()
    {
        std::lock_guard<std::mutex> lock(mutex_);
        blockKeepAlive_ = false;
        watchCv_.notify_all();
    }

    void BlockNextPutBeforeCommit()
    {
        std::lock_guard<std::mutex> lock(mutex_);
        putEntered_ = false;
        blockNextPutBeforeCommit_ = true;
        blockPutBeforeCommit_ = true;
    }

    bool WaitForBlockedPut(std::chrono::milliseconds timeout)
    {
        std::unique_lock<std::mutex> lock(mutex_);
        return watchCv_.wait_for(lock, timeout, [this] { return putEntered_; });
    }

    void ReleaseBlockedPut()
    {
        std::lock_guard<std::mutex> lock(mutex_);
        blockPutBeforeCommit_ = false;
        watchCv_.notify_all();
    }

    void BlockNextPutAfterCommit()
    {
        std::lock_guard<std::mutex> lock(mutex_);
        putCommitted_ = false;
        blockNextPutAfterCommit_ = true;
        blockPutAfterCommit_ = true;
    }

    bool WaitForCommittedPut(std::chrono::milliseconds timeout)
    {
        std::unique_lock<std::mutex> lock(mutex_);
        return watchCv_.wait_for(lock, timeout, [this] { return putCommitted_; });
    }

    void ReleaseCommittedPut()
    {
        std::lock_guard<std::mutex> lock(mutex_);
        blockPutAfterCommit_ = false;
        watchCv_.notify_all();
    }

    void BlockNextRange()
    {
        std::lock_guard<std::mutex> lock(mutex_);
        rangeEntered_ = false;
        blockNextRange_ = true;
        blockRange_ = true;
    }

    bool WaitForBlockedRange(std::chrono::milliseconds timeout)
    {
        std::unique_lock<std::mutex> lock(mutex_);
        return watchCv_.wait_for(lock, timeout, [this] { return rangeEntered_; });
    }

    void ReleaseBlockedRange()
    {
        std::lock_guard<std::mutex> lock(mutex_);
        blockRange_ = false;
        watchCv_.notify_all();
    }

    void BlockNextDelete()
    {
        std::lock_guard<std::mutex> lock(mutex_);
        deleteEntered_ = false;
        blockNextDelete_ = true;
        blockDelete_ = true;
    }

    bool WaitForBlockedDelete(std::chrono::milliseconds timeout)
    {
        std::unique_lock<std::mutex> lock(mutex_);
        return watchCv_.wait_for(lock, timeout, [this] { return deleteEntered_; });
    }

    void ReleaseBlockedDelete()
    {
        std::lock_guard<std::mutex> lock(mutex_);
        blockDelete_ = false;
        watchCv_.notify_all();
    }

    void SetBeforeWatchReturn(std::function<void()> hook)
    {
        std::lock_guard<std::mutex> lock(mutex_);
        beforeWatchReturn_ = std::move(hook);
    }

    void BlockNextWatch()
    {
        std::lock_guard<std::mutex> lock(mutex_);
        watchEntered_ = false;
        blockWatch_ = true;
    }

    void WaitForBlockedWatch()
    {
        std::unique_lock<std::mutex> lock(mutex_);
        watchCv_.wait(lock, [this] { return watchEntered_; });
    }

    void ReleaseBlockedWatch()
    {
        std::lock_guard<std::mutex> lock(mutex_);
        blockWatch_ = false;
        watchCv_.notify_all();
    }

    std::vector<WatchCall> WatchCalls() const
    {
        std::lock_guard<std::mutex> lock(mutex_);
        return watchCalls_;
    }

    std::vector<CancelCall> CancelCalls() const
    {
        std::lock_guard<std::mutex> lock(mutex_);
        return cancelCalls_;
    }

    std::string LastExpectedCoordinatorId() const
    {
        std::lock_guard<std::mutex> lock(mutex_);
        return lastExpectedCoordinatorId_;
    }

    int64_t LastExpectedModRevision() const
    {
        std::lock_guard<std::mutex> lock(mutex_);
        return lastExpectedModRevision_;
    }

    int32_t LastPutTimeoutMs() const
    {
        std::lock_guard<std::mutex> lock(mutex_);
        return lastPutTimeoutMs_;
    }

    std::string LastPutValue() const
    {
        std::lock_guard<std::mutex> lock(mutex_);
        return lastPutValue_;
    }

    int64_t LastPutTtlMs() const
    {
        std::lock_guard<std::mutex> lock(mutex_);
        return lastPutTtlMs_;
    }

    int64_t LastKeepAliveModRevision() const
    {
        std::lock_guard<std::mutex> lock(mutex_);
        return lastKeepAliveModRevision_;
    }

    bool WaitForKeepAliveRevision(int64_t expectedRevision, size_t minimumCalls, std::chrono::milliseconds timeout)
    {
        std::unique_lock<std::mutex> lock(mutex_);
        return watchCv_.wait_for(lock, timeout, [this, expectedRevision, minimumCalls] {
            return keepAliveCalls_ >= minimumCalls && lastKeepAliveModRevision_ == expectedRevision;
        });
    }

    size_t KeepAliveCalls() const
    {
        std::lock_guard<std::mutex> lock(mutex_);
        return keepAliveCalls_;
    }

    size_t RangeCalls() const
    {
        std::lock_guard<std::mutex> lock(mutex_);
        return rangeCalls_;
    }

    size_t PutCalls() const
    {
        std::lock_guard<std::mutex> lock(mutex_);
        return putCalls_;
    }

    int64_t LastDeleteModRevision() const
    {
        std::lock_guard<std::mutex> lock(mutex_);
        return lastDeleteModRevision_;
    }

    std::string LastDeleteCoordinatorId() const
    {
        std::lock_guard<std::mutex> lock(mutex_);
        return lastDeleteCoordinatorId_;
    }

    bool MembershipDeleteUsed() const
    {
        std::lock_guard<std::mutex> lock(mutex_);
        return membershipDeleteUsed_;
    }

    std::vector<std::string> LastFailedTargets() const
    {
        std::lock_guard<std::mutex> lock(mutex_);
        return lastFailedTargets_;
    }

    std::vector<uint64_t> LastFailedTargetGenerations() const
    {
        std::lock_guard<std::mutex> lock(mutex_);
        return lastFailedTargetGenerations_;
    }

    void ReplaceMembershipIncarnation()
    {
        std::lock_guard<std::mutex> lock(mutex_);
        ++putVersion_;
        ++putRevision_;
    }

    void SetMembershipRevision(int64_t revision)
    {
        std::lock_guard<std::mutex> lock(mutex_);
        putRevision_ = revision;
    }

    void InstallEnsuredValue(const std::string &value, int64_t &revision)
    {
        std::lock_guard<std::mutex> lock(mutex_);
        ++putVersion_;
        revision = ++putRevision_;
        lastPutValue_ = value;
    }

    std::future<void> FailRangeAndProbe(StatusCode code, std::string coordinatorId)
    {
        std::lock_guard<std::mutex> lock(mutex_);
        rangeFailure_ = Status(code, "injected Range failure");
        probeCoordinatorId_ = std::move(coordinatorId);
        return rangeFailureEntered_.get_future();
    }

    size_t IdentityProbes() const
    {
        std::lock_guard<std::mutex> lock(mutex_);
        return identityProbes_;
    }

    void SetRangeEntries(std::vector<KeyValueEntry> entries)
    {
        std::lock_guard<std::mutex> lock(mutex_);
        rangeEntries_ = std::move(entries);
    }

private:
    // Protects every fake response, observation and deterministic watch barrier below.
    mutable std::mutex mutex_;
    std::condition_variable watchCv_;
    std::vector<WatchStep> watchSteps_;
    size_t nextWatchStep_{ 0 };
    int64_t nextWatchId_{ 1 };
    std::vector<WatchCall> watchCalls_;
    std::vector<CancelCall> cancelCalls_;
    std::string observedCoordinatorId_;
    std::string lastExpectedCoordinatorId_;
    std::string lastKeepAliveCoordinatorId_;
    std::string lastDeleteCoordinatorId_;
    int64_t lastExpectedModRevision_{ 0 };
    int32_t lastPutTimeoutMs_{ 0 };
    int64_t lastPutTtlMs_{ 0 };
    int64_t lastKeepAliveModRevision_{ 0 };
    int64_t lastDeleteModRevision_{ 0 };
    bool membershipDeleteUsed_{ false };
    size_t putCalls_{ 0 };
    size_t rangeCalls_{ 0 };
    Status rangeFailure_;
    std::promise<void> rangeFailureEntered_;
    std::string probeCoordinatorId_;
    size_t identityProbes_{ 0 };
    size_t keepAliveCalls_{ 0 };
    std::vector<std::string> lastFailedTargets_;
    std::vector<uint64_t> lastFailedTargetGenerations_;
    uint64_t lastKeepAliveSummaryVersion_{ 0 };
    int64_t putVersion_{ 0 };
    int64_t putRevision_{ 0 };
    std::vector<KeyValueEntry> rangeEntries_;
    std::string lastPutValue_;
    std::string putCoordinatorId_{ COORDINATOR_A };
    Status putStatus_{ Status::OK() };
    std::vector<Status> putStatuses_;
    Status keepAliveStatus_{ Status(K_RUNTIME_ERROR, "unused fake KeepAlive") };
    std::function<void()> beforeWatchReturn_;
    bool blockWatch_{ false };
    bool watchEntered_{ false };
    bool blockKeepAlive_{ false };
    bool keepAliveEntered_{ false };
    bool blockNextPutBeforeCommit_{ false };
    bool blockPutBeforeCommit_{ false };
    bool putEntered_{ false };
    bool blockNextPutAfterCommit_{ false };
    bool blockPutAfterCommit_{ false };
    bool putCommitted_{ false };
    bool blockNextRange_{ false };
    bool blockRange_{ false };
    bool rangeEntered_{ false };
    bool blockNextDelete_{ false };
    bool blockDelete_{ false };
    bool deleteEntered_{ false };
};

class BlockingMembershipEnsure {
public:
    BlockingMembershipEnsure(DeterministicCoordinatorProxy &proxy, MemberLifecycleState expectedState)
        : proxy_(proxy), expectedState_(expectedState)
    {
    }

    Status Run(const DsCoordinationBackend::MembershipRenewalPayload &payload, int64_t &revision)
    {
        MembershipValue captured;
        RETURN_IF_NOT_OK(MembershipValueCodec::Decode(payload.encodedValue, captured));
        CHECK_FAIL_RETURN_STATUS(expectedState_ == MemberLifecycleState::UNKNOWN
                                     || captured.lifecycleState == expectedState_,
                                 K_INVALID, "Ensure captured an unexpected membership state");
        std::unique_lock<std::mutex> lock(mutex_);
        entered_ = true;
        cv_.notify_all();
        cv_.wait(lock, [this] { return released_; });
        proxy_.InstallEnsuredValue(payload.encodedValue, revision);
        return Status::OK();
    }

    bool WaitForEntry(std::chrono::milliseconds timeout)
    {
        std::unique_lock<std::mutex> lock(mutex_);
        const bool reached = cv_.wait_for(lock, timeout, [this] { return entered_; });
        if (!reached) {
            released_ = true;
            cv_.notify_all();
        }
        return reached;
    }

    void Release()
    {
        std::lock_guard<std::mutex> lock(mutex_);
        released_ = true;
        cv_.notify_all();
    }

private:
    DeterministicCoordinatorProxy &proxy_;
    MemberLifecycleState expectedState_;
    std::mutex mutex_;
    std::condition_variable cv_;
    bool entered_{ false };
    bool released_{ false };
};

class BlockingMembershipEnsureAfterCommit {
public:
    explicit BlockingMembershipEnsureAfterCommit(DeterministicCoordinatorProxy &proxy) : proxy_(proxy) {}

    Status Run(const DsCoordinationBackend::MembershipRenewalPayload &payload, int64_t &revision)
    {
        proxy_.InstallEnsuredValue(payload.encodedValue, revision);
        std::unique_lock<std::mutex> lock(mutex_);
        committed_ = true;
        cv_.notify_all();
        cv_.wait(lock, [this] { return released_; });
        return Status::OK();
    }

    bool WaitForCommit(std::chrono::milliseconds timeout)
    {
        std::unique_lock<std::mutex> lock(mutex_);
        return cv_.wait_for(lock, timeout, [this] { return committed_; });
    }

    void Release()
    {
        std::lock_guard<std::mutex> lock(mutex_);
        released_ = true;
        cv_.notify_all();
    }

private:
    DeterministicCoordinatorProxy &proxy_;
    std::mutex mutex_;
    std::condition_variable cv_;
    bool committed_{ false };
    bool released_{ false };
};

std::vector<WatchKey> TwoWatchPlan()
{
    return { { "/datasystem/c/topology", "", 0 }, { "/datasystem/c/notify", WATCHER_ADDRESS, 0 } };
}

void AddSuccessfulBatch(DeterministicCoordinatorProxy &proxy, const std::string &coordinatorId)
{
    proxy.AddWatchStep(Status::OK(), coordinatorId);
    proxy.AddWatchStep(Status::OK(), coordinatorId);
}

Status ReadRenewalValue(const DsCoordinationBackend &backend, MembershipValue &value)
{
    DsCoordinationBackend::MembershipRenewalPayload payload;
    RETURN_IF_NOT_OK(backend.GetMembershipRenewalPayload(payload));
    return MembershipValueCodec::Decode(payload.encodedValue, value);
}

TEST(DsCoordinationBackendSessionTest, CommitsOnlyCompleteSameCoordinatorBatch)
{
    DeterministicCoordinatorProxy proxy;
    std::atomic<int> eventCount{ 0 };
    KeyValueEntry topology{ "/datasystem/c/topology/", "topology", 1, 1 };
    KeyValueEntry notification{ "/datasystem/c/notify/127.0.0.1:31501", "notify", 1, 2 };
    proxy.AddWatchStep(Status::OK(), COORDINATOR_A, { topology });
    proxy.AddWatchStep(Status::OK(), COORDINATOR_A, { notification });
    DsCoordinationBackend backend(&proxy, WATCHER_ADDRESS);
    proxy.SetBeforeWatchReturn([&backend, &eventCount] {
        EXPECT_EQ(eventCount.load(), 0);
        EXPECT_FALSE(backend.OwnsWatchIdentity(COORDINATOR_A, 1));
        EXPECT_TRUE(backend.IsWatchRegistrationInProgress());
    });
    backend.SetEventHandler([&eventCount](CoordinationEvent &&) { ++eventCount; });

    auto plan = TwoWatchPlan();
    size_t snapshotEvents = 0;
    plan[0].initialSnapshotHandler = [&](const std::vector<CoordinationEvent> &events, int64_t,
                                          const std::string &authority, int64_t watchId) {
        EXPECT_TRUE(backend.OwnsWatchIdentity(authority, watchId));
        snapshotEvents += events.size();
        EXPECT_EQ(events.size(), 1U);
        if (!events.empty()) {
            EXPECT_EQ(events.front().value, "topology");
        }
        return Status::OK();
    };
    ASSERT_TRUE(backend.WatchEvents(plan).IsOk());
    EXPECT_EQ(snapshotEvents, 1U);

    EXPECT_EQ(eventCount.load(), 3);
    EXPECT_TRUE(backend.OwnsWatchIdentity(COORDINATOR_A, 1));
    EXPECT_TRUE(backend.OwnsWatchIdentity(COORDINATOR_A, 2));
    EXPECT_FALSE(backend.OwnsWatchIdentity(COORDINATOR_B, 1));
}

TEST(DsCoordinationBackendSessionTest, RegisteredCallbackCanReadAndRewatchOutsideRegistrationLock)
{
    DeterministicCoordinatorProxy proxy;
    AddSuccessfulBatch(proxy, COORDINATOR_A);
    AddSuccessfulBatch(proxy, COORDINATOR_B);
    DsCoordinationBackend backend(&proxy, WATCHER_ADDRESS);
    size_t callbacks = 0;
    backend.SetWatchRegisteredHandler([&] {
        ++callbacks;
        EXPECT_FALSE(backend.IsWatchRegistrationInProgress());
        proxy.SetPutCoordinatorId(COORDINATOR_B);
        std::vector<std::pair<std::string, std::string>> members;
        return backend.GetAll("/datasystem/c/cluster", members);
    });
    EXPECT_TRUE(backend.WatchEvents(TwoWatchPlan()).IsOk());
    EXPECT_EQ(callbacks, 1U);
    EXPECT_TRUE(backend.OwnsWatchIdentity(COORDINATOR_B, 3));
    EXPECT_FALSE(backend.OwnsWatchIdentity(COORDINATOR_A, 1));
    EXPECT_EQ(proxy.WatchCalls().size(), 4U);
}

TEST(DsCoordinationBackendSessionTest, FailedRpcDuringRegistrationStillProbesAfterUnlock)
{
    for (auto code : { K_NOT_READY, K_RPC_DEADLINE_EXCEEDED }) {
        DeterministicCoordinatorProxy proxy;
        AddSuccessfulBatch(proxy, COORDINATOR_A);
        AddSuccessfulBatch(proxy, COORDINATOR_B);
        DsCoordinationBackend backend(&proxy, WATCHER_ADDRESS);
        std::promise<void> entered, release;
        auto ready = entered.get_future();
        auto resume = release.get_future().share();
        std::atomic<bool> first{ true };
        proxy.SetBeforeWatchReturn([&] {
            if (first.exchange(false)) {
                entered.set_value();
                resume.wait();
            }
        });
        std::atomic<size_t> callbacks{ 0 };
        backend.SetWatchRegisteredHandler([&] { ++callbacks; return Status::OK(); });
        auto registering = std::async(std::launch::async, [&] { return backend.WatchEvents(TwoWatchPlan()); });
        ready.wait();
        auto failed = proxy.FailRangeAndProbe(code, COORDINATOR_B);
        auto reading = std::async(std::launch::async, [&] {
            std::vector<std::pair<std::string, std::string>> members;
            return backend.GetAll("/datasystem/c/cluster", members);
        });
        failed.wait();
        EXPECT_EQ(reading.wait_for(std::chrono::milliseconds(50)), std::future_status::timeout);
        release.set_value();
        EXPECT_TRUE(registering.get().IsOk());
        EXPECT_EQ(reading.get().GetCode(), code);
        EXPECT_EQ(proxy.IdentityProbes(), 1U);
        EXPECT_TRUE(backend.OwnsWatchIdentity(COORDINATOR_B, 3));
        EXPECT_FALSE(backend.OwnsWatchIdentity(COORDINATOR_A, 1));
        EXPECT_EQ(callbacks.load(), 2U);
    }
}

TEST(DsCoordinationBackendSessionTest, ShutdownDrainsRegisteredCallback)
{
    DeterministicCoordinatorProxy proxy;
    AddSuccessfulBatch(proxy, COORDINATOR_A);
    DsCoordinationBackend backend(&proxy, WATCHER_ADDRESS);
    std::promise<void> entered, release;
    auto ready = entered.get_future();
    auto resume = release.get_future().share();
    backend.SetWatchRegisteredHandler([&] {
        entered.set_value();
        resume.wait();
        return Status::OK();
    });
    auto registering = std::async(std::launch::async, [&] { return backend.WatchEvents(TwoWatchPlan()); });
    ready.wait();
    auto stopping = std::async(std::launch::async, [&] { return backend.ShutdownEventSources(); });
    EXPECT_EQ(stopping.wait_for(std::chrono::milliseconds(50)), std::future_status::timeout);
    release.set_value();
    EXPECT_TRUE(registering.get().IsOk());
    EXPECT_TRUE(stopping.get().IsOk());
}

TEST(DsCoordinationBackendSessionTest, ShutdownEventSourcesPreservesSynchronousOperations)
{
    DeterministicCoordinatorProxy proxy;
    AddSuccessfulBatch(proxy, COORDINATOR_A);
    DsCoordinationBackend backend(&proxy, WATCHER_ADDRESS);
    ASSERT_TRUE(backend.WatchEvents(TwoWatchPlan()).IsOk());
    ASSERT_TRUE(backend.ShutdownEventSources().IsOk());

    const std::string expected = "synchronous-value";
    ASSERT_TRUE(backend.CAS("/sync", "key", "", expected).IsOk());
    ASSERT_EQ(proxy.LastPutValue(), expected);
    proxy.SetRangeEntries({ { "/sync/key", proxy.LastPutValue(), 1, 1 } });
    std::string actual;
    ASSERT_TRUE(backend.Get("/sync", "key", actual).IsOk());
    EXPECT_EQ(actual, expected);
}

TEST(DsCoordinationBackendSessionTest, RawValueCasCarriesRangeCoordinatorIdFence)
{
    DeterministicCoordinatorProxy proxy;
    DsCoordinationBackend backend(&proxy, WATCHER_ADDRESS);

    ASSERT_TRUE(backend.CAS("/election", "master", "", "127.0.0.1:31502").IsOk());

    EXPECT_EQ(proxy.LastExpectedCoordinatorId(), COORDINATOR_A);
}

TEST(DsCoordinationBackendSessionTest, CrossCoordinatorBatchRollsBackAndPreservesOldBatch)
{
    DeterministicCoordinatorProxy proxy;
    AddSuccessfulBatch(proxy, COORDINATOR_A);
    DsCoordinationBackend backend(&proxy, WATCHER_ADDRESS);
    ASSERT_TRUE(backend.WatchEvents(TwoWatchPlan()).IsOk());
    proxy.AddWatchStep(Status::OK(), COORDINATOR_A);
    proxy.AddWatchStep(Status::OK(), COORDINATOR_B);

    EXPECT_EQ(backend.WatchEvents(TwoWatchPlan()).GetCode(), K_TRY_AGAIN);

    EXPECT_TRUE(backend.OwnsWatchIdentity(COORDINATOR_A, 1));
    EXPECT_TRUE(backend.OwnsWatchIdentity(COORDINATOR_A, 2));
    const auto cancellations = proxy.CancelCalls();
    ASSERT_EQ(cancellations.size(), 2UL);
    const auto oldGeneration = std::find_if(cancellations.begin(), cancellations.end(), [](const auto &call) {
        return call.expectedCoordinatorId == COORDINATOR_A;
    });
    const auto newGeneration = std::find_if(cancellations.begin(), cancellations.end(), [](const auto &call) {
        return call.expectedCoordinatorId == COORDINATOR_B;
    });
    ASSERT_NE(oldGeneration, cancellations.end());
    ASSERT_NE(newGeneration, cancellations.end());
    EXPECT_EQ(oldGeneration->watchIds, (std::vector<int64_t>{ 3 }));
    EXPECT_EQ(newGeneration->watchIds, (std::vector<int64_t>{ 4 }));
}

TEST(DsCoordinationBackendSessionTest, WatchRegistrationRetriesTransientFailures)
{
    DeterministicCoordinatorProxy proxy;
    for (auto code : { K_RPC_DEADLINE_EXCEEDED, K_RPC_UNAVAILABLE, K_NOT_READY, K_RPC_PEER_DEAD, K_TRY_AGAIN }) {
        proxy.AddWatchStep(Status(code, "transient registration failure"), COORDINATOR_A);
    }
    AddSuccessfulBatch(proxy, COORDINATOR_A);
    DsCoordinationBackend backend(&proxy, WATCHER_ADDRESS);
    ASSERT_TRUE(backend.WatchEvents(TwoWatchPlan()).IsOk());
    ASSERT_EQ(proxy.WatchCalls().size(), 7UL);
    EXPECT_EQ(proxy.WatchCalls().front().registrationId, proxy.WatchCalls()[5].registrationId);
    EXPECT_TRUE(proxy.CancelCalls().empty());
    EXPECT_TRUE(backend.OwnsWatchIdentity(COORDINATOR_A, 6));
    EXPECT_TRUE(backend.OwnsWatchIdentity(COORDINATOR_A, 7));
}

TEST(DsCoordinationBackendSessionTest, PartialRegistrationFailureRollsBackAndPreservesOldBatch)
{
    DeterministicCoordinatorProxy proxy;
    AddSuccessfulBatch(proxy, COORDINATOR_A);
    DsCoordinationBackend backend(&proxy, WATCHER_ADDRESS);
    ASSERT_TRUE(backend.WatchEvents(TwoWatchPlan()).IsOk());
    proxy.AddWatchStep(Status::OK(), COORDINATOR_A);
    proxy.AddWatchStep(Status(K_INVALID, "injected registration failure"), COORDINATOR_A);

    EXPECT_EQ(backend.WatchEvents(TwoWatchPlan()).GetCode(), K_INVALID);

    EXPECT_TRUE(backend.OwnsWatchIdentity(COORDINATOR_A, 1));
    EXPECT_TRUE(backend.OwnsWatchIdentity(COORDINATOR_A, 2));
    const auto cancellations = proxy.CancelCalls();
    ASSERT_EQ(cancellations.size(), 1UL);
    EXPECT_EQ(cancellations[0].watchIds, (std::vector<int64_t>{ 3 }));
    EXPECT_EQ(cancellations[0].expectedCoordinatorId, COORDINATOR_A);
}

TEST(DsCoordinationBackendSessionTest, ResetReplacesTheWholeCommittedBatch)
{
    DeterministicCoordinatorProxy proxy;
    AddSuccessfulBatch(proxy, COORDINATOR_A);
    AddSuccessfulBatch(proxy, COORDINATOR_A);
    DsCoordinationBackend backend(&proxy, WATCHER_ADDRESS);
    int resetCount = 0;
    backend.SetEventHandler([&resetCount](CoordinationEvent &&event) {
        if (event.type == CoordinationEventType::RESET) {
            ++resetCount;
        }
    });
    ASSERT_TRUE(backend.WatchEvents(TwoWatchPlan()).IsOk());

    CoordinationEvent reset{ CoordinationEventType::RESET, "", "", 0, 0 };
    backend.HandleWatchEvent(COORDINATOR_A, 1, std::move(reset));

    EXPECT_EQ(resetCount, 2);
    EXPECT_FALSE(backend.OwnsWatchIdentity(COORDINATOR_A, 1));
    EXPECT_FALSE(backend.OwnsWatchIdentity(COORDINATOR_A, 2));
    EXPECT_EQ(proxy.WatchCalls().size(), 2UL);
    proxy.SetPutCoordinatorId(COORDINATOR_A);
    ASSERT_TRUE(backend.InitKeepAlive("/datasystem/c/cluster", WATCHER_ADDRESS, false, true).IsOk());
    EXPECT_EQ(proxy.WatchCalls().size(), 2UL);
    std::vector<std::pair<std::string, std::string>> entries;
    ASSERT_TRUE(backend.GetAll("/datasystem/c/topology", entries).IsOk());
    EXPECT_EQ(resetCount, 3);
    EXPECT_FALSE(backend.OwnsWatchIdentity(COORDINATOR_A, 1));
    EXPECT_FALSE(backend.OwnsWatchIdentity(COORDINATOR_A, 2));
    EXPECT_TRUE(backend.OwnsWatchIdentity(COORDINATOR_A, 3));
    EXPECT_TRUE(backend.OwnsWatchIdentity(COORDINATOR_A, 4));
    const auto cancellations = proxy.CancelCalls();
    ASSERT_EQ(cancellations.size(), 1UL);
    EXPECT_EQ(cancellations[0].watchIds, (std::vector<int64_t>{ 1, 2 }));
    EXPECT_EQ(cancellations[0].expectedCoordinatorId, COORDINATOR_A);
}

TEST(DsCoordinationBackendSessionTest, MembershipIdentityChangeRewatchesAndDropsOldCallbacks)
{
    DeterministicCoordinatorProxy proxy;
    AddSuccessfulBatch(proxy, COORDINATOR_A);
    AddSuccessfulBatch(proxy, COORDINATOR_B);
    proxy.SetPutCoordinatorId(COORDINATOR_B);
    DsCoordinationBackend backend(&proxy, WATCHER_ADDRESS);
    std::vector<std::string> membershipIds;
    int eventCount = 0;
    backend.SetMembershipReadyHandler(
        [&membershipIds](const std::string &coordinatorId, bool) { membershipIds.push_back(coordinatorId); });
    backend.SetEventHandler([&eventCount](CoordinationEvent &&event) {
        if (event.type != CoordinationEventType::RESET) {
            ++eventCount;
        }
    });
    ASSERT_TRUE(backend.WatchEvents(TwoWatchPlan()).IsOk());

    ASSERT_TRUE(backend.InitKeepAlive("/datasystem/c/cluster", WATCHER_ADDRESS, false, true).IsOk());

    ASSERT_EQ(membershipIds.size(), 1UL);
    EXPECT_EQ(membershipIds[0], COORDINATOR_B);
    EXPECT_FALSE(backend.OwnsWatchIdentity(COORDINATOR_A, 1));
    std::vector<std::pair<std::string, std::string>> entries;
    ASSERT_TRUE(backend.GetAll("/datasystem/c/topology", entries).IsOk());
    EXPECT_FALSE(backend.OwnsWatchIdentity(COORDINATOR_A, 1));
    EXPECT_TRUE(backend.OwnsWatchIdentity(COORDINATOR_B, 3));
    CoordinationEvent stale{ CoordinationEventType::PUT, "/datasystem/c/topology/", "old", 1, 3 };
    backend.HandleWatchEvent(COORDINATOR_A, 1, std::move(stale));
    EXPECT_EQ(eventCount, 0);
    CoordinationEvent current{ CoordinationEventType::PUT, "/datasystem/c/topology/", "new", 1, 4 };
    backend.HandleWatchEvent(COORDINATOR_B, 3, std::move(current));
    EXPECT_EQ(eventCount, 1);
}

TEST(DsCoordinationBackendSessionTest, InitialLeaseFactSurvivesReadyLifecycleTransition)
{
    DeterministicCoordinatorProxy proxy;
    proxy.SetKeepAliveStatus(Status::OK());
    DsCoordinationBackend backend(&proxy, WATCHER_ADDRESS);

    ASSERT_TRUE(backend.InitKeepAlive("/datasystem/c/cluster", WATCHER_ADDRESS, false, true).IsOk());
    EXPECT_TRUE(backend.IsFirstKeepAliveSent());
    ASSERT_TRUE(backend.UpdateNodeState(MemberLifecycleState::READY).IsOk());
    EXPECT_TRUE(backend.IsFirstKeepAliveSent());
    ASSERT_TRUE(backend.UpdateNodeState(MemberLifecycleState::EXITING).IsOk());
    EXPECT_TRUE(backend.IsFirstKeepAliveSent());
    ASSERT_TRUE(backend.UpdateNodeState(MemberLifecycleState::READY).IsOk());
    HostPort localAddress;
    ASSERT_TRUE(localAddress.ParseString(WATCHER_ADDRESS).IsOk());
    ASSERT_TRUE(backend.InformReconciliationDone(localAddress).IsOk());
    MembershipValue stored;
    ASSERT_TRUE(MembershipValueCodec::Decode(proxy.LastPutValue(), stored).IsOk());
    EXPECT_EQ(stored.lifecycleState, MemberLifecycleState::EXITING);
}

TEST(DsCoordinationBackendSessionTest, InitialSuccessfulLeaseDoesNotReconcileBeforeReady)
{
    DeterministicCoordinatorProxy proxy;
    proxy.SetKeepAliveStatus(Status::OK());
    DsCoordinationBackend backend(&proxy, WATCHER_ADDRESS);
    int reconcileCalls = 0;
    backend.SetMembershipReconcileHandler([&reconcileCalls](bool) {
        ++reconcileCalls;
        return Status::OK();
    });

    ASSERT_TRUE(backend.InitKeepAlive("/datasystem/c/cluster", WATCHER_ADDRESS, false, true).IsOk());
    EXPECT_EQ(reconcileCalls, 0);
    ASSERT_TRUE(backend.UpdateNodeState(MemberLifecycleState::READY).IsOk());
    EXPECT_EQ(proxy.LastExpectedModRevision(), 1);
    EXPECT_TRUE(backend.ShutdownEventSources().IsOk());
}

TEST(DsCoordinationBackendSessionTest, InitialKeepAliveRetriesRoutingDeadlineExceeded)
{
    DeterministicCoordinatorProxy proxy;
    proxy.SetKeepAliveStatus(Status::OK());
    proxy.AddPutStatus(Status(K_RPC_DEADLINE_EXCEEDED, "leader not ready within route deadline"));
    proxy.AddPutStatus(Status::OK());
    DsCoordinationBackend backend(&proxy, WATCHER_ADDRESS);

    ASSERT_TRUE(backend.InitKeepAlive("/datasystem/c/cluster", WATCHER_ADDRESS, false, true).IsOk());
    EXPECT_EQ(proxy.PutCalls(), 2U);
}

TEST(DsCoordinationBackendSessionTest, InitialKeepAliveRereadsAfterCasConflicts)
{
    for (const auto code : { K_DUPLICATED, K_NOT_FOUND, K_DATA_INCONSISTENCY }) {
        SCOPED_TRACE(static_cast<int>(code));
        DeterministicCoordinatorProxy proxy;
        proxy.SetKeepAliveStatus(Status::OK());
        proxy.AddPutStatus(Status(code, "injected CAS conflict"));
        proxy.AddPutStatus(Status::OK());
        DsCoordinationBackend backend(&proxy, WATCHER_ADDRESS);

        ASSERT_TRUE(backend.InitKeepAlive("/datasystem/c/cluster", WATCHER_ADDRESS, false, true).IsOk());
        ASSERT_TRUE(backend.ShutdownEventSources().IsOk());
        constexpr size_t expectedAttempts = 2;
        EXPECT_EQ(proxy.PutCalls(), expectedAttempts);
        EXPECT_EQ(proxy.RangeCalls(), expectedAttempts);
    }
}

TEST(DsCoordinationBackendSessionTest, InitialKeepAliveDoesNotRetryInvalidParameter)
{
    DeterministicCoordinatorProxy proxy;
    proxy.AddPutStatus(Status(K_INVALID, "invalid membership"));
    DsCoordinationBackend backend(&proxy, WATCHER_ADDRESS);

    EXPECT_EQ(backend.InitKeepAlive("/datasystem/c/cluster", WATCHER_ADDRESS, false, true).GetCode(), K_INVALID);
    EXPECT_EQ(proxy.PutCalls(), 1U);
    EXPECT_EQ(proxy.RangeCalls(), 1U);
}

TEST(DsCoordinationBackendSessionTest, RecreatedMembershipIsBlockedUntilCleanupGatePasses)
{
    DeterministicCoordinatorProxy proxy;
    DsCoordinationBackend backend(&proxy, WATCHER_ADDRESS);
    std::atomic<size_t> gateCalls{ 0 };
    backend.SetMembershipRecreateGate([&gateCalls] {
        ++gateCalls;
        return Status(K_NOT_READY, "rejoin cleanup pending");
    });

    auto rc = backend.InitKeepAlive("/datasystem/c/cluster", WATCHER_ADDRESS, false, true);

    EXPECT_EQ(rc.GetCode(), K_NOT_READY);
    EXPECT_EQ(gateCalls.load(), 1U);
}

TEST(DsCoordinationBackendSessionTest, RecreatedMembershipInvalidatesWatchesAfterCleanupGatePasses)
{
    DeterministicCoordinatorProxy proxy;
    AddSuccessfulBatch(proxy, COORDINATOR_A);
    AddSuccessfulBatch(proxy, COORDINATOR_A);
    DsCoordinationBackend backend(&proxy, WATCHER_ADDRESS);
    size_t resetCount = 0;
    backend.SetMembershipRecreateGate([] { return Status::OK(); });
    backend.SetEventHandler([&resetCount](CoordinationEvent &&event) {
        if (event.type == CoordinationEventType::RESET) {
            ++resetCount;
        }
    });
    ASSERT_TRUE(backend.WatchEvents(TwoWatchPlan()).IsOk());
    ASSERT_EQ(resetCount, 1U);

    ASSERT_TRUE(backend.InitKeepAlive("/datasystem/c/cluster", WATCHER_ADDRESS, false, true).IsOk());

    EXPECT_EQ(resetCount, 2U);
    EXPECT_TRUE(backend.ShutdownEventSources().IsOk());
}

TEST(DsCoordinationBackendSessionTest, EnsuredMembershipIsBlockedUntilCleanupGatePasses)
{
    DeterministicCoordinatorProxy proxy;
    DsCoordinationBackend backend(&proxy, WATCHER_ADDRESS);
    std::atomic<size_t> gateCalls{ 0 };
    backend.SetMembershipRecreateGate([&gateCalls] {
        ++gateCalls;
        return Status(K_NOT_READY, "rejoin cleanup pending");
    });

    const auto rc = backend.OnMembershipEnsured(COORDINATOR_A, 17);

    EXPECT_EQ(rc.GetCode(), K_NOT_READY);
    EXPECT_EQ(gateCalls.load(), 1U);
    EXPECT_FALSE(backend.IsFirstKeepAliveSent());
}

TEST(DsCoordinationBackendSessionTest, PeerRpcFailuresNeedCountAndWindowBeforeReporting)
{
    const auto savedNodeTimeout = FLAGS_node_timeout_s;
    FLAGS_node_timeout_s = 3;
    Raii restore([savedNodeTimeout] { FLAGS_node_timeout_s = savedNodeTimeout; });
    DeterministicCoordinatorProxy proxy;
    DsCoordinationBackend backend(&proxy, WATCHER_ADDRESS);
    const HostPort target("127.0.0.1", 12002);
    const auto start = std::chrono::steady_clock::time_point(std::chrono::seconds(10));

    backend.RecordPeerRpcFailure(target, start);
    backend.RecordPeerRpcFailure(target, start + std::chrono::milliseconds(100));
    backend.RecordPeerRpcFailure(target, start + std::chrono::milliseconds(1'499));
    EXPECT_TRUE(backend.GetFailedTargets(start + std::chrono::milliseconds(1'499)).empty());

    backend.RecordPeerRpcFailure(target, start + std::chrono::milliseconds(1'500));
    const auto failedTargets = backend.GetFailedTargets(start + std::chrono::milliseconds(1'500));
    ASSERT_EQ(failedTargets.size(), 1);
    EXPECT_EQ(failedTargets.front(), "127.0.0.1:12002");
    EXPECT_TRUE(backend.ConsumeImmediateReportSignal());
    EXPECT_FALSE(backend.ConsumeImmediateReportSignal());
}

TEST(DsCoordinationBackendSessionTest, PeerRpcSuccessClearsFailureSummary)
{
    const auto savedNodeTimeout = FLAGS_node_timeout_s;
    FLAGS_node_timeout_s = 3;
    Raii restore([savedNodeTimeout] { FLAGS_node_timeout_s = savedNodeTimeout; });
    DeterministicCoordinatorProxy proxy;
    DsCoordinationBackend backend(&proxy, WATCHER_ADDRESS);
    const HostPort target("127.0.0.1", 12002);
    const auto start = std::chrono::steady_clock::time_point(std::chrono::seconds(10));

    backend.RecordPeerRpcFailure(target, start);
    backend.RecordPeerRpcFailure(target, start + std::chrono::milliseconds(750));
    backend.RecordPeerRpcFailure(target, start + std::chrono::milliseconds(1'500));
    ASSERT_FALSE(backend.GetFailedTargets(start + std::chrono::milliseconds(1'500)).empty());

    backend.RecordPeerRpcSuccess(target);

    EXPECT_TRUE(backend.GetFailedTargets(start + std::chrono::milliseconds(1'501)).empty());
    EXPECT_TRUE(backend.ConsumeImmediateReportSignal());
}

TEST(DsCoordinationBackendSessionTest, PeerRpcFailureQualificationMatchesReportedSummary)
{
    const auto savedNodeTimeout = FLAGS_node_timeout_s;
    FLAGS_node_timeout_s = 3;
    Raii restore([savedNodeTimeout] { FLAGS_node_timeout_s = savedNodeTimeout; });
    DeterministicCoordinatorProxy proxy;
    DsCoordinationBackend backend(&proxy, WATCHER_ADDRESS);
    const HostPort target("127.0.0.1", 12002);
    const auto start = std::chrono::steady_clock::time_point(std::chrono::seconds(10));

    backend.RecordPeerRpcFailure(target, start);
    backend.RecordPeerRpcFailure(target, start + std::chrono::milliseconds(750));
    EXPECT_FALSE(backend.IsPeerRpcFailureReported(target));

    backend.RecordPeerRpcFailure(target, start + std::chrono::milliseconds(1'500));
    EXPECT_TRUE(backend.IsPeerRpcFailureReported(target));

    backend.RecordPeerRpcSuccess(target);
    EXPECT_FALSE(backend.IsPeerRpcFailureReported(target));
}

TEST(DsCoordinationBackendSessionTest, SparseFailureStreamStillArms)
{
    const auto savedNodeTimeout = FLAGS_node_timeout_s;
    FLAGS_node_timeout_s = 3;
    Raii restore([savedNodeTimeout] { FLAGS_node_timeout_s = savedNodeTimeout; });
    DeterministicCoordinatorProxy proxy;
    DsCoordinationBackend backend(&proxy, WATCHER_ADDRESS);
    const HostPort target("127.0.0.1", 12002);
    const auto start = std::chrono::steady_clock::time_point(std::chrono::seconds(10));

    backend.RecordPeerRpcFailure(target, start);
    backend.RecordPeerRpcFailure(target, start + std::chrono::seconds(2));
    backend.RecordPeerRpcFailure(target, start + std::chrono::seconds(4));
    backend.RecordPeerRpcFailure(target, start + std::chrono::seconds(6));

    EXPECT_TRUE(backend.IsPeerRpcFailureReported(target));
    const auto failedTargets = backend.GetFailedTargets(start + std::chrono::seconds(6));
    ASSERT_EQ(failedTargets.size(), 1U);
    EXPECT_EQ(failedTargets.front(), "127.0.0.1:12002");
}

TEST(DsCoordinationBackendSessionTest, ClearPeerRpcFailureObservationsDropsAllPreExitEvidence)
{
    const auto savedNodeTimeout = FLAGS_node_timeout_s;
    FLAGS_node_timeout_s = 3;
    Raii restore([savedNodeTimeout] { FLAGS_node_timeout_s = savedNodeTimeout; });
    DeterministicCoordinatorProxy proxy;
    DsCoordinationBackend backend(&proxy, WATCHER_ADDRESS);
    const HostPort firstTarget("127.0.0.1", 12002);
    const HostPort secondTarget("127.0.0.1", 12003);
    const auto start = std::chrono::steady_clock::time_point(std::chrono::seconds(10));

    for (const auto &target : { firstTarget, secondTarget }) {
        backend.RecordPeerRpcFailure(target, start);
        backend.RecordPeerRpcFailure(target, start + std::chrono::milliseconds(750));
        backend.RecordPeerRpcFailure(target, start + std::chrono::milliseconds(1'500));
    }
    ASSERT_EQ(backend.GetFailedTargets(start + std::chrono::milliseconds(1'500)).size(), 2U);

    backend.ClearPeerRpcFailureObservations();

    EXPECT_TRUE(backend.GetFailedTargets(start + std::chrono::milliseconds(1'501)).empty());
    EXPECT_FALSE(backend.ConsumeImmediateReportSignal());
}

TEST(DsCoordinationBackendSessionTest, PeerRpcFailureSummarySurvivesSilenceUntilSuccess)
{
    const auto savedNodeTimeout = FLAGS_node_timeout_s;
    FLAGS_node_timeout_s = 3;
    Raii restore([savedNodeTimeout] { FLAGS_node_timeout_s = savedNodeTimeout; });
    DeterministicCoordinatorProxy proxy;
    DsCoordinationBackend backend(&proxy, WATCHER_ADDRESS);
    const HostPort target("127.0.0.1", 12002);
    const auto start = std::chrono::steady_clock::time_point(std::chrono::seconds(10));

    backend.RecordPeerRpcFailure(target, start);
    backend.RecordPeerRpcFailure(target, start + std::chrono::milliseconds(750));
    backend.RecordPeerRpcFailure(target, start + std::chrono::milliseconds(1'500));
    const auto failedTargets = backend.GetFailedTargets(start + std::chrono::milliseconds(1'500));
    ASSERT_EQ(failedTargets.size(), 1);
    EXPECT_EQ(failedTargets.front(), "127.0.0.1:12002");

    EXPECT_EQ(backend.GetFailedTargets(start + std::chrono::milliseconds(4'501)),
              (std::vector<std::string>{ "127.0.0.1:12002" }));
    EXPECT_TRUE(backend.ConsumeImmediateReportSignal());

    // Silence never clears evidence: only a successful peer RPC or a membership change does.
    EXPECT_EQ(backend.GetFailedTargets(start + std::chrono::milliseconds(7'501)),
              (std::vector<std::string>{ "127.0.0.1:12002" }));
    EXPECT_EQ(backend.GetFailedTargets(start + std::chrono::seconds(250)),
              (std::vector<std::string>{ "127.0.0.1:12002" }));

    backend.RecordPeerRpcSuccess(target);
    EXPECT_TRUE(backend.GetFailedTargets(start + std::chrono::seconds(251)).empty());
    // Clearing a reported target wakes the keepalive so the shrunken summary is delivered
    // promptly and the Coordinator retracts the vote.
    EXPECT_TRUE(backend.ConsumeImmediateReportSignal());
    EXPECT_FALSE(backend.ConsumeImmediateReportSignal());
}

TEST(DsCoordinationBackendSessionTest, ReportedTargetStaysInSummaryAfterKeepAliveDelivery)
{
    const auto savedNodeTimeout = FLAGS_node_timeout_s;
    FLAGS_node_timeout_s = 3;
    Raii restore([savedNodeTimeout] { FLAGS_node_timeout_s = savedNodeTimeout; });
    DeterministicCoordinatorProxy proxy;
    proxy.SetKeepAliveStatus(Status::OK());
    DsCoordinationBackend backend(&proxy, WATCHER_ADDRESS);
    ASSERT_TRUE(backend.InitKeepAlive("/datasystem/c/cluster", WATCHER_ADDRESS, false, true).IsOk());
    ASSERT_TRUE(proxy.WaitForKeepAliveRevision(1, 1, std::chrono::milliseconds(500)));
    const auto callsBeforeReport = proxy.KeepAliveCalls();

    const HostPort target("127.0.0.1", 12002);
    const auto qualifiedAt = std::chrono::steady_clock::now();
    const auto start = qualifiedAt - std::chrono::milliseconds(1'500);
    backend.RecordPeerRpcFailure(target, start);
    backend.RecordPeerRpcFailure(target, start + std::chrono::milliseconds(750));
    backend.RecordPeerRpcFailure(target, qualifiedAt);

    ASSERT_TRUE(proxy.WaitForKeepAliveRevision(1, callsBeforeReport + 1, std::chrono::milliseconds(1'000)));
    EXPECT_EQ(proxy.LastFailedTargets(), (std::vector<std::string>{ target.ToString() }));

    // Qualification rolled the accumulation at the reporting threshold, but the sticky reported
    // flag keeps the target listed so every keepalive still asserts it.
    EXPECT_EQ(backend.GetFailedTargets(std::chrono::steady_clock::now()),
              (std::vector<std::string>{ target.ToString() }));

    backend.RecordPeerRpcSuccess(target);
    EXPECT_TRUE(backend.GetFailedTargets(std::chrono::steady_clock::now()).empty());
    ASSERT_TRUE(backend.ShutdownEventSources().IsOk());
}

TEST(DsCoordinationBackendSessionTest, QualificationRollsEvidenceGenerationAcrossBatches)
{
    const auto savedNodeTimeout = FLAGS_node_timeout_s;
    FLAGS_node_timeout_s = 3;
    Raii restore([savedNodeTimeout] { FLAGS_node_timeout_s = savedNodeTimeout; });
    DeterministicCoordinatorProxy proxy;
    proxy.SetKeepAliveStatus(Status::OK());
    DsCoordinationBackend backend(&proxy, WATCHER_ADDRESS);
    ASSERT_TRUE(backend.InitKeepAlive("/datasystem/c/cluster", WATCHER_ADDRESS, false, true).IsOk());
    ASSERT_TRUE(proxy.WaitForKeepAliveRevision(1, 1, std::chrono::milliseconds(500)));
    ASSERT_TRUE(backend.ShutdownEventSources().IsOk());

    const HostPort target("127.0.0.1", 12002);
    const auto batchOne = std::chrono::steady_clock::time_point(std::chrono::seconds(100));
    backend.RecordPeerRpcFailure(target, batchOne - std::chrono::milliseconds(1'500));
    backend.RecordPeerRpcFailure(target, batchOne - std::chrono::milliseconds(750));
    backend.RecordPeerRpcFailure(target, batchOne);
    EXPECT_TRUE(backend.ConsumeImmediateReportSignal());
    std::vector<uint64_t> generations;
    EXPECT_EQ(backend.GetFailedTargets(batchOne, &generations), (std::vector<std::string>{ target.ToString() }));
    EXPECT_EQ(generations, (std::vector<uint64_t>{ 1 }));

    ASSERT_TRUE(backend.RenewKeepAliveOnce().IsOk());
    EXPECT_EQ(proxy.LastFailedTargets(), (std::vector<std::string>{ target.ToString() }));
    EXPECT_EQ(proxy.LastFailedTargetGenerations(), (std::vector<uint64_t>{ 1 }));

    // Repeated keepalive deliveries never reset the accumulation: the generation stays at the
    // last qualified window until a fresh batch re-qualifies.
    ASSERT_TRUE(backend.RenewKeepAliveOnce().IsOk());
    EXPECT_EQ(proxy.LastFailedTargetGenerations(), (std::vector<uint64_t>{ 1 }));

    const auto batchTwo = batchOne + std::chrono::seconds(10);
    backend.RecordPeerRpcFailure(target, batchTwo - std::chrono::milliseconds(1'500));
    backend.RecordPeerRpcFailure(target, batchTwo - std::chrono::milliseconds(750));
    backend.RecordPeerRpcFailure(target, batchTwo);
    EXPECT_TRUE(backend.ConsumeImmediateReportSignal());
    EXPECT_EQ(backend.GetFailedTargets(batchTwo, &generations), (std::vector<std::string>{ target.ToString() }));
    EXPECT_EQ(generations, (std::vector<uint64_t>{ 2 }));

    ASSERT_TRUE(backend.RenewKeepAliveOnce().IsOk());
    EXPECT_EQ(proxy.LastFailedTargetGenerations(), (std::vector<uint64_t>{ 2 }));
}

TEST(DsCoordinationBackendSessionTest, ReportedEntryRequalifiesNewBatchOnKeepAliveTime)
{
    const auto savedNodeTimeout = FLAGS_node_timeout_s;
    FLAGS_node_timeout_s = 3;
    Raii restore([savedNodeTimeout] { FLAGS_node_timeout_s = savedNodeTimeout; });
    DeterministicCoordinatorProxy proxy;
    proxy.SetKeepAliveStatus(Status::OK());
    DsCoordinationBackend backend(&proxy, WATCHER_ADDRESS);
    ASSERT_TRUE(backend.InitKeepAlive("/datasystem/c/cluster", WATCHER_ADDRESS, false, true).IsOk());
    ASSERT_TRUE(proxy.WaitForKeepAliveRevision(1, 1, std::chrono::milliseconds(500)));
    ASSERT_TRUE(backend.ShutdownEventSources().IsOk());

    const HostPort target("127.0.0.1", 12002);
    const auto batchOne = std::chrono::steady_clock::time_point(std::chrono::seconds(100));
    backend.RecordPeerRpcFailure(target, batchOne - std::chrono::milliseconds(1'500));
    backend.RecordPeerRpcFailure(target, batchOne - std::chrono::milliseconds(750));
    backend.RecordPeerRpcFailure(target, batchOne);
    std::vector<uint64_t> generations;
    EXPECT_EQ(backend.GetFailedTargets(batchOne, &generations), (std::vector<std::string>{ target.ToString() }));
    ASSERT_EQ(generations.size(), 1U);
    const uint64_t firstGeneration = generations.front();

    // The generation-one summary is actually delivered; the entry itself stays sticky because no
    // success clears it.
    ASSERT_TRUE(backend.RenewKeepAliveOnce().IsOk());
    EXPECT_EQ(proxy.LastFailedTargets(), (std::vector<std::string>{ target.ToString() }));
    EXPECT_EQ(proxy.LastFailedTargetGenerations(), (std::vector<uint64_t>{ firstGeneration }));

    // The next batch's three failures all land inside the window and no fourth failure ever
    // arrives: the record path cannot re-qualify them.
    const auto batchTwo = batchOne + std::chrono::seconds(10);
    backend.RecordPeerRpcFailure(target, batchTwo);
    backend.RecordPeerRpcFailure(target, batchTwo + std::chrono::milliseconds(100));
    backend.RecordPeerRpcFailure(target, batchTwo + std::chrono::milliseconds(200));
    EXPECT_EQ(backend.GetFailedTargets(batchTwo + std::chrono::milliseconds(200), &generations),
              (std::vector<std::string>{ target.ToString() }));
    EXPECT_EQ(generations, (std::vector<uint64_t>{ firstGeneration }));

    // Only keepalive time advances past the window: the read path must hand the already reported
    // entry a fresh generation so the Coordinator can re-arm its probe backoff immediately.
    EXPECT_EQ(backend.GetFailedTargets(batchTwo + std::chrono::milliseconds(2'000), &generations),
              (std::vector<std::string>{ target.ToString() }));
    ASSERT_EQ(generations.size(), 1U);
    EXPECT_GT(generations.front(), firstGeneration);
    const uint64_t secondGeneration = generations.front();

    // The rolled count keeps repeated reads stable at the new generation.
    EXPECT_EQ(backend.GetFailedTargets(batchTwo + std::chrono::milliseconds(2'100), &generations),
              (std::vector<std::string>{ target.ToString() }));
    EXPECT_EQ(generations, (std::vector<uint64_t>{ secondGeneration }));

    // The re-qualified wave rides the next keepalive summary unchanged.
    ASSERT_TRUE(backend.RenewKeepAliveOnce().IsOk());
    EXPECT_EQ(proxy.LastFailedTargets(), (std::vector<std::string>{ target.ToString() }));
    EXPECT_EQ(proxy.LastFailedTargetGenerations(), (std::vector<uint64_t>{ secondGeneration }));
}

TEST(DsCoordinationBackendSessionTest, EvidenceGenerationSurvivesSuccessClearAcrossBatches)
{
    const auto savedNodeTimeout = FLAGS_node_timeout_s;
    FLAGS_node_timeout_s = 3;
    Raii restore([savedNodeTimeout] { FLAGS_node_timeout_s = savedNodeTimeout; });
    DeterministicCoordinatorProxy proxy;
    proxy.SetKeepAliveStatus(Status::OK());
    DsCoordinationBackend backend(&proxy, WATCHER_ADDRESS);
    ASSERT_TRUE(backend.InitKeepAlive("/datasystem/c/cluster", WATCHER_ADDRESS, false, true).IsOk());
    ASSERT_TRUE(proxy.WaitForKeepAliveRevision(1, 1, std::chrono::milliseconds(500)));
    ASSERT_TRUE(backend.ShutdownEventSources().IsOk());

    const HostPort target("127.0.0.1", 12002);
    const auto batchOne = std::chrono::steady_clock::time_point(std::chrono::seconds(100));
    backend.RecordPeerRpcFailure(target, batchOne - std::chrono::milliseconds(1'500));
    backend.RecordPeerRpcFailure(target, batchOne - std::chrono::milliseconds(750));
    backend.RecordPeerRpcFailure(target, batchOne);
    std::vector<uint64_t> generations;
    EXPECT_EQ(backend.GetFailedTargets(batchOne, &generations), (std::vector<std::string>{ target.ToString() }));
    EXPECT_EQ(generations, (std::vector<uint64_t>{ 1 }));

    // The generation-one summary is actually delivered before the success clears the entry.
    ASSERT_TRUE(backend.RenewKeepAliveOnce().IsOk());
    EXPECT_EQ(proxy.LastFailedTargets(), (std::vector<std::string>{ target.ToString() }));
    EXPECT_EQ(proxy.LastFailedTargetGenerations(), (std::vector<uint64_t>{ 1 }));

    // The success erases the entry, but the retracting summary is deliberately never delivered:
    // the Coordinator still holds the generation-one vote when the next batch qualifies.
    backend.RecordPeerRpcSuccess(target);
    EXPECT_TRUE(backend.GetFailedTargets(batchOne + std::chrono::seconds(1)).empty());

    const auto batchTwo = batchOne + std::chrono::seconds(10);
    backend.RecordPeerRpcFailure(target, batchTwo - std::chrono::milliseconds(1'500));
    backend.RecordPeerRpcFailure(target, batchTwo - std::chrono::milliseconds(750));
    backend.RecordPeerRpcFailure(target, batchTwo);
    EXPECT_EQ(backend.GetFailedTargets(batchTwo, &generations), (std::vector<std::string>{ target.ToString() }));
    ASSERT_EQ(generations.size(), 1U);
    // A generation reused from the erased entry would read as a sticky re-assertion; the
    // worker-lifetime source must put the new wave above the old value.
    EXPECT_GT(generations.front(), 1U);

    ASSERT_TRUE(backend.RenewKeepAliveOnce().IsOk());
    EXPECT_EQ(proxy.LastFailedTargetGenerations(), generations);
}

TEST(DsCoordinationBackendSessionTest, WindowMaturedQualificationAssignsFreshGeneration)
{
    const auto savedNodeTimeout = FLAGS_node_timeout_s;
    FLAGS_node_timeout_s = 3;
    Raii restore([savedNodeTimeout] { FLAGS_node_timeout_s = savedNodeTimeout; });
    DeterministicCoordinatorProxy proxy;
    DsCoordinationBackend backend(&proxy, WATCHER_ADDRESS);
    const HostPort target("127.0.0.1", 12002);
    const auto start = std::chrono::steady_clock::time_point(std::chrono::seconds(10));

    // Three failures land inside the qualification window: the record path cannot qualify them.
    backend.RecordPeerRpcFailure(target, start);
    backend.RecordPeerRpcFailure(target, start + std::chrono::milliseconds(100));
    backend.RecordPeerRpcFailure(target, start + std::chrono::milliseconds(200));
    EXPECT_TRUE(backend.GetFailedTargets(start + std::chrono::milliseconds(200)).empty());

    // Only keepalive time advances beyond the window. The read-path qualification must hand out a
    // fresh generation instead of listing the target at generation zero.
    std::vector<uint64_t> generations;
    EXPECT_EQ(backend.GetFailedTargets(start + std::chrono::milliseconds(2'000), &generations),
              (std::vector<std::string>{ target.ToString() }));
    EXPECT_EQ(generations, (std::vector<uint64_t>{ 1 }));

    // The qualified entry stays sticky at that generation on later reads.
    EXPECT_EQ(backend.GetFailedTargets(start + std::chrono::milliseconds(3'000), &generations),
              (std::vector<std::string>{ target.ToString() }));
    EXPECT_EQ(generations, (std::vector<uint64_t>{ 1 }));

    // A later qualified batch still advances beyond it.
    const auto nextBatch = start + std::chrono::seconds(10);
    backend.RecordPeerRpcFailure(target, nextBatch - std::chrono::milliseconds(1'500));
    backend.RecordPeerRpcFailure(target, nextBatch - std::chrono::milliseconds(750));
    backend.RecordPeerRpcFailure(target, nextBatch);
    EXPECT_EQ(backend.GetFailedTargets(nextBatch, &generations), (std::vector<std::string>{ target.ToString() }));
    ASSERT_EQ(generations.size(), 1U);
    EXPECT_GT(generations.front(), 1U);
}

TEST(DsCoordinationBackendSessionTest, SparsePeerRpcFailuresAccumulateAcrossFailureWindow)
{
    const auto savedNodeTimeout = FLAGS_node_timeout_s;
    FLAGS_node_timeout_s = 3;
    Raii restore([savedNodeTimeout] { FLAGS_node_timeout_s = savedNodeTimeout; });
    DeterministicCoordinatorProxy proxy;
    DsCoordinationBackend backend(&proxy, WATCHER_ADDRESS);
    const HostPort target("127.0.0.1", 12002);
    const auto start = std::chrono::steady_clock::time_point(std::chrono::seconds(10));

    backend.RecordPeerRpcFailure(target, start);
    backend.RecordPeerRpcFailure(target, start + std::chrono::milliseconds(2'000));
    EXPECT_TRUE(backend.GetFailedTargets(start + std::chrono::milliseconds(2'000)).empty());

    backend.RecordPeerRpcFailure(target, start + std::chrono::milliseconds(4'000));
    const auto failedTargets = backend.GetFailedTargets(start + std::chrono::milliseconds(4'000));
    ASSERT_EQ(failedTargets.size(), 1U);
    EXPECT_EQ(failedTargets.front(), "127.0.0.1:12002");
    EXPECT_TRUE(backend.ConsumeImmediateReportSignal());
    EXPECT_FALSE(backend.ConsumeImmediateReportSignal());
}

TEST(DsCoordinationBackendSessionTest, LateRpcFailureDroppedWhenTargetLeftTopology)
{
    const auto savedNodeTimeout = FLAGS_node_timeout_s;
    FLAGS_node_timeout_s = 3;
    Raii restore([savedNodeTimeout] { FLAGS_node_timeout_s = savedNodeTimeout; });
    DeterministicCoordinatorProxy proxy;
    DsCoordinationBackend backend(&proxy, WATCHER_ADDRESS);
    const HostPort target("127.0.0.1", 12002);
    const auto start = std::chrono::steady_clock::time_point(std::chrono::seconds(10));

    backend.RecordPeerRpcFailure(target, start, "member-a", [] { return false; });
    EXPECT_FALSE(backend.IsPeerRpcFailureReported(target));
    EXPECT_TRUE(backend.GetFailedTargets(start).empty());
    EXPECT_FALSE(backend.ConsumeImmediateReportSignal());

    backend.RecordPeerRpcFailure(target, start, "member-a", [] { return true; });
    backend.RecordPeerRpcFailure(target, start + std::chrono::milliseconds(2'000), "member-a", [] { return true; });
    EXPECT_TRUE(backend.GetFailedTargets(start + std::chrono::milliseconds(2'000)).empty());
    backend.RecordPeerRpcFailure(target, start + std::chrono::milliseconds(4'000), "member-a", [] { return true; });
    EXPECT_TRUE(backend.IsPeerRpcFailureReported(target));
    EXPECT_EQ(backend.GetFailedTargets(start + std::chrono::milliseconds(4'000)),
              (std::vector<std::string>{ "127.0.0.1:12002" }));
}

TEST(DsCoordinationBackendSessionTest, RemovalCleanupBlocksLateFailureRecordAndLeavesNoResidue)
{
    DeterministicCoordinatorProxy proxy;
    DsCoordinationBackend backend(&proxy, WATCHER_ADDRESS);
    const HostPort target("127.0.0.1", 12002);

    std::promise<void> recorderEntered;
    auto recorderEnteredFuture = recorderEntered.get_future();
    std::promise<void> release;
    auto releaseFuture = release.get_future().share();
    std::atomic<bool> recorderTimedOut{ false };
    // Declare both futures before the release guard: unwinding releases the parked recorder
    // before any future destructor can join it.
    std::future<void> recorder;
    std::future<void> discard;
    std::atomic<bool> released{ false };
    auto releaseRecorder = [&] {
        if (!released.exchange(true)) {
            release.set_value();
        }
    };
    Raii releaseOnExit(releaseRecorder);

    recorder = std::async(std::launch::async, [&] {
        backend.RecordPeerRpcFailure(target, std::chrono::steady_clock::time_point(std::chrono::seconds(10)),
                                     "member-a", [&]() {
                                          // The presence callback runs under the recording lock:
                                          // readiness proves the recorder holds rpcFailedMutex_,
                                          // so a concurrent removal cleanup must block behind it.
                                          recorderEntered.set_value();
                                          recorderTimedOut.store(releaseFuture.wait_for(std::chrono::seconds(5))
                                                                 != std::future_status::ready);
                                          return true;
                                      });
    });
    ASSERT_EQ(recorderEnteredFuture.wait_for(std::chrono::seconds(5)), std::future_status::ready);

    discard = std::async(std::launch::async, [&] { backend.DiscardPeerRpcFailure(target); });
    ASSERT_EQ(discard.wait_for(std::chrono::milliseconds(300)), std::future_status::timeout)
        << "removal cleanup slipped past the paused recorder";

    releaseRecorder();
    ASSERT_EQ(recorder.wait_for(std::chrono::seconds(5)), std::future_status::ready);
    recorder.get();
    ASSERT_EQ(discard.wait_for(std::chrono::seconds(5)), std::future_status::ready);
    EXPECT_FALSE(recorderTimedOut.load());

    EXPECT_FALSE(backend.IsPeerRpcFailureReported(target));
    EXPECT_TRUE(backend.GetFailedTargets(std::chrono::steady_clock::now()).empty());
}

TEST(DsCoordinationBackendSessionTest, MemberIdentityBindsEvidenceToInitiatedIncarnation)
{
    const auto savedNodeTimeout = FLAGS_node_timeout_s;
    FLAGS_node_timeout_s = 3;
    Raii restore([savedNodeTimeout] { FLAGS_node_timeout_s = savedNodeTimeout; });
    DeterministicCoordinatorProxy proxy;
    DsCoordinationBackend backend(&proxy, WATCHER_ADDRESS);
    const HostPort target("127.0.0.1", 12002);
    const auto start = std::chrono::steady_clock::time_point(std::chrono::seconds(10));

    // Barrier 1: a failure whose initiated member id was already replaced must not build evidence,
    // even while the address is still part of the topology.
    backend.RecordPeerRpcFailure(target, start, "member-old", [] { return false; });
    EXPECT_TRUE(backend.GetFailedTargets(start).empty());
    EXPECT_FALSE(backend.ConsumeImmediateReportSignal());

    // The departing member qualifies its own evidence first.
    backend.RecordPeerRpcFailure(target, start, "member-old", [] { return true; });
    backend.RecordPeerRpcFailure(target, start + std::chrono::milliseconds(2'000), "member-old",
                                 [] { return true; });
    backend.RecordPeerRpcFailure(target, start + std::chrono::milliseconds(4'000), "member-old",
                                 [] { return true; });
    EXPECT_EQ(backend.GetFailedTargets(start + std::chrono::milliseconds(4'000)),
              (std::vector<std::string>{ "127.0.0.1:12002" }));

    // A failure bound to the replacement resets the lineage: fresh counters, no sticky report.
    backend.RecordPeerRpcFailure(target, start + std::chrono::milliseconds(4'100), "member-new",
                                 [] { return true; });
    EXPECT_TRUE(backend.GetFailedTargets(start + std::chrono::milliseconds(4'100)).empty());
    backend.RecordPeerRpcFailure(target, start + std::chrono::milliseconds(5'600), "member-new",
                                 [] { return true; });
    backend.RecordPeerRpcFailure(target, start + std::chrono::milliseconds(5'700), "member-new",
                                 [] { return true; });
    EXPECT_EQ(backend.GetFailedTargets(start + std::chrono::milliseconds(5'700)),
              (std::vector<std::string>{ "127.0.0.1:12002" }));

    // Barrier 2: a resurrected success bound to the departed member must not clear the
    // replacement's evidence.
    backend.RecordPeerRpcSuccess(target, "member-old");
    EXPECT_EQ(backend.GetFailedTargets(start + std::chrono::milliseconds(5'800)),
              (std::vector<std::string>{ "127.0.0.1:12002" }));

    // Barrier 3: the publication cleanup scoped to the departed member must not wipe the
    // replacement's evidence, while the replacement's own scope still clears it.
    backend.DiscardPeerRpcFailure(target, "member-old");
    EXPECT_EQ(backend.GetFailedTargets(start + std::chrono::milliseconds(5'900)),
              (std::vector<std::string>{ "127.0.0.1:12002" }));
    backend.DiscardPeerRpcFailure(target, "member-new");
    EXPECT_TRUE(backend.GetFailedTargets(start + std::chrono::milliseconds(6'000)).empty());
}

TEST(DsCoordinationBackendSessionTest, ContinuousPeerRpcFailuresReportAcrossFailureWindow)
{
    const auto savedNodeTimeout = FLAGS_node_timeout_s;
    FLAGS_node_timeout_s = 3;
    Raii restore([savedNodeTimeout] { FLAGS_node_timeout_s = savedNodeTimeout; });
    DeterministicCoordinatorProxy proxy;
    DsCoordinationBackend backend(&proxy, WATCHER_ADDRESS);
    const HostPort target("127.0.0.1", 12002);
    const auto start = std::chrono::steady_clock::time_point(std::chrono::seconds(10));

    backend.RecordPeerRpcFailure(target, start);
    backend.RecordPeerRpcFailure(target, start + std::chrono::milliseconds(700));
    backend.RecordPeerRpcFailure(target, start + std::chrono::milliseconds(1'400));
    backend.RecordPeerRpcFailure(target, start + std::chrono::milliseconds(1'600));

    EXPECT_EQ(backend.GetFailedTargets(start + std::chrono::milliseconds(1'600)),
              (std::vector<std::string>{ "127.0.0.1:12002" }));
    EXPECT_TRUE(backend.ConsumeImmediateReportSignal());
}

TEST(DsCoordinationBackendSessionTest, FailureSummaryWakeCannotBeLostAtKeepAliveWaitBoundary)
{
    constexpr char injectPoint[] = "CoordinationBackend.KeepAlive.afterWakePredicate";
    const auto savedNodeTimeout = FLAGS_node_timeout_s;
    FLAGS_node_timeout_s = 3;
    Raii restore([savedNodeTimeout] { FLAGS_node_timeout_s = savedNodeTimeout; });
    ASSERT_TRUE(inject::Set(injectPoint, "pause").IsOk());
    Raii clearInject([&] { (void)inject::Clear(injectPoint); });
    DeterministicCoordinatorProxy proxy;
    proxy.SetKeepAliveStatus(Status::OK());
    DsCoordinationBackend backend(&proxy, WATCHER_ADDRESS);
    ASSERT_TRUE(backend.InitKeepAlive("/datasystem/c/cluster", WATCHER_ADDRESS, false, true).IsOk());
    ASSERT_TRUE(proxy.WaitForKeepAliveRevision(1, 1, std::chrono::milliseconds(200)));
    for (size_t retry = 0; retry < 200 && inject::GetExecuteCount(injectPoint) == 0; ++retry) {
        std::this_thread::sleep_for(std::chrono::milliseconds(1));
    }
    ASSERT_GT(inject::GetExecuteCount(injectPoint), 0);
    const auto callsBeforeReport = proxy.KeepAliveCalls();

    const HostPort target("127.0.0.1", 12002);
    const auto qualifiedAt = std::chrono::steady_clock::now();
    const auto start = qualifiedAt - std::chrono::milliseconds(1'500);
    backend.RecordPeerRpcFailure(target, start);
    backend.RecordPeerRpcFailure(target, start + std::chrono::milliseconds(750));
    auto report = std::async(std::launch::async, [&] { backend.RecordPeerRpcFailure(target, qualifiedAt); });
    ASSERT_TRUE(inject::Clear(injectPoint).IsOk());
    report.get();

    EXPECT_TRUE(proxy.WaitForKeepAliveRevision(1, callsBeforeReport + 1, std::chrono::milliseconds(300)));
    EXPECT_EQ(proxy.LastFailedTargets(), (std::vector<std::string>{ target.ToString() }));
    EXPECT_TRUE(backend.ShutdownEventSources().IsOk());
}

TEST(DsCoordinationBackendSessionTest, CoordinatorKeepAliveLeaseTtlUsesNodeTimeoutBudget)
{
    const auto savedNodeTimeout = FLAGS_node_timeout_s;
    const auto savedNodeDeadTimeout = FLAGS_node_dead_timeout_s;
    FLAGS_node_timeout_s = 3;
    FLAGS_node_dead_timeout_s = 30;
    Raii restore([savedNodeTimeout, savedNodeDeadTimeout] {
        FLAGS_node_timeout_s = savedNodeTimeout;
        FLAGS_node_dead_timeout_s = savedNodeDeadTimeout;
    });
    DeterministicCoordinatorProxy proxy;
    AddSuccessfulBatch(proxy, COORDINATOR_A);
    proxy.SetKeepAliveStatus(Status::OK());
    DsCoordinationBackend backend(&proxy, WATCHER_ADDRESS);

    ASSERT_TRUE(backend.InitKeepAlive("/datasystem/c/cluster", WATCHER_ADDRESS, false, true).IsOk());

    EXPECT_EQ(proxy.LastPutTtlMs(), 3'000);
}

TEST(DsCoordinationBackendSessionTest, MembershipWritesCarryObservedCoordinatorFence)
{
    DeterministicCoordinatorProxy proxy;
    AddSuccessfulBatch(proxy, COORDINATOR_A);
    proxy.SetKeepAliveStatus(Status::OK());
    DsCoordinationBackend backend(&proxy, WATCHER_ADDRESS);
    ASSERT_TRUE(backend.WatchEvents(TwoWatchPlan()).IsOk());

    ASSERT_TRUE(backend.InitKeepAlive("/datasystem/c/cluster", WATCHER_ADDRESS, false, true).IsOk());
    EXPECT_EQ(proxy.LastExpectedCoordinatorId(), COORDINATOR_A);
    EXPECT_EQ(proxy.LastExpectedModRevision(), COORDINATOR_NO_MOD_REVISION_CHECK);
    ASSERT_TRUE(backend.UpdateNodeState(MemberLifecycleState::READY).IsOk());
    EXPECT_EQ(proxy.LastExpectedCoordinatorId(), COORDINATOR_A);
    EXPECT_EQ(proxy.LastExpectedModRevision(), 1);
    ASSERT_TRUE(backend.UpdateNodeState(MemberLifecycleState::EXITING).IsOk());
    EXPECT_EQ(proxy.LastExpectedModRevision(), 2);
}

TEST(DsCoordinationBackendSessionTest, FailedExitRequestRemainsTerminalForMembershipPayload)
{
    DeterministicCoordinatorProxy proxy;
    proxy.SetKeepAliveStatus(Status::OK());
    DsCoordinationBackend backend(&proxy, WATCHER_ADDRESS);
    ASSERT_TRUE(backend.InitKeepAlive("/datasystem/c/cluster", WATCHER_ADDRESS, false, true).IsOk());
    ASSERT_TRUE(backend.UpdateNodeState(MemberLifecycleState::READY).IsOk());

    proxy.SetPutStatus(Status(K_RPC_UNAVAILABLE, "injected exit failure"));
    EXPECT_TRUE(backend.UpdateNodeState(MemberLifecycleState::EXITING).IsError());
    proxy.SetPutStatus(Status::OK());
    EXPECT_TRUE(backend.UpdateNodeState(MemberLifecycleState::READY).IsOk());

    DsCoordinationBackend::MembershipRenewalPayload payload;
    ASSERT_TRUE(backend.GetMembershipRenewalPayload(payload).IsOk());
    MembershipValue value;
    ASSERT_TRUE(MembershipValueCodec::Decode(payload.encodedValue, value).IsOk());
    EXPECT_EQ(value.lifecycleState, MemberLifecycleState::EXITING);
    EXPECT_TRUE(backend.ShutdownEventSources().IsOk());
}

TEST(DsCoordinationBackendSessionTest, ExitingPublicationUsesCallerTimeoutBudget)
{
    DeterministicCoordinatorProxy proxy;
    proxy.SetKeepAliveStatus(Status::OK());
    DsCoordinationBackend backend(&proxy, WATCHER_ADDRESS);
    ASSERT_TRUE(backend.InitKeepAlive("/datasystem/c/cluster", WATCHER_ADDRESS, false, true).IsOk());

    ASSERT_TRUE(backend.UpdateNodeStateWithTimeout(MemberLifecycleState::EXITING, 17).IsOk());
    EXPECT_GT(proxy.LastPutTimeoutMs(), 0);
    EXPECT_LE(proxy.LastPutTimeoutMs(), 17);
    EXPECT_TRUE(backend.ShutdownEventSources().IsOk());
}

TEST(DsCoordinationBackendSessionTest, DiagnosticReadIsBoundedDuringOwnerTransition)
{
    constexpr char injectPoint[] = "CoordinationBackend.MembershipMutation.afterDiagnosticWriteBegin";
    constexpr int32_t ownerTimeoutMs = 2'000;
    constexpr int32_t diagnosticTimeoutMs = 50;
    constexpr auto injectWaitTimeout = std::chrono::milliseconds(500);
    constexpr auto diagnosticCompletionTimeout = std::chrono::milliseconds(500);
    DeterministicCoordinatorProxy proxy;
    proxy.SetKeepAliveStatus(Status::OK());
    DsCoordinationBackend backend(&proxy, WATCHER_ADDRESS);
    ASSERT_TRUE(backend.InitKeepAlive("/datasystem/c/cluster", WATCHER_ADDRESS, false, true).IsOk());
    ASSERT_TRUE(backend.ShutdownEventSources().IsOk());
    ASSERT_TRUE(inject::Set(injectPoint, "pause").IsOk());
    std::future<Status> owner;
    Raii clearInject([&] { (void)inject::Clear(injectPoint); });
    owner = std::async(std::launch::async, [&] {
        return backend.UpdateNodeStateWithTimeout(MemberLifecycleState::READY, ownerTimeoutMs);
    });
    const auto injectDeadline = std::chrono::steady_clock::now() + injectWaitTimeout;
    while (inject::GetExecuteCount(injectPoint) == 0 && std::chrono::steady_clock::now() < injectDeadline) {
        std::this_thread::yield();
    }
    if (inject::GetExecuteCount(injectPoint) == 0) {
        ASSERT_TRUE(inject::Clear(injectPoint).IsOk());
    }
    ASSERT_GT(inject::GetExecuteCount(injectPoint), 0);

    const auto startedAt = std::chrono::steady_clock::now();
    const auto status = backend.UpdateNodeStateWithTimeout(MemberLifecycleState::EXITING, diagnosticTimeoutMs);
    const auto elapsed = std::chrono::steady_clock::now() - startedAt;
    EXPECT_EQ(status.GetCode(), K_RPC_DEADLINE_EXCEEDED);
    EXPECT_NE(status.GetMsg().find("owner=changing"), std::string::npos);
    EXPECT_LT(elapsed, diagnosticCompletionTimeout);

    ASSERT_TRUE(inject::Clear(injectPoint).IsOk());
    EXPECT_TRUE(owner.get().IsOk());
}

TEST(DsCoordinationBackendSessionTest, DiagnosticReadRetriesChangedSequence)
{
    constexpr char ownerInject[] = "CoordinationBackend.MembershipMutation.afterDiagnosticAcquired";
    constexpr char readerInject[] = "CoordinationBackend.MembershipMutation.beforeDiagnosticSequenceValidation";
    constexpr int32_t ownerTimeoutMs = 2'000;
    constexpr int32_t diagnosticTimeoutMs = 50;
    constexpr auto injectWaitTimeout = std::chrono::milliseconds(500);
    DeterministicCoordinatorProxy proxy;
    proxy.SetKeepAliveStatus(Status::OK());
    DsCoordinationBackend backend(&proxy, WATCHER_ADDRESS);
    ASSERT_TRUE(backend.InitKeepAlive("/datasystem/c/cluster", WATCHER_ADDRESS, false, true).IsOk());
    ASSERT_TRUE(backend.ShutdownEventSources().IsOk());
    ASSERT_TRUE(inject::Set(ownerInject, "pause").IsOk());
    ASSERT_TRUE(inject::Set(readerInject, "pause").IsOk());
    std::future<Status> owner;
    std::future<Status> reader;
    Raii clearOwnerInject([&] { (void)inject::Clear(ownerInject); });
    Raii clearReaderInject([&] { (void)inject::Clear(readerInject); });
    owner = std::async(std::launch::async, [&] {
        return backend.UpdateNodeStateWithTimeout(MemberLifecycleState::READY, ownerTimeoutMs);
    });
    const auto ownerDeadline = std::chrono::steady_clock::now() + injectWaitTimeout;
    while (inject::GetExecuteCount(ownerInject) == 0 && std::chrono::steady_clock::now() < ownerDeadline) {
        std::this_thread::yield();
    }
    ASSERT_GT(inject::GetExecuteCount(ownerInject), 0);
    reader = std::async(std::launch::async, [&] {
        return backend.UpdateNodeStateWithTimeout(MemberLifecycleState::EXITING, diagnosticTimeoutMs);
    });
    const auto readerDeadline = std::chrono::steady_clock::now() + injectWaitTimeout;
    while (inject::GetExecuteCount(readerInject) == 0 && std::chrono::steady_clock::now() < readerDeadline) {
        std::this_thread::yield();
    }
    ASSERT_GT(inject::GetExecuteCount(readerInject), 0);
    ASSERT_TRUE(inject::Clear(ownerInject).IsOk());
    EXPECT_TRUE(owner.get().IsOk());
    ASSERT_TRUE(inject::Clear(readerInject).IsOk());
    ASSERT_EQ(reader.wait_for(injectWaitTimeout), std::future_status::ready);
    const auto status = reader.get();
    EXPECT_EQ(status.GetCode(), K_RPC_DEADLINE_EXCEEDED);
    EXPECT_NE(status.GetMsg().find("owner=unknown"), std::string::npos);
}

TEST(DsCoordinationBackendSessionTest, RemainingTimeoutRoundsPositiveSubMillisecondBudgetUp)
{
    const auto now = std::chrono::steady_clock::time_point(std::chrono::seconds(10));

    EXPECT_EQ(coordination_backend_detail::RemainingTimeoutMs(now + std::chrono::nanoseconds(1), now), 1);
    EXPECT_EQ(coordination_backend_detail::RemainingTimeoutMs(now + std::chrono::microseconds(999), now), 1);
    EXPECT_EQ(coordination_backend_detail::RemainingTimeoutMs(now + std::chrono::milliseconds(1), now), 1);
    EXPECT_EQ(coordination_backend_detail::RemainingTimeoutMs(now, now), 0);
    EXPECT_EQ(coordination_backend_detail::RemainingTimeoutMs(now - std::chrono::nanoseconds(1), now), 0);
}

TEST(DsCoordinationBackendSessionTest, StaleMembershipIncarnationCannotOverwriteReplacement)
{
    DeterministicCoordinatorProxy proxy;
    proxy.SetKeepAliveStatus(Status::OK());
    DsCoordinationBackend backend(&proxy, WATCHER_ADDRESS);
    ASSERT_TRUE(backend.InitKeepAlive("/datasystem/c/cluster", WATCHER_ADDRESS, false, true).IsOk());
    ASSERT_TRUE(backend.UpdateNodeState(MemberLifecycleState::READY).IsOk());
    ASSERT_TRUE(backend.ShutdownEventSources().IsOk());

    proxy.ReplaceMembershipIncarnation();
    EXPECT_EQ(backend.UpdateNodeState(MemberLifecycleState::EXITING).GetCode(), K_TRY_AGAIN);
    EXPECT_EQ(proxy.LastExpectedModRevision(), 2);
}

TEST(DsCoordinationBackendSessionTest, StaleMembershipIncarnationCannotDeleteReplacement)
{
    DeterministicCoordinatorProxy proxy;
    proxy.SetKeepAliveStatus(Status::OK());
    DsCoordinationBackend backend(&proxy, WATCHER_ADDRESS);
    ASSERT_TRUE(backend.InitKeepAlive("/datasystem/c/cluster", WATCHER_ADDRESS, false, true).IsOk());
    ASSERT_TRUE(backend.UpdateNodeState(MemberLifecycleState::READY).IsOk());

    proxy.ReplaceMembershipIncarnation();
    EXPECT_EQ(backend.Delete("/datasystem/c/cluster", WATCHER_ADDRESS).GetCode(), K_TRY_AGAIN);
    EXPECT_EQ(proxy.LastDeleteModRevision(), 2);
}

TEST(DsCoordinationBackendSessionTest, MembershipDeleteKeepsCoordinatorAndRevisionPaired)
{
    DeterministicCoordinatorProxy proxy;
    proxy.SetKeepAliveStatus(Status::OK());
    DsCoordinationBackend backend(&proxy, WATCHER_ADDRESS);
    ASSERT_TRUE(backend.InitKeepAlive("/datasystem/c/cluster", WATCHER_ADDRESS, false, true).IsOk());
    ASSERT_TRUE(backend.ShutdownEventSources().IsOk());

    proxy.SetPutCoordinatorId(COORDINATOR_B);
    proxy.SetMembershipRevision(1);
    EXPECT_EQ(backend.Delete("/datasystem/c/cluster", WATCHER_ADDRESS).GetCode(), K_TRY_AGAIN);
    EXPECT_EQ(proxy.LastDeleteCoordinatorId(), COORDINATOR_A);
    EXPECT_EQ(proxy.LastDeleteModRevision(), 1);
}

TEST(DsCoordinationBackendSessionTest, RecreationRejectsRevisionCollisionFromAnotherProcess)
{
    DeterministicCoordinatorProxy proxy;
    proxy.SetKeepAliveStatus(Status::OK());
    DsCoordinationBackend backend(&proxy, WATCHER_ADDRESS);
    ASSERT_TRUE(backend.InitKeepAlive("/datasystem/c/cluster", WATCHER_ADDRESS, false, true).IsOk());
    ASSERT_TRUE(backend.ShutdownEventSources().IsOk());
    MembershipValue replacement;
    ASSERT_TRUE(ReadRenewalValue(backend, replacement).IsOk());
    ++replacement.timestamp;
    std::string encoded;
    ASSERT_TRUE(MembershipValueCodec::Encode(replacement, encoded).IsOk());
    proxy.SetPutCoordinatorId(COORDINATOR_B);
    proxy.SetMembershipRevision(1);
    proxy.SetRangeEntries({ { "membership", encoded, 1, 1 } });
    const auto putCalls = proxy.PutCalls();

    EXPECT_EQ(backend.CreateKeepAliveKeyWithRetry().GetCode(), K_TRY_AGAIN);
    EXPECT_EQ(proxy.PutCalls(), putCalls);
}

TEST(DsCoordinationBackendSessionTest, RecreationAdoptsNewLifetimeStateForSameProcess)
{
    DeterministicCoordinatorProxy proxy;
    proxy.SetKeepAliveStatus(Status::OK());
    DsCoordinationBackend backend(&proxy, WATCHER_ADDRESS);
    ASSERT_TRUE(backend.InitKeepAlive("/datasystem/c/cluster", WATCHER_ADDRESS, true, true).IsOk());
    ASSERT_TRUE(backend.ShutdownEventSources().IsOk());
    MembershipValue replacement;
    ASSERT_TRUE(ReadRenewalValue(backend, replacement).IsOk());
    replacement.lifecycleState = MemberLifecycleState::READY;
    std::string encoded;
    ASSERT_TRUE(MembershipValueCodec::Encode(replacement, encoded).IsOk());
    proxy.SetPutCoordinatorId(COORDINATOR_B);
    proxy.SetMembershipRevision(1);
    proxy.SetRangeEntries({ { "membership", encoded, 1, 1 } });

    ASSERT_TRUE(backend.CreateKeepAliveKeyWithRetry().IsOk());
    MembershipValue renewal;
    ASSERT_TRUE(ReadRenewalValue(backend, renewal).IsOk());
    EXPECT_EQ(renewal.lifecycleState, MemberLifecycleState::READY);
}

TEST(DsCoordinationBackendSessionTest, StartupRollbackDeletesOnlyPublishedMembership)
{
    DeterministicCoordinatorProxy proxy;
    proxy.SetKeepAliveStatus(Status::OK());
    DsCoordinationBackend unpublished(&proxy, WATCHER_ADDRESS);
    EXPECT_FALSE(unpublished.IsFirstKeepAliveSent());

    DsCoordinationBackend published(&proxy, WATCHER_ADDRESS);
    ASSERT_TRUE(published.InitKeepAlive("/datasystem/c/cluster", WATCHER_ADDRESS, false, true).IsOk());
    ASSERT_TRUE(published.ShutdownEventSources().IsOk());
    ASSERT_TRUE(published.IsFirstKeepAliveSent());
    EXPECT_TRUE(published.Delete("/datasystem/c/cluster", WATCHER_ADDRESS).IsOk());
    EXPECT_EQ(proxy.LastDeleteModRevision(), 1);
    EXPECT_TRUE(proxy.MembershipDeleteUsed());
}

TEST(DsCoordinationBackendSessionTest, RecoveringLeaderInitialLeaseUsesReconcileHandlerBeforeStartingRenewal)
{
    DeterministicCoordinatorProxy proxy;
    proxy.SetPutStatus(Status(K_NOT_READY, "leader recovering"));
    proxy.SetKeepAliveStatus(Status::OK());
    DsCoordinationBackend backend(&proxy, WATCHER_ADDRESS);
    int reconciled = 0;
    backend.SetMembershipReconcileHandler([&backend, &proxy, &reconciled](bool waitForCompletion) {
        EXPECT_TRUE(waitForCompletion);
        ++reconciled;
        proxy.SetMembershipRevision(17);
        RETURN_IF_NOT_OK(backend.OnMembershipEnsured(COORDINATOR_A, 17));
        return Status::OK();
    });

    ASSERT_TRUE(backend.InitKeepAlive("/datasystem/c/cluster", WATCHER_ADDRESS, false, true).IsOk());
    EXPECT_EQ(reconciled, 1);
    EXPECT_TRUE(backend.IsFirstKeepAliveSent());
    proxy.SetPutStatus(Status::OK());
    ASSERT_TRUE(backend.UpdateNodeState(MemberLifecycleState::READY).IsOk());
    EXPECT_EQ(proxy.LastExpectedModRevision(), 17);
    EXPECT_TRUE(backend.ShutdownEventSources().IsOk());
}

TEST(DsCoordinationBackendSessionTest, ReadyPublicationRenewsMembershipAfterKeepAliveRpcFailure)
{
    DeterministicCoordinatorProxy proxy;
    proxy.SetKeepAliveStatus(Status(K_RPC_UNAVAILABLE, "injected renewal failure"));
    DsCoordinationBackend backend(&proxy, WATCHER_ADDRESS);
    ASSERT_TRUE(backend.InitKeepAlive("/datasystem/c/cluster", WATCHER_ADDRESS, false, true).IsOk());
    for (int retry = 0; retry < 100 && !backend.IsKeepAliveTimeout(); ++retry) {
        std::this_thread::sleep_for(std::chrono::milliseconds(10));
    }
    ASSERT_TRUE(backend.IsKeepAliveTimeout());
    ASSERT_TRUE(backend.ShutdownEventSources().IsOk());
    ASSERT_TRUE(backend.IsFirstKeepAliveSent());
    const auto putCalls = proxy.PutCalls();

    ASSERT_TRUE(backend.UpdateNodeState(MemberLifecycleState::READY).IsOk());
    EXPECT_EQ(proxy.PutCalls(), putCalls + 1);
    EXPECT_EQ(proxy.LastExpectedCoordinatorId(), COORDINATOR_A);
    EXPECT_EQ(proxy.LastExpectedModRevision(), 1);
    EXPECT_GT(proxy.LastPutTtlMs(), 0);
    EXPECT_FALSE(backend.IsKeepAliveTimeout());
    MembershipValue value;
    ASSERT_TRUE(MembershipValueCodec::Decode(proxy.LastPutValue(), value).IsOk());
    EXPECT_EQ(value.lifecycleState, MemberLifecycleState::READY);
}

TEST(DsCoordinationBackendSessionTest, ReadyPublicationAfterRenewalFailureRejectsMissingOrReplacedMembership)
{
    for (const int64_t revision : { 0, 17, 1 }) {
        DeterministicCoordinatorProxy proxy;
        proxy.SetKeepAliveStatus(Status(K_RPC_UNAVAILABLE, "injected renewal failure"));
        DsCoordinationBackend backend(&proxy, WATCHER_ADDRESS);
        ASSERT_TRUE(backend.InitKeepAlive("/datasystem/c/cluster", WATCHER_ADDRESS, false, true).IsOk());
        for (int retry = 0; retry < 100 && !backend.IsKeepAliveTimeout(); ++retry) {
            std::this_thread::sleep_for(std::chrono::milliseconds(10));
        }
        ASSERT_TRUE(backend.IsKeepAliveTimeout());
        ASSERT_TRUE(backend.ShutdownEventSources().IsOk());
        proxy.SetMembershipRevision(revision);
        if (revision == 1) {
            proxy.SetPutCoordinatorId(COORDINATOR_B);
        }
        const auto valueBefore = proxy.LastPutValue();

        EXPECT_EQ(backend.UpdateNodeState(MemberLifecycleState::READY).GetCode(), K_TRY_AGAIN);
        EXPECT_EQ(proxy.LastExpectedCoordinatorId(), COORDINATOR_A);
        EXPECT_EQ(proxy.LastExpectedModRevision(), 1);
        EXPECT_EQ(proxy.LastPutValue(), valueBefore);
        EXPECT_TRUE(backend.IsKeepAliveTimeout());
    }
}

TEST(DsCoordinationBackendSessionTest, ReadyPublicationRequiresEstablishedMembership)
{
    DeterministicCoordinatorProxy proxy;
    DsCoordinationBackend backend(&proxy, WATCHER_ADDRESS);

    EXPECT_EQ(backend.UpdateNodeState(MemberLifecycleState::READY).GetCode(), K_NOT_READY);
    EXPECT_EQ(proxy.PutCalls(), 0U);
}

TEST(DsCoordinationBackendSessionTest, FailedReadyPublicationDoesNotClearRenewalFailure)
{
    DeterministicCoordinatorProxy proxy;
    proxy.SetKeepAliveStatus(Status(K_RPC_UNAVAILABLE, "injected renewal failure"));
    DsCoordinationBackend backend(&proxy, WATCHER_ADDRESS);
    ASSERT_TRUE(backend.InitKeepAlive("/datasystem/c/cluster", WATCHER_ADDRESS, false, true).IsOk());
    for (int retry = 0; retry < 100 && !backend.IsKeepAliveTimeout(); ++retry) {
        std::this_thread::sleep_for(std::chrono::milliseconds(10));
    }
    ASSERT_TRUE(backend.IsKeepAliveTimeout());
    ASSERT_TRUE(backend.ShutdownEventSources().IsOk());
    const auto valueBefore = proxy.LastPutValue();
    for (auto code : { K_RPC_DEADLINE_EXCEEDED, K_DATA_INCONSISTENCY, K_DUPLICATED, K_NOT_FOUND }) {
        proxy.SetPutStatus(Status(code, "injected publication failure"));
        const auto calls = proxy.PutCalls();
        EXPECT_EQ(backend.UpdateNodeState(MemberLifecycleState::READY).GetCode(), code);
        EXPECT_EQ(proxy.PutCalls(), calls + 1);
    }
    EXPECT_EQ(proxy.LastPutValue(), valueBefore);
    EXPECT_TRUE(backend.IsKeepAliveTimeout());
}

TEST(DsCoordinationBackendSessionTest, EnsuredMembershipClearsEarlierRenewalFailure)
{
    DeterministicCoordinatorProxy proxy;
    proxy.SetKeepAliveStatus(Status(K_RPC_UNAVAILABLE, "injected renewal failure"));
    DsCoordinationBackend backend(&proxy, WATCHER_ADDRESS);
    ASSERT_TRUE(backend.InitKeepAlive("/datasystem/c/cluster", WATCHER_ADDRESS, false, true).IsOk());
    for (int retry = 0; retry < 100 && !backend.IsKeepAliveTimeout(); ++retry) {
        std::this_thread::sleep_for(std::chrono::milliseconds(10));
    }
    ASSERT_TRUE(backend.IsKeepAliveTimeout());

    proxy.SetKeepAliveStatus(Status::OK());
    proxy.SetMembershipRevision(17);
    ASSERT_TRUE(backend.OnMembershipEnsured(COORDINATOR_A, 17).IsOk());
    ASSERT_TRUE(backend.UpdateNodeState(MemberLifecycleState::READY).IsOk());
    EXPECT_EQ(proxy.LastExpectedModRevision(), 17);
    EXPECT_TRUE(backend.ShutdownEventSources().IsOk());
}

TEST(DsCoordinationBackendSessionTest, SupersededEnsureDoesNotClearNewerRenewalFailure)
{
    DeterministicCoordinatorProxy proxy;
    proxy.SetKeepAliveStatus(Status(K_RPC_UNAVAILABLE, "injected renewal failure"));
    DsCoordinationBackend backend(&proxy, WATCHER_ADDRESS);
    ASSERT_TRUE(backend.InitKeepAlive("/datasystem/c/cluster", WATCHER_ADDRESS, false, true).IsOk());
    proxy.SetMembershipRevision(17);
    const auto callsBeforeInstall = proxy.KeepAliveCalls();
    ASSERT_TRUE(backend.OnMembershipEnsured(COORDINATOR_A, 17).IsOk());
    ASSERT_TRUE(proxy.WaitForKeepAliveRevision(17, callsBeforeInstall + 1, std::chrono::seconds(2)));
    for (size_t retry = 0; retry < 100 && !backend.IsKeepAliveTimeout(); ++retry) {
        std::this_thread::sleep_for(std::chrono::milliseconds(10));
    }
    ASSERT_TRUE(backend.IsKeepAliveTimeout());
    ASSERT_TRUE(backend.ShutdownEventSources().IsOk());

    ASSERT_TRUE(backend.OnMembershipEnsured(COORDINATOR_A, 2).IsOk());
    EXPECT_TRUE(backend.IsKeepAliveTimeout());
}

TEST(DsCoordinationBackendSessionTest, EnsuredMembershipWakesRenewalBeforeLeaseExpires)
{
    DeterministicCoordinatorProxy proxy;
    proxy.SetKeepAliveStatus(Status::OK());
    DsCoordinationBackend backend(&proxy, WATCHER_ADDRESS);
    ASSERT_TRUE(backend.InitKeepAlive("/datasystem/c/cluster", WATCHER_ADDRESS, false, true).IsOk());
    ASSERT_TRUE(proxy.WaitForKeepAliveRevision(1, 1, std::chrono::milliseconds(200)));
    const size_t callsBeforeEnsure = proxy.KeepAliveCalls();

    proxy.SetMembershipRevision(17);
    ASSERT_TRUE(backend.OnMembershipEnsured(COORDINATOR_A, 17).IsOk());

    EXPECT_TRUE(proxy.WaitForKeepAliveRevision(17, callsBeforeEnsure + 1, std::chrono::milliseconds(200)));
    EXPECT_TRUE(backend.ShutdownEventSources().IsOk());
}

TEST(DsCoordinationBackendSessionTest, StaleEnsuredRevisionCannotRollbackNewerMembershipMutation)
{
    DeterministicCoordinatorProxy proxy;
    proxy.SetKeepAliveStatus(Status::OK());
    DsCoordinationBackend backend(&proxy, WATCHER_ADDRESS);
    ASSERT_TRUE(backend.InitKeepAlive("/datasystem/c/cluster", WATCHER_ADDRESS, false, true).IsOk());

    proxy.SetMembershipRevision(17);
    ASSERT_TRUE(backend.OnMembershipEnsured(COORDINATOR_A, 17).IsOk());
    ASSERT_TRUE(backend.UpdateNodeState(MemberLifecycleState::READY).IsOk());
    EXPECT_EQ(proxy.LastExpectedModRevision(), 17);

    // A delayed Ensure response must not replace the revision produced by the newer state mutation.
    ASSERT_TRUE(backend.OnMembershipEnsured(COORDINATOR_A, 17).IsOk());
    ASSERT_TRUE(backend.UpdateNodeState(MemberLifecycleState::READY).IsOk());
    EXPECT_EQ(proxy.LastExpectedModRevision(), 18);
    EXPECT_TRUE(backend.ShutdownEventSources().IsOk());
}

TEST(DsCoordinationBackendSessionTest, NewCoordinatorLifetimeAcceptsLowerEnsuredRevision)
{
    DeterministicCoordinatorProxy proxy;
    proxy.SetKeepAliveStatus(Status::OK());
    DsCoordinationBackend backend(&proxy, WATCHER_ADDRESS);
    ASSERT_TRUE(backend.InitKeepAlive("/datasystem/c/cluster", WATCHER_ADDRESS, false, true).IsOk());
    // This test exercises revision installation synchronously; quiesce the independent renewal loop so it cannot
    // legitimately recreate membership between the installation and the assertion below.
    ASSERT_TRUE(backend.ShutdownEventSources().IsOk());

    proxy.SetMembershipRevision(17);
    ASSERT_TRUE(backend.OnMembershipEnsured(COORDINATOR_A, 17).IsOk());
    ASSERT_TRUE(backend.UpdateNodeState(MemberLifecycleState::READY).IsOk());
    EXPECT_EQ(proxy.LastExpectedModRevision(), 17);

    proxy.SetPutCoordinatorId(COORDINATOR_B);
    proxy.SetMembershipRevision(2);
    ASSERT_TRUE(backend.OnMembershipEnsured(COORDINATOR_B, 2).IsOk());
    ASSERT_TRUE(backend.UpdateNodeState(MemberLifecycleState::READY).IsOk());
    EXPECT_EQ(proxy.LastExpectedModRevision(), 2);
}

TEST(DsCoordinationBackendSessionTest, RenewalPayloadDoesNotExposePhysicalMembershipKey)
{
    DeterministicCoordinatorProxy proxy;
    DsCoordinationBackend backend(&proxy, WATCHER_ADDRESS);
    ASSERT_TRUE(backend.InitKeepAlive("/datasystem/c/cluster", WATCHER_ADDRESS, false, true).IsOk());

    DsCoordinationBackend::MembershipRenewalPayload payload;
    ASSERT_TRUE(backend.GetMembershipRenewalPayload(payload).IsOk());
    EXPECT_EQ(payload.reporterAddress, WATCHER_ADDRESS);
    EXPECT_GT(payload.ttlMs, 0);
    EXPECT_FALSE(payload.encodedValue.empty());
    EXPECT_EQ(payload.reporterAddress.find("/datasystem/"), std::string::npos);
    EXPECT_TRUE(backend.ShutdownEventSources().IsOk());
}

TEST(DsCoordinationBackendSessionTest, LocalReconciliationReadyUpdatesRenewalPayload)
{
    DeterministicCoordinatorProxy proxy;
    proxy.SetKeepAliveStatus(Status::OK());
    DsCoordinationBackend backend(&proxy, WATCHER_ADDRESS);
    ASSERT_TRUE(backend.InitKeepAlive("/datasystem/c/cluster", WATCHER_ADDRESS, true, true).IsOk());

    MembershipValue renewal;
    ASSERT_TRUE(ReadRenewalValue(backend, renewal).IsOk());
    ASSERT_EQ(renewal.lifecycleState, MemberLifecycleState::RECOVERING);
    MembershipValue stored{ 123, MemberLifecycleState::RECOVERING, "host-a", "v1" };
    std::string encoded;
    ASSERT_TRUE(MembershipValueCodec::Encode(stored, encoded).IsOk());
    proxy.SetRangeEntries({ { "/datasystem/c/cluster/" + std::string(WATCHER_ADDRESS), encoded, 1, 1 } });
    HostPort localAddress;
    ASSERT_TRUE(localAddress.ParseString(WATCHER_ADDRESS).IsOk());

    ASSERT_TRUE(backend.InformReconciliationDone(localAddress).IsOk());

    ASSERT_TRUE(ReadRenewalValue(backend, renewal).IsOk());
    EXPECT_EQ(renewal.lifecycleState, MemberLifecycleState::READY);
    EXPECT_TRUE(backend.ShutdownEventSources().IsOk());
}

TEST(DsCoordinationBackendSessionTest, EnsureTransactionCannotReplayRecoveringAfterReady)
{
    DeterministicCoordinatorProxy proxy;
    proxy.SetKeepAliveStatus(Status::OK());
    DsCoordinationBackend backend(&proxy, WATCHER_ADDRESS);
    ASSERT_TRUE(backend.InitKeepAlive("/datasystem/c/cluster", WATCHER_ADDRESS, true, true).IsOk());
    MembershipValue recovering;
    ASSERT_TRUE(ReadRenewalValue(backend, recovering).IsOk());
    recovering.lifecycleState = MemberLifecycleState::RECOVERING;
    std::string encoded;
    ASSERT_TRUE(MembershipValueCodec::Encode(recovering, encoded).IsOk());
    proxy.SetRangeEntries({ { "/datasystem/c/cluster/" + std::string(WATCHER_ADDRESS), encoded, 1, 1 } });
    HostPort localAddress;
    ASSERT_TRUE(localAddress.ParseString(WATCHER_ADDRESS).IsOk());

    BlockingMembershipEnsure blocker(proxy, MemberLifecycleState::RECOVERING);
    auto ensure = std::async(std::launch::async, [&] {
        return backend.EnsureMembership(COORDINATOR_A, [&](const auto &payload, int64_t &revision) {
            return blocker.Run(payload, revision);
        });
    });
    ASSERT_TRUE(blocker.WaitForEntry(std::chrono::seconds(2)));
    auto reconciliation =
        std::async(std::launch::async, [&] { return backend.InformReconciliationDone(localAddress); });
    const auto reconciliationCompletion = reconciliation.wait_for(std::chrono::seconds(2));
    blocker.Release();
    ASSERT_EQ(reconciliationCompletion, std::future_status::ready);
    ASSERT_TRUE(ensure.get().IsOk());
    ASSERT_TRUE(reconciliation.get().IsOk());

    MembershipValue renewal;
    ASSERT_TRUE(ReadRenewalValue(backend, renewal).IsOk());
    EXPECT_EQ(renewal.lifecycleState, MemberLifecycleState::READY);
    MembershipValue stored;
    ASSERT_TRUE(MembershipValueCodec::Decode(proxy.LastPutValue(), stored).IsOk());
    EXPECT_EQ(stored.lifecycleState, MemberLifecycleState::READY);
    EXPECT_TRUE(backend.ShutdownEventSources().IsOk());
}

TEST(DsCoordinationBackendSessionTest, BlockingEnsureDoesNotDelayExitingPublication)
{
    constexpr int32_t operationTimeoutMs = 2'000;
    constexpr auto operationTimeout = std::chrono::milliseconds(operationTimeoutMs);
    constexpr auto promptCompletionTimeout = std::chrono::milliseconds(500);
    DeterministicCoordinatorProxy proxy;
    proxy.SetKeepAliveStatus(Status::OK());
    DsCoordinationBackend backend(&proxy, WATCHER_ADDRESS);
    ASSERT_TRUE(backend.InitKeepAlive("/datasystem/c/cluster", WATCHER_ADDRESS, false, true).IsOk());
    ASSERT_TRUE(backend.ShutdownEventSources().IsOk());

    BlockingMembershipEnsure blocker(proxy, MemberLifecycleState::UNKNOWN);
    auto ensure = std::async(std::launch::async, [&] {
        return backend.EnsureMembership(COORDINATOR_A, [&](const auto &payload, int64_t &revision) {
            return blocker.Run(payload, revision);
        });
    });
    ASSERT_TRUE(blocker.WaitForEntry(operationTimeout));

    auto exiting = std::async(std::launch::async, [&] {
        return backend.UpdateNodeStateWithTimeout(MemberLifecycleState::EXITING, operationTimeoutMs);
    });
    const auto completion = exiting.wait_for(promptCompletionTimeout);
    blocker.Release();

    EXPECT_EQ(completion, std::future_status::ready);
    EXPECT_TRUE(exiting.get().IsOk());
    EXPECT_TRUE(ensure.get().IsOk());
    MembershipValue stored;
    ASSERT_TRUE(MembershipValueCodec::Decode(proxy.LastPutValue(), stored).IsOk());
    EXPECT_EQ(stored.lifecycleState, MemberLifecycleState::EXITING);
}

TEST(DsCoordinationBackendSessionTest, BlockingMembershipPutDoesNotDelayExitingPublication)
{
    constexpr int32_t operationTimeoutMs = 2'000;
    constexpr auto barrierTimeout = std::chrono::milliseconds(operationTimeoutMs);
    constexpr auto promptCompletionTimeout = std::chrono::milliseconds(500);
    DeterministicCoordinatorProxy proxy;
    proxy.SetKeepAliveStatus(Status::OK());
    DsCoordinationBackend backend(&proxy, WATCHER_ADDRESS);
    ASSERT_TRUE(backend.InitKeepAlive("/datasystem/c/cluster", WATCHER_ADDRESS, false, true).IsOk());
    ASSERT_TRUE(backend.ShutdownEventSources().IsOk());
    proxy.BlockNextPutBeforeCommit();

    auto ready = std::async(std::launch::async, [&] { return backend.UpdateNodeState(MemberLifecycleState::READY); });
    const bool putEntered = proxy.WaitForBlockedPut(barrierTimeout);
    if (!putEntered) {
        proxy.ReleaseBlockedPut();
    }
    ASSERT_TRUE(putEntered);
    auto exiting = std::async(std::launch::async, [&] {
        return backend.UpdateNodeStateWithTimeout(MemberLifecycleState::EXITING, operationTimeoutMs);
    });
    const auto completion = exiting.wait_for(promptCompletionTimeout);
    proxy.AddPutStatus(Status(K_DATA_INCONSISTENCY, "stale revision"));
    proxy.ReleaseBlockedPut();

    EXPECT_EQ(completion, std::future_status::ready);
    EXPECT_TRUE(exiting.get().IsOk());
    EXPECT_TRUE(ready.get().IsOk());
}

TEST(DsCoordinationBackendSessionTest, SupersededReadyResponseRepublishesReady)
{
    constexpr auto barrierTimeout = std::chrono::seconds(2);
    DeterministicCoordinatorProxy proxy;
    proxy.SetKeepAliveStatus(Status::OK());
    DsCoordinationBackend backend(&proxy, WATCHER_ADDRESS);
    ASSERT_TRUE(backend.InitKeepAlive("/datasystem/c/cluster", WATCHER_ADDRESS, true, true).IsOk());
    ASSERT_TRUE(backend.ShutdownEventSources().IsOk());
    proxy.BlockNextPutAfterCommit();

    auto ready = std::async(std::launch::async, [&] { return backend.UpdateNodeState(MemberLifecycleState::READY); });
    const bool putCommitted = proxy.WaitForCommittedPut(barrierTimeout);
    if (!putCommitted) {
        proxy.ReleaseCommittedPut();
    }
    ASSERT_TRUE(putCommitted);
    const auto ensureStatus = backend.EnsureMembership(COORDINATOR_A, [&proxy](const auto &payload, int64_t &revision) {
        proxy.InstallEnsuredValue(payload.encodedValue, revision);
        return Status::OK();
    });
    proxy.ReleaseCommittedPut();

    ASSERT_TRUE(ensureStatus.IsOk());
    EXPECT_TRUE(ready.get().IsOk());
    MembershipValue stored;
    ASSERT_TRUE(MembershipValueCodec::Decode(proxy.LastPutValue(), stored).IsOk());
    EXPECT_EQ(stored.lifecycleState, MemberLifecycleState::READY);
}

TEST(DsCoordinationBackendSessionTest, DelayedReadyResponseCannotRollbackRejoinTimestamp)
{
    constexpr auto barrierTimeout = std::chrono::seconds(2);
    DeterministicCoordinatorProxy proxy;
    proxy.SetKeepAliveStatus(Status::OK());
    DsCoordinationBackend backend(&proxy, WATCHER_ADDRESS);
    ASSERT_TRUE(backend.InitKeepAlive("/datasystem/c/cluster", WATCHER_ADDRESS, true, true).IsOk());
    ASSERT_TRUE(backend.ShutdownEventSources().IsOk());
    MembershipValue original;
    ASSERT_TRUE(ReadRenewalValue(backend, original).IsOk());
    proxy.BlockNextPutAfterCommit();

    auto ready = std::async(std::launch::async, [&] { return backend.UpdateNodeState(MemberLifecycleState::READY); });
    const bool readyCommitted = proxy.WaitForCommittedPut(barrierTimeout);
    if (!readyCommitted) {
        proxy.ReleaseCommittedPut();
    }
    ASSERT_TRUE(readyCommitted);
    BlockingMembershipEnsureAfterCommit blocker(proxy);
    auto ensure = std::async(std::launch::async, [&] {
        return backend.EnsureMembership(COORDINATOR_A, [&](const auto &payload, int64_t &revision) {
            return blocker.Run(payload, revision);
        }, true);
    });
    const bool ensureCommitted = blocker.WaitForCommit(barrierTimeout);
    if (!ensureCommitted) {
        blocker.Release();
        proxy.ReleaseCommittedPut();
    }
    ASSERT_TRUE(ensureCommitted);
    proxy.ReleaseCommittedPut();
    const auto readyStatus = ready.get();
    blocker.Release();

    EXPECT_TRUE(readyStatus.IsOk() || readyStatus.GetCode() == K_TRY_AGAIN) << readyStatus.ToString();
    ASSERT_TRUE(ensure.get().IsOk());
    MembershipValue renewal;
    ASSERT_TRUE(ReadRenewalValue(backend, renewal).IsOk());
    MembershipValue remote;
    ASSERT_TRUE(MembershipValueCodec::Decode(proxy.LastPutValue(), remote).IsOk());
    EXPECT_NE(renewal.timestamp, original.timestamp);
    EXPECT_EQ(remote.timestamp, renewal.timestamp);
}

TEST(DsCoordinationBackendSessionTest, SupersededReadyResponsePublishesCurrentGeneration)
{
    constexpr auto barrierTimeout = std::chrono::seconds(2);
    DeterministicCoordinatorProxy proxy;
    proxy.SetKeepAliveStatus(Status::OK());
    DsCoordinationBackend backend(&proxy, WATCHER_ADDRESS);
    ASSERT_TRUE(backend.InitKeepAlive("/datasystem/c/cluster", WATCHER_ADDRESS, true, true).IsOk());
    ASSERT_TRUE(backend.ShutdownEventSources().IsOk());
    MembershipValue original;
    ASSERT_TRUE(ReadRenewalValue(backend, original).IsOk());
    proxy.BlockNextPutAfterCommit();

    auto ready = std::async(std::launch::async, [&] { return backend.UpdateNodeState(MemberLifecycleState::READY); });
    const bool readyCommitted = proxy.WaitForCommittedPut(barrierTimeout);
    if (!readyCommitted) {
        proxy.ReleaseCommittedPut();
    }
    ASSERT_TRUE(readyCommitted);
    const auto ensureStatus = backend.EnsureMembership(COORDINATOR_A, [&proxy](const auto &payload, int64_t &revision) {
        proxy.InstallEnsuredValue(payload.encodedValue, revision);
        return Status::OK();
    }, true);
    proxy.ReleaseCommittedPut();

    ASSERT_TRUE(ensureStatus.IsOk());
    ASSERT_TRUE(ready.get().IsOk());
    MembershipValue renewal;
    ASSERT_TRUE(ReadRenewalValue(backend, renewal).IsOk());
    MembershipValue remote;
    ASSERT_TRUE(MembershipValueCodec::Decode(proxy.LastPutValue(), remote).IsOk());
    EXPECT_NE(renewal.timestamp, original.timestamp);
    EXPECT_EQ(remote.timestamp, renewal.timestamp);
    EXPECT_EQ(remote.lifecycleState, MemberLifecycleState::READY);
}

TEST(DsCoordinationBackendSessionTest, ExitingRepairSharesLifecycleDeadline)
{
    constexpr int32_t lifecycleTimeoutMs = 200;
    constexpr auto completionTimeout = std::chrono::seconds(1);
    DeterministicCoordinatorProxy proxy;
    proxy.SetKeepAliveStatus(Status::OK());
    DsCoordinationBackend backend(&proxy, WATCHER_ADDRESS);
    ASSERT_TRUE(backend.InitKeepAlive("/datasystem/c/cluster", WATCHER_ADDRESS, false, true).IsOk());
    ASSERT_TRUE(backend.ShutdownEventSources().IsOk());
    const auto initialPutCalls = proxy.PutCalls();
    proxy.BlockNextPutAfterCommit();

    const auto start = std::chrono::steady_clock::now();
    auto ready = std::async(std::launch::async, [&] {
        return backend.UpdateNodeStateWithTimeout(MemberLifecycleState::READY, lifecycleTimeoutMs);
    });
    const bool readyCommitted = proxy.WaitForCommittedPut(completionTimeout);
    if (!readyCommitted) {
        proxy.ReleaseCommittedPut();
    }
    ASSERT_TRUE(readyCommitted);
    EXPECT_EQ(backend.UpdateNodeStateWithTimeout(MemberLifecycleState::EXITING, 0).GetCode(),
              K_RPC_DEADLINE_EXCEEDED);
    proxy.BlockNextPutBeforeCommit();
    proxy.ReleaseCommittedPut();
    const auto completion = ready.wait_for(completionTimeout);
    if (completion != std::future_status::ready) {
        proxy.ReleaseBlockedPut();
    }

    EXPECT_EQ(completion, std::future_status::ready);
    EXPECT_EQ(ready.get().GetCode(), K_RPC_DEADLINE_EXCEEDED);
    EXPECT_LT(std::chrono::steady_clock::now() - start, completionTimeout);
    EXPECT_EQ(proxy.PutCalls() - initialPutCalls, 2U);
}

TEST(DsCoordinationBackendSessionTest, BlockingKeepAliveDoesNotDelayExitingPublication)
{
    constexpr int32_t operationTimeoutMs = 2'000;
    constexpr auto barrierTimeout = std::chrono::milliseconds(operationTimeoutMs);
    constexpr auto promptCompletionTimeout = std::chrono::milliseconds(500);
    DeterministicCoordinatorProxy proxy;
    proxy.SetKeepAliveStatus(Status(K_RPC_UNAVAILABLE, "injected delayed renewal failure"));
    proxy.BlockNextKeepAlive();
    DsCoordinationBackend backend(&proxy, WATCHER_ADDRESS);
    ASSERT_TRUE(backend.InitKeepAlive("/datasystem/c/cluster", WATCHER_ADDRESS, false, true).IsOk());
    const bool keepAliveEntered = proxy.WaitForBlockedKeepAlive(barrierTimeout);
    if (!keepAliveEntered) {
        proxy.ReleaseBlockedKeepAlive();
    }
    ASSERT_TRUE(keepAliveEntered);

    auto exiting = std::async(std::launch::async, [&] {
        return backend.UpdateNodeStateWithTimeout(MemberLifecycleState::EXITING, operationTimeoutMs);
    });
    const auto completion = exiting.wait_for(promptCompletionTimeout);
    proxy.ReleaseBlockedKeepAlive();

    EXPECT_EQ(completion, std::future_status::ready);
    EXPECT_TRUE(exiting.get().IsOk());
    EXPECT_TRUE(backend.ShutdownEventSources().IsOk());
    EXPECT_FALSE(backend.IsKeepAliveTimeout());
}

TEST(DsCoordinationBackendSessionTest, BlockingMembershipReadyHandlerDoesNotDelayExitingPublication)
{
    constexpr int32_t operationTimeoutMs = 2'000;
    constexpr auto barrierTimeout = std::chrono::milliseconds(operationTimeoutMs);
    constexpr auto promptCompletionTimeout = std::chrono::milliseconds(500);
    DeterministicCoordinatorProxy proxy;
    proxy.SetKeepAliveStatus(Status::OK());
    DsCoordinationBackend backend(&proxy, WATCHER_ADDRESS);
    ASSERT_TRUE(backend.InitKeepAlive("/datasystem/c/cluster", WATCHER_ADDRESS, false, true).IsOk());
    ASSERT_TRUE(backend.ShutdownEventSources().IsOk());
    std::mutex barrierMutex;
    std::condition_variable barrierCv;
    bool blockNextHandler = false;
    bool handlerEntered = false;
    bool releaseHandler = false;
    backend.SetMembershipReadyHandler([&](const std::string &, bool) {
        std::unique_lock<std::mutex> lock(barrierMutex);
        if (!blockNextHandler) {
            return;
        }
        blockNextHandler = false;
        handlerEntered = true;
        barrierCv.notify_all();
        barrierCv.wait(lock, [&] { return releaseHandler; });
    });
    {
        std::lock_guard<std::mutex> lock(barrierMutex);
        blockNextHandler = true;
    }
    auto ready = std::async(std::launch::async, [&] { return backend.UpdateNodeState(MemberLifecycleState::READY); });
    bool handlerReached = false;
    {
        std::unique_lock<std::mutex> lock(barrierMutex);
        handlerReached = barrierCv.wait_for(lock, barrierTimeout, [&] { return handlerEntered; });
    }
    EXPECT_TRUE(handlerReached);
    auto exiting = std::async(std::launch::async, [&] {
        return backend.UpdateNodeStateWithTimeout(MemberLifecycleState::EXITING, operationTimeoutMs);
    });
    const auto completion = exiting.wait_for(promptCompletionTimeout);
    {
        std::lock_guard<std::mutex> lock(barrierMutex);
        releaseHandler = true;
        barrierCv.notify_all();
    }
    EXPECT_EQ(completion, std::future_status::ready);
    EXPECT_TRUE(exiting.get().IsOk());
    EXPECT_TRUE(ready.get().IsOk());
}

TEST(DsCoordinationBackendSessionTest, BlockingReconciliationRangeDoesNotDelayExitingPublication)
{
    constexpr int32_t operationTimeoutMs = 2'000;
    constexpr auto barrierTimeout = std::chrono::milliseconds(operationTimeoutMs);
    constexpr auto promptCompletionTimeout = std::chrono::milliseconds(500);
    DeterministicCoordinatorProxy proxy;
    proxy.SetKeepAliveStatus(Status::OK());
    DsCoordinationBackend backend(&proxy, WATCHER_ADDRESS);
    ASSERT_TRUE(backend.InitKeepAlive("/datasystem/c/cluster", WATCHER_ADDRESS, true, true).IsOk());
    ASSERT_TRUE(backend.ShutdownEventSources().IsOk());
    MembershipValue stored{ 123, MemberLifecycleState::RECOVERING, "host-a", "v1" };
    std::string encoded;
    ASSERT_TRUE(MembershipValueCodec::Encode(stored, encoded).IsOk());
    proxy.SetRangeEntries({ { "/datasystem/c/cluster/" + std::string(WATCHER_ADDRESS), encoded, 1, 1 } });
    proxy.BlockNextRange();
    HostPort localAddress;
    ASSERT_TRUE(localAddress.ParseString(WATCHER_ADDRESS).IsOk());

    auto reconciliation =
        std::async(std::launch::async, [&] { return backend.InformReconciliationDone(localAddress); });
    const bool rangeEntered = proxy.WaitForBlockedRange(barrierTimeout);
    if (!rangeEntered) {
        proxy.ReleaseBlockedRange();
    }
    ASSERT_TRUE(rangeEntered);
    auto exiting = std::async(std::launch::async, [&] {
        return backend.UpdateNodeStateWithTimeout(MemberLifecycleState::EXITING, operationTimeoutMs);
    });
    const auto completion = exiting.wait_for(promptCompletionTimeout);
    proxy.ReleaseBlockedRange();

    EXPECT_EQ(completion, std::future_status::ready);
    EXPECT_TRUE(exiting.get().IsOk());
    const auto reconciliationStatus = reconciliation.get();
    EXPECT_TRUE(reconciliationStatus.IsOk() || reconciliationStatus.GetCode() == K_TRY_AGAIN);
}

TEST(DsCoordinationBackendSessionTest, BlockingMembershipDeleteDoesNotDelayExitingPublication)
{
    constexpr int32_t operationTimeoutMs = 2'000;
    constexpr auto barrierTimeout = std::chrono::milliseconds(operationTimeoutMs);
    constexpr auto promptCompletionTimeout = std::chrono::milliseconds(500);
    DeterministicCoordinatorProxy proxy;
    proxy.SetKeepAliveStatus(Status::OK());
    DsCoordinationBackend backend(&proxy, WATCHER_ADDRESS);
    ASSERT_TRUE(backend.InitKeepAlive("/datasystem/c/cluster", WATCHER_ADDRESS, false, true).IsOk());
    ASSERT_TRUE(backend.ShutdownEventSources().IsOk());
    proxy.BlockNextDelete();

    auto removal = std::async(std::launch::async, [&] {
        return backend.Delete("/datasystem/c/cluster", WATCHER_ADDRESS);
    });
    const bool deleteEntered = proxy.WaitForBlockedDelete(barrierTimeout);
    if (!deleteEntered) {
        proxy.ReleaseBlockedDelete();
    }
    ASSERT_TRUE(deleteEntered);
    auto exiting = std::async(std::launch::async, [&] {
        return backend.UpdateNodeStateWithTimeout(MemberLifecycleState::EXITING, operationTimeoutMs);
    });
    const auto completion = exiting.wait_for(promptCompletionTimeout);
    proxy.ReleaseBlockedDelete();

    EXPECT_EQ(completion, std::future_status::ready);
    EXPECT_TRUE(exiting.get().IsOk());
    const auto removalStatus = removal.get();
    EXPECT_EQ(removalStatus.GetCode(), K_TRY_AGAIN);
}

TEST(DsCoordinationBackendSessionTest, FailedExitIntentFencesReconciliationAndEnsurePayload)
{
    DeterministicCoordinatorProxy proxy;
    proxy.SetKeepAliveStatus(Status::OK());
    DsCoordinationBackend backend(&proxy, WATCHER_ADDRESS);
    ASSERT_TRUE(backend.InitKeepAlive("/datasystem/c/cluster", WATCHER_ADDRESS, false, true).IsOk());
    proxy.SetPutStatus(Status(K_RPC_UNAVAILABLE, "injected exit failure"));
    EXPECT_EQ(backend.UpdateNodeState(MemberLifecycleState::EXITING).GetCode(), K_RPC_UNAVAILABLE);
    proxy.SetPutStatus(Status::OK());
    EXPECT_TRUE(backend.UpdateNodeState(MemberLifecycleState::READY).IsOk());
    HostPort localAddress;
    ASSERT_TRUE(localAddress.ParseString(WATCHER_ADDRESS).IsOk());
    EXPECT_TRUE(backend.InformReconciliationDone(localAddress).IsOk());

    ASSERT_TRUE(backend
                    .EnsureMembership(
                        COORDINATOR_A,
                        [](const DsCoordinationBackend::MembershipRenewalPayload &payload,
                           int64_t &membershipModRevision) {
                            MembershipValue captured;
                            RETURN_IF_NOT_OK(MembershipValueCodec::Decode(payload.encodedValue, captured));
                            CHECK_FAIL_RETURN_STATUS(captured.lifecycleState == MemberLifecycleState::EXITING,
                                                     K_INVALID,
                                                     "Ensure did not preserve EXITING membership");
                            membershipModRevision = 17;
                            return Status::OK();
                        })
                    .IsOk());
    MembershipValue renewal;
    ASSERT_TRUE(ReadRenewalValue(backend, renewal).IsOk());
    EXPECT_EQ(renewal.lifecycleState, MemberLifecycleState::EXITING);
    EXPECT_TRUE(backend.ShutdownEventSources().IsOk());
}

TEST(DsCoordinationBackendSessionTest, FailedLocalReconciliationDoesNotAdvanceRenewalPayload)
{
    DeterministicCoordinatorProxy proxy;
    proxy.SetKeepAliveStatus(Status::OK());
    DsCoordinationBackend backend(&proxy, WATCHER_ADDRESS);
    ASSERT_TRUE(backend.InitKeepAlive("/datasystem/c/cluster", WATCHER_ADDRESS, true, true).IsOk());
    MembershipValue stored{ 123, MemberLifecycleState::RECOVERING, "host-a", "v1" };
    std::string encoded;
    ASSERT_TRUE(MembershipValueCodec::Encode(stored, encoded).IsOk());
    proxy.SetRangeEntries({ { "/datasystem/c/cluster/" + std::string(WATCHER_ADDRESS), encoded, 1, 1 } });
    proxy.SetPutStatus(Status(K_RPC_UNAVAILABLE, "injected reconciliation failure"));
    HostPort localAddress;
    ASSERT_TRUE(localAddress.ParseString(WATCHER_ADDRESS).IsOk());

    EXPECT_EQ(backend.InformReconciliationDone(localAddress).GetCode(), K_RPC_UNAVAILABLE);

    MembershipValue renewal;
    ASSERT_TRUE(ReadRenewalValue(backend, renewal).IsOk());
    EXPECT_EQ(renewal.lifecycleState, MemberLifecycleState::RECOVERING);
    proxy.SetPutStatus(Status::OK());
    ASSERT_TRUE(backend.UpdateNodeState(MemberLifecycleState::EXITING).IsOk());
    EXPECT_EQ(proxy.LastExpectedModRevision(), 1);
    EXPECT_TRUE(backend.ShutdownEventSources().IsOk());
}

TEST(DsCoordinationBackendSessionTest, RemoteReconciliationDoesNotOverwriteLocalRenewalPayload)
{
    constexpr char REMOTE_ADDRESS[] = "127.0.0.1:31502";
    DeterministicCoordinatorProxy proxy;
    proxy.SetKeepAliveStatus(Status::OK());
    DsCoordinationBackend backend(&proxy, WATCHER_ADDRESS);
    ASSERT_TRUE(backend.InitKeepAlive("/datasystem/c/cluster", WATCHER_ADDRESS, true, true).IsOk());
    MembershipValue stored{ 123, MemberLifecycleState::RECOVERING, "host-b", "v1" };
    std::string encoded;
    ASSERT_TRUE(MembershipValueCodec::Encode(stored, encoded).IsOk());
    proxy.SetRangeEntries({ { "/datasystem/c/cluster/" + std::string(REMOTE_ADDRESS), encoded, 1, 1 } });
    HostPort remoteAddress;
    ASSERT_TRUE(remoteAddress.ParseString(REMOTE_ADDRESS).IsOk());

    ASSERT_TRUE(backend.InformReconciliationDone(remoteAddress).IsOk());

    MembershipValue renewal;
    ASSERT_TRUE(ReadRenewalValue(backend, renewal).IsOk());
    EXPECT_EQ(renewal.lifecycleState, MemberLifecycleState::RECOVERING);
    EXPECT_TRUE(backend.ShutdownEventSources().IsOk());
}

TEST(DsCoordinationBackendSessionTest, InvalidatedPlansRebuildOnTheNextExactRead)
{
    DeterministicCoordinatorProxy proxy;
    for (int i = 0; i < 4; ++i) {
        AddSuccessfulBatch(proxy, COORDINATOR_A);
    }
    DsCoordinationBackend workerBackend(&proxy, WATCHER_ADDRESS);
    DsCoordinationBackend controllerBackend(&proxy, WATCHER_ADDRESS);
    ASSERT_TRUE(workerBackend.WatchEvents(TwoWatchPlan()).IsOk());
    ASSERT_TRUE(controllerBackend.WatchEvents(TwoWatchPlan()).IsOk());

    workerBackend.InvalidateWatches();
    controllerBackend.InvalidateWatches();
    EXPECT_FALSE(workerBackend.OwnsWatchIdentity(COORDINATOR_A, 1));
    EXPECT_FALSE(controllerBackend.OwnsWatchIdentity(COORDINATOR_A, 3));
    std::vector<std::pair<std::string, std::string>> entries;
    ASSERT_TRUE(workerBackend.GetAll("/datasystem/c/topology", entries).IsOk());
    ASSERT_TRUE(controllerBackend.GetAll("/datasystem/c/topology", entries).IsOk());

    EXPECT_FALSE(workerBackend.OwnsWatchIdentity(COORDINATOR_A, 1));
    EXPECT_FALSE(controllerBackend.OwnsWatchIdentity(COORDINATOR_A, 3));
    EXPECT_TRUE(workerBackend.OwnsWatchIdentity(COORDINATOR_A, 5));
    EXPECT_TRUE(controllerBackend.OwnsWatchIdentity(COORDINATOR_A, 7));
}

TEST(DsCoordinationBackendSessionTest, ShutdownWaitsForInProgressRegistrationThenRejectsNewPlans)
{
    DeterministicCoordinatorProxy proxy;
    proxy.AddWatchStep(Status::OK(), COORDINATOR_A);
    proxy.BlockNextWatch();
    DsCoordinationBackend backend(&proxy, WATCHER_ADDRESS);
    const std::vector<WatchKey> oneWatchPlan{ { "/datasystem/c/topology", "", 0 } };
    EXPECT_EQ(backend.WatchEvents({}).GetCode(), K_NOT_READY);
    EXPECT_TRUE(proxy.WatchCalls().empty());
    Status watchStatus = Status::OK();
    Status shutdownStatus = Status::OK();
    std::mutex startMutex;
    std::condition_variable startCv;
    bool shutdownStarted = false;
    std::thread watchThread([&] { watchStatus = backend.WatchEvents(oneWatchPlan); });
    proxy.WaitForBlockedWatch();
    std::thread shutdownThread([&] {
        {
            std::lock_guard<std::mutex> lock(startMutex);
            shutdownStarted = true;
        }
        startCv.notify_all();
        shutdownStatus = backend.Shutdown();
    });
    {
        std::unique_lock<std::mutex> lock(startMutex);
        startCv.wait(lock, [&shutdownStarted] { return shutdownStarted; });
    }
    proxy.ReleaseBlockedWatch();
    watchThread.join();
    shutdownThread.join();

    EXPECT_TRUE(watchStatus.IsOk());
    EXPECT_TRUE(shutdownStatus.IsOk());
    EXPECT_FALSE(backend.OwnsWatchIdentity(COORDINATOR_A, 1));
    const auto watchCallsBeforeRejectedPlans = proxy.WatchCalls().size();
    EXPECT_EQ(backend.WatchEvents({}).GetCode(), K_NOT_READY);
    EXPECT_EQ(backend.WatchEvents(oneWatchPlan).GetCode(), K_NOT_READY);
    EXPECT_EQ(proxy.WatchCalls().size(), watchCallsBeforeRejectedPlans);
}

}  // namespace
}  // namespace datasystem::cluster
