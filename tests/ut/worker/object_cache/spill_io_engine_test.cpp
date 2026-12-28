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

#include "datasystem/worker/object_cache/spill/spill_io_engine.h"

#include <cerrno>
#include <chrono>
#include <fcntl.h>
#include <new>
#include <sys/syscall.h>
#include <sys/resource.h>
#include <sys/mman.h>
#include <unistd.h>

#include <gtest/gtest.h>

#include "ut/bthread_test_helper.h"

#include "datasystem/common/util/request_context.h"

#include "datasystem/common/inject/inject_point.h"
#include "datasystem/common/util/raii.h"

namespace datasystem {
namespace object_cache {
namespace {
using namespace std::chrono_literals;

// The fake ring uses the buffer address only as a request identity.
static SpillIoBuffer TestBuffer(void *buffer)
{
    return { std::shared_ptr<uint8_t>(static_cast<uint8_t *>(buffer), [](uint8_t *) {}), nullptr, nullptr };
}

class ControlledSpillBackend : public SpillIoBackend {
public:
    Status Init(uint32_t) override
    {
        return Status::OK();
    }

    void Shutdown() override
    {
        errno = EINVAL;
    }

    Status Prepare(Operation operation, int, void *, uint32_t size, uint64_t, void *context) override
    {
        prepared_.push_back({ context, static_cast<int32_t>(size), operation });
        return Status::OK();
    }

    Status Submit() override
    {
        std::lock_guard<std::mutex> lock(mutex_);
        submitted_ += prepared_.size();
        batches_.push_back(prepared_.size());
        held_.insert(held_.end(), prepared_.begin(), prepared_.end());
        prepared_.clear();
        cv_.notify_all();
        return Status::OK();
    }

    Status TryCompletion(Completion &completion, bool &available) override
    {
        std::lock_guard<std::mutex> lock(mutex_);
        available = !ready_.empty();
        return available || failed_ ? Pop(completion) : Status::OK();
    }

    Status WaitCompletion(Completion &completion, int timeoutMs, int) override
    {
        std::unique_lock<std::mutex> lock(mutex_);
        cv_.wait_for(lock, std::chrono::milliseconds(timeoutMs), [this] { return failed_ || !ready_.empty(); });
        return Pop(completion);
    }

    void CancelAndDrain(const std::vector<CancelTarget> &targets) override
    {
        std::unique_lock<std::mutex> lock(mutex_);
        cancelling_ = true;
        EXPECT_EQ(targets.size(), held_.size() + ready_.size());
        cv_.notify_all();
        cv_.wait(lock, [this] { return allowCancel_; });
        held_.clear();
        ready_.clear();
    }

    bool WaitSubmitted(size_t count)
    {
        std::unique_lock<std::mutex> lock(mutex_);
        return cv_.wait_for(lock, 2s, [this, count] { return submitted_ >= count; });
    }

    bool WaitCancelling()
    {
        std::unique_lock<std::mutex> lock(mutex_);
        return cv_.wait_for(lock, 2s, [this] { return cancelling_; });
    }

    void AllowCancel()
    {
        std::lock_guard<std::mutex> lock(mutex_);
        allowCancel_ = true;
        cv_.notify_all();
    }

    void FailReap()
    {
        std::lock_guard<std::mutex> lock(mutex_);
        failed_ = true;
        cv_.notify_all();
    }

    void PublishBatch()
    {
        std::lock_guard<std::mutex> lock(mutex_);
        ready_.swap(held_);
        cv_.notify_all();
    }

    std::vector<size_t> Batches()
    {
        std::lock_guard<std::mutex> lock(mutex_);
        return batches_;
    }

private:
    Status Pop(Completion &completion)
    {
        if (failed_) {
            return Status(K_IO_ERROR, "forced reap failure");
        }
        if (ready_.empty()) {
            return Status(K_TRY_AGAIN, "no CQE");
        }
        completion = ready_.back();
        ready_.pop_back();
        return Status::OK();
    }

    std::mutex mutex_;
    std::condition_variable cv_;
    std::vector<Completion> prepared_;
    std::vector<Completion> held_;
    std::vector<Completion> ready_;
    std::vector<size_t> batches_;
    size_t submitted_ = 0;
    bool failed_ = false;
    bool cancelling_ = false;
    bool allowCancel_ = false;
};

enum class CancellationTrigger { DEADLINE, SHUTDOWN, REAP_ERROR };

void CheckCancellation(CancellationTrigger trigger)
{
    SpillIoEngineOptions options;
    options.measureQueueDepth = true;
    options.queueDepth = 1;
    options.readReservedDepth = 0;
    options.ioTimeout = trigger == CancellationTrigger::DEADLINE ? 150ms : 30s;
    auto backend = std::make_unique<ControlledSpillBackend>();
    auto *control = backend.get();
    alignas(4096) uint8_t buffer[4096]{};
    std::promise<Status> completion;
    auto done = completion.get_future();
    SpillIoEngine engine(0, options, std::move(backend));
    ASSERT_TRUE(engine.Init().IsOk());
    // If an assertion fails before the handshake, let the destructor finish draining the backend.
    Raii release([control] { control->AllowCancel(); });
    ASSERT_TRUE(engine.EnqueueRead(1, TestBuffer(buffer), sizeof(buffer), 0,
                                   [&](const Status &rc) { completion.set_value(rc); }).IsOk());
    ASSERT_TRUE(control->WaitSubmitted(1));
    std::future<void> shutdown;
    if (trigger == CancellationTrigger::SHUTDOWN) {
        shutdown = std::async(std::launch::async, [&] { engine.ShutdownAndDrain(); });
    } else if (trigger == CancellationTrigger::REAP_ERROR) {
        control->FailReap();
    }
    EXPECT_TRUE(control->WaitCancelling());
    EXPECT_FALSE(engine.IsHealthy());
    EXPECT_EQ(done.wait_for(0ms), std::future_status::timeout);
    EXPECT_EQ(engine.GetSnapshot().outstandingBytes, sizeof(buffer));
    EXPECT_EQ(engine.GetSnapshot().readInflight, 1u);
    EXPECT_TRUE(engine.EnqueueRead(1, TestBuffer(buffer), sizeof(buffer), 0, [](const Status &) {}).IsError());
    control->AllowCancel();
    if (shutdown.valid()) {
        shutdown.get();
    }
    engine.ShutdownAndDrain();
    ASSERT_EQ(done.wait_for(0ms), std::future_status::ready);
    EXPECT_EQ(done.get().GetCode(), trigger == CancellationTrigger::SHUTDOWN ? K_INTERRUPTED : K_IO_ERROR);
    EXPECT_EQ(engine.GetSnapshot().outstandingBytes, 0u);
    EXPECT_EQ(engine.GetSnapshot().readErrors, 1u);
}

TEST(SpillIoEngineTest, FullReadQueueKeepsBthreadWorkersRunnable)
{
    SpillIoEngineOptions options;
    options.queueDepth = 1;
    options.queueCapacity = 1;
    options.readReservedDepth = 0;
    auto backend = std::make_unique<ControlledSpillBackend>();
    auto *control = backend.get();
    control->AllowCancel();
    alignas(4096) uint8_t buffer[4096]{};
    SpillIoEngine engine(0, options, std::move(backend));
    ASSERT_TRUE(engine.Init().IsOk());
    ASSERT_TRUE(engine.EnqueueWrite(1, TestBuffer(buffer), sizeof(buffer), 0, [](Status) {}).IsOk());
    ASSERT_TRUE(control->WaitSubmitted(1));
    ut::ExpectBthreadProgressWhileBlocked(
        [&](size_t) {
            ScopedRequestContext context;
            auto rc = engine.EnqueueRead(1, TestBuffer(buffer), sizeof(buffer), 0,
                                         [](Status) { ADD_FAILURE() << "Rejected read received a completion"; });
            EXPECT_EQ(rc.GetCode(), K_TRY_AGAIN);
        },
        [&] { engine.ShutdownAndDrain(); });
    EXPECT_EQ(engine.GetSnapshot().readAdmittedBytes, 0u);
}

TEST(SpillIoEngineTest, FullReadBufferPoolKeepsBthreadWorkersRunnable)
{
    constexpr size_t size = 4096;
    SpillReadBufferPool pool;
    std::shared_ptr<uint8_t> held;
    ASSERT_TRUE(pool.Allocate(size, size, size, held).IsOk());
    ut::ExpectBthreadProgressWhileBlocked(
        [&](size_t) {
            ScopedRequestContext context;
            std::shared_ptr<uint8_t> buffer;
            EXPECT_TRUE(pool.Allocate(size, size, size, buffer).IsOk());
            EXPECT_NE(buffer, nullptr);
        },
        [&] { held.reset(); });
    EXPECT_EQ(pool.Used(), 0u);
}

TEST(SpillIoEngineTest, SaturatedReadAdmissionHonorsGetDeadline)
{
    SpillIoEngineOptions options;
    options.measureQueueDepth = true;
    options.queueDepth = 1;
    options.queueCapacity = 1;
    options.readReservedDepth = 0;
    auto backend = std::make_unique<ControlledSpillBackend>();
    auto *control = backend.get();
    control->AllowCancel();
    alignas(4096) uint8_t buffer[4096]{};
    SpillIoEngine engine(0, options, std::move(backend));
    ASSERT_TRUE(engine.Init().IsOk());
    ASSERT_TRUE(engine.EnqueueWrite(1, TestBuffer(buffer), sizeof(buffer), 0, [](const Status &) {}).IsOk());
    ASSERT_TRUE(control->WaitSubmitted(1));
    {
        ScopedRequestContext context;
        GetRequestContext()->reqTimeoutDuration.Init(100);
        auto rc = engine.EnqueueRead(1, TestBuffer(buffer), sizeof(buffer), 0,
                                     [](const Status &) { ADD_FAILURE() << "Rejected read received a completion"; },
                                     SpillReadAdmission::TRY);
        EXPECT_EQ(rc.GetCode(), K_TRY_AGAIN);
        EXPECT_EQ(engine.GetSnapshot().readAdmittedBytes, 0u);
    }
    auto admission = std::async(std::launch::async, [&] {
        ScopedRequestContext context;
        GetRequestContext()->reqTimeoutDuration.Init(20);
        return engine.EnqueueRead(1, TestBuffer(buffer), sizeof(buffer), 0, [](const Status &) {});
    });
    const auto result = admission.wait_for(2s);
    control->PublishBatch();
    engine.ShutdownAndDrain();
    EXPECT_EQ(result, std::future_status::ready);
    EXPECT_EQ(admission.get().GetCode(), K_RPC_DEADLINE_EXCEEDED);
    EXPECT_EQ(engine.GetSnapshot().readAdmittedBytes, 0u);
}

TEST(SpillIoEngineTest, MissingCompletionExpiresAndRetainsBufferUntilCancelled)
{
    CheckCancellation(CancellationTrigger::DEADLINE);
}

TEST(SpillIoEngineTest, ShutdownCancelsMissingCompletion)
{
    CheckCancellation(CancellationTrigger::SHUTDOWN);
}

TEST(SpillIoEngineTest, ReapFailureRetainsInflightCreditUntilCancelled)
{
    CheckCancellation(CancellationTrigger::REAP_ERROR);
}

TEST(SpillIoEngineTest, ReapsReadyWaveBeforeRefilling)
{
    SpillIoEngineOptions options;
    options.measureQueueDepth = true;
    options.queueDepth = 4;
    options.readReservedDepth = 0;
    auto backend = std::make_unique<ControlledSpillBackend>();
    auto *control = backend.get();
    control->AllowCancel();
    alignas(4096) uint8_t buffer[4096]{};
    std::atomic<size_t> completed{ 0 };
    SpillIoEngine engine(0, options, std::move(backend));
    ASSERT_TRUE(engine.Init().IsOk());
    for (size_t i = 0; i < 12; ++i) {
        ASSERT_TRUE(engine.EnqueueWrite(1, TestBuffer(buffer), sizeof(buffer), i * sizeof(buffer), [&](const Status &rc) {
            EXPECT_TRUE(rc.IsOk());
            ++completed;
        }).IsOk());
    }
    for (size_t wave : { 4u, 8u, 12u }) {
        ASSERT_TRUE(control->WaitSubmitted(wave));
        control->PublishBatch();
    }
    engine.ShutdownAndDrain();
    EXPECT_EQ(completed.load(), 12u);
    const auto batches = control->Batches();
    ASSERT_GE(batches.size(), 3u);
    EXPECT_EQ(batches.back(), 4u);
    EXPECT_EQ(batches[batches.size() - 2], 4u);
    const auto snapshot = engine.GetSnapshot();
    EXPECT_EQ(snapshot.writeOps, 12u);
    EXPECT_EQ(snapshot.submittedWriteBytes, 12 * sizeof(buffer));
    EXPECT_EQ(snapshot.submittedInflight, 0u);
    EXPECT_LE(snapshot.submittedAreaNs, snapshot.inflightAreaNs);
    EXPECT_LE(snapshot.submittedFullNs + snapshot.submittedZeroNs, snapshot.inflightObservedNs);
}

TEST(SpillIoEngineTest, ReusesOnlySlotAfterPrepareFailureAndAcrossChunks)
{
    struct Backend : ControlledSpillBackend {
        Status Prepare(Operation operation, int fd, void *buffer, uint32_t size, uint64_t offset, void *ctx) override
        {
            if (slot == nullptr) {
                slot = ctx;
                return Status(K_IO_ERROR, "prepare rejected");
            }
            EXPECT_EQ(slot, ctx);
            return ControlledSpillBackend::Prepare(operation, fd, buffer, size, offset, ctx);
        }
        void *slot = nullptr;
    };
    SpillIoEngineOptions options;
    options.measureQueueDepth = true;
    options.queueDepth = 1;
    options.readReservedDepth = 0;
    constexpr uint64_t size = uint64_t{ 1 } << 31;
    options.queueBytes = size + 4096;
    // The controlled backend records offsets only. This range has two chunks and needs no resident pages.
    void *buffer = mmap(nullptr, size, PROT_READ, MAP_PRIVATE | MAP_ANONYMOUS | MAP_NORESERVE, -1, 0);
    ASSERT_NE(buffer, MAP_FAILED);
    Raii unmap([&] { (void)munmap(buffer, size); });
    auto backend = std::make_unique<Backend>();
    auto *control = backend.get();
    control->AllowCancel();
    std::promise<Status> rejected;
    auto failed = rejected.get_future();
    std::promise<Status> finished;
    auto done = finished.get_future();
    SpillIoEngine engine(0, options, std::move(backend));
    ASSERT_TRUE(engine.Init().IsOk());
    ASSERT_TRUE(engine.EnqueueWrite(1, TestBuffer(buffer), 4096, 0, [&](const Status &rc) { rejected.set_value(rc); }).IsOk());
    ASSERT_EQ(failed.wait_for(2s), std::future_status::ready);
    EXPECT_EQ(failed.get().GetCode(), K_IO_ERROR);
    ASSERT_TRUE(engine.EnqueueWrite(1, TestBuffer(buffer), size, 0, [&](const Status &rc) { finished.set_value(rc); }).IsOk());
    ASSERT_TRUE(control->WaitSubmitted(1));
    control->PublishBatch();
    ASSERT_TRUE(control->WaitSubmitted(2));
    EXPECT_EQ(done.wait_for(0ms), std::future_status::timeout);
    control->PublishBatch();
    engine.ShutdownAndDrain();
    ASSERT_EQ(done.wait_for(0ms), std::future_status::ready);
    EXPECT_TRUE(done.get().IsOk());
    EXPECT_EQ(engine.GetSnapshot().writeCqes, 2u);
    EXPECT_EQ(engine.GetSnapshot().writeCqeBytes, size);
    EXPECT_EQ(engine.GetSnapshot().outstandingBytes, 0u);
}

TEST(SpillIoEngineTest, QueueInsertionFailureLeavesCapacityAvailable)
{
    constexpr char point[] = "SpillIoEngine.Enqueue.beforeQueueInsert";
    SpillIoEngineOptions options;
    options.measureQueueDepth = true;
    options.queueDepth = options.queueCapacity = 1;
    options.readReservedDepth = 0;
    auto backend = std::make_unique<ControlledSpillBackend>();
    auto *control = backend.get();
    control->AllowCancel();
    alignas(4096) uint8_t buffer[4096]{};
    std::atomic<size_t> completed{ 0 };
    SpillIoEngine engine(0, options, std::move(backend));
    ASSERT_TRUE(engine.Init().IsOk());
    Raii cleanup([&] { (void)inject::Clear(point); });
    ASSERT_TRUE(inject::Set(point, "1*return(K_OUT_OF_MEMORY)").IsOk());
    const auto submit = [&] {
        return engine.EnqueueWrite(1, TestBuffer(buffer), sizeof(buffer), 0, [&](const Status &rc) {
            EXPECT_TRUE(rc.IsOk());
            ++completed;
        });
    };
    EXPECT_EQ(submit().GetCode(), K_OUT_OF_MEMORY);
    const auto snapshot = engine.GetSnapshot();
    EXPECT_EQ(snapshot.pendingWrite, 0u);
    EXPECT_EQ(snapshot.outstandingBytes, 0u);
    EXPECT_EQ(snapshot.writeAdmittedBytes, 0u);
    ASSERT_TRUE(submit().IsOk());
    ASSERT_TRUE(control->WaitSubmitted(1));
    control->PublishBatch();
    engine.ShutdownAndDrain();
    EXPECT_EQ(completed.load(), 1u);
}

TEST(SpillIoEngineTest, ThrowingCallbackReleasesCreditAndNextCallbackRuns)
{
    SpillIoEngineOptions options;
    options.measureQueueDepth = true;
    options.queueDepth = 1;
    options.readReservedDepth = 0;
    options.queueCapacity = 2;
    auto backend = std::make_unique<ControlledSpillBackend>();
    auto *control = backend.get();
    control->AllowCancel();
    alignas(4096) uint8_t buffer[4096]{};
    std::promise<void> throwingCallback;
    auto first = throwingCallback.get_future();
    std::promise<Status> normalCallback;
    auto second = normalCallback.get_future();
    SpillIoEngine engine(0, options, std::move(backend));
    ASSERT_TRUE(engine.Init().IsOk());
    ASSERT_TRUE(engine.EnqueueWrite(1, TestBuffer(buffer), sizeof(buffer), 0, [&](const Status &) {
        throwingCallback.set_value();
        throw std::bad_alloc();
    }).IsOk());
    ASSERT_TRUE(control->WaitSubmitted(1));
    control->PublishBatch();
    ASSERT_EQ(first.wait_for(2s), std::future_status::ready);
    ASSERT_TRUE(engine.EnqueueWrite(1, TestBuffer(buffer), sizeof(buffer), 0, [&](const Status &rc) {
        normalCallback.set_value(rc);
    }).IsOk());
    ASSERT_TRUE(control->WaitSubmitted(2));
    control->PublishBatch();
    engine.ShutdownAndDrain();
    ASSERT_EQ(second.wait_for(0ms), std::future_status::ready);
    EXPECT_TRUE(second.get().IsOk());
    EXPECT_EQ(engine.GetSnapshot().outstandingBytes, 0u);
    EXPECT_EQ(engine.GetSnapshot().completionPending, 0u);
    EXPECT_EQ(engine.GetSnapshot().writeOps, 2u);
}

TEST(SpillIoUringTest, CancelsBlockedPipeReadAndDrainsItsOriginalCompletion)
{
    io_uring_params params{};
    const int probeFd = static_cast<int>(syscall(__NR_io_uring_setup, 2, &params));
    if (probeFd < 0 && (errno == ENOSYS || errno == EOPNOTSUPP || errno == EPERM || errno == EACCES)) {
        GTEST_SKIP() << "Kernel or sandbox does not support io_uring";
    }
    ASSERT_GE(probeFd, 0);
    ASSERT_EQ(close(probeFd), 0);
    int pipes[2];
    ASSERT_EQ(pipe2(pipes, O_CLOEXEC), 0);
    Raii closePipe([&] { close(pipes[0]); close(pipes[1]); });
    SpillIoUring ring;
    ASSERT_TRUE(ring.Init(2).IsOk());
    uint32_t buffer = 0;
    ASSERT_TRUE(ring.Prepare(SpillIoBackend::Operation::READ, pipes[0], &buffer, sizeof(buffer), 0, &buffer).IsOk());
    ASSERT_TRUE(ring.Submit().IsOk());
    SpillIoBackend::Completion cqe;
    EXPECT_EQ(ring.WaitCompletion(cqe, 10).GetCode(), K_TRY_AGAIN);
    std::promise<void> drained;
    auto wait = drained.get_future();
    const uint32_t marker = 42;
    auto watchdog = std::async(std::launch::async, [&] {
        if (wait.wait_for(2s) == std::future_status::ready) {
            return false;
        }
        EXPECT_EQ(write(pipes[1], &marker, sizeof(marker)), static_cast<ssize_t>(sizeof(marker)));
        return true;
    });
    ring.CancelAndDrain({ { &buffer, SpillIoBackend::Operation::READ } });
    drained.set_value();
    EXPECT_FALSE(watchdog.get());
    EXPECT_EQ(buffer, 0u);
    ASSERT_EQ(write(pipes[1], &marker, sizeof(marker)), static_cast<ssize_t>(sizeof(marker)));
    ASSERT_EQ(fcntl(pipes[0], F_SETFL, O_NONBLOCK), 0);
    uint32_t remaining = 0;
    ASSERT_EQ(read(pipes[0], &remaining, sizeof(remaining)), static_cast<ssize_t>(sizeof(remaining)));
    EXPECT_EQ(remaining, marker);
}

static void CheckQuarantinedPipe(const std::string &injection)
{
    io_uring_params params{};
    int probe = static_cast<int>(syscall(__NR_io_uring_setup, 2, &params));
    if (probe < 0 && (errno == ENOSYS || errno == EOPNOTSUPP || errno == EPERM || errno == EACCES)) {
        GTEST_SKIP() << "io_uring unavailable";
    }
    ASSERT_GE(probe, 0);
    close(probe);
    ASSERT_TRUE(inject::Set(injection, injection == "worker.Spill.CancelSubmitFailure"
                                           ? "return(K_IO_ERROR)" : "call()").IsOk());
    Raii clear([&] { (void)inject::Clear(injection); });
    int pipeFds[2];
    ASSERT_EQ(pipe2(pipeFds, O_CLOEXEC), 0);
    auto reader = std::shared_ptr<void>(nullptr, [fd = pipeFds[0]](void *) { close(fd); });
    Raii closeWriter([&] { close(pipeFds[1]); });
    SpillIoEngine engine(0, SpillIoEngineOptions{});
    ASSERT_TRUE(engine.Init().IsOk());
    std::shared_ptr<uint8_t> data;
    ASSERT_TRUE(engine.AllocateBounceBuffer(4096, data).IsOk());
    auto weak = std::weak_ptr<uint8_t>(data);
    auto record = std::make_shared<SpillRecordState>();
    std::promise<Status> done;
    auto result = done.get_future();
    ASSERT_TRUE(engine.EnqueueRead(pipeFds[0], { std::move(data), std::move(reader), record }, 4096, 0,
                                   [&done](Status rc) { done.set_value(std::move(rc)); }).IsOk());
    auto until = std::chrono::steady_clock::now() + 2s;
    while (engine.GetSnapshot().submittedInflight == 0 && std::chrono::steady_clock::now() < until) {
        std::this_thread::yield();
    }
    ASSERT_EQ(engine.GetSnapshot().submittedInflight, 1u);
    auto shutdown = std::async(std::launch::async, [&] { engine.ShutdownAndDrain(); });
    if (shutdown.wait_for(2s) != std::future_status::ready) {
        uint32_t release = 0;
        EXPECT_EQ(write(pipeFds[1], &release, sizeof(release)), static_cast<ssize_t>(sizeof(release)));
        FAIL() << "Faulty device delayed engine shutdown";
    }
    shutdown.get();
    ASSERT_EQ(result.wait_for(0s), std::future_status::ready);
    EXPECT_TRUE(result.get().IsError());
    EXPECT_TRUE(engine.IsQuarantined());
    EXPECT_FALSE(weak.expired());
    EXPECT_EQ(record->readers.load(), 1u);
    auto healthy = std::make_unique<ControlledSpillBackend>();
    auto *control = healthy.get();
    control->AllowCancel();
    SpillIoEngine second(1, SpillIoEngineOptions{}, std::move(healthy));
    ASSERT_TRUE(second.Init().IsOk());
    alignas(4096) uint8_t bytes[4096]{};
    std::promise<Status> independent;
    auto ok = independent.get_future();
    ASSERT_TRUE(second.EnqueueWrite(1, TestBuffer(bytes), sizeof(bytes), 0,
                                    [&independent](Status rc) { independent.set_value(std::move(rc)); }).IsOk());
    ASSERT_TRUE(control->WaitSubmitted(1));
    control->PublishBatch();
    ASSERT_EQ(ok.wait_for(2s), std::future_status::ready);
    EXPECT_TRUE(ok.get().IsOk());
    EXPECT_FALSE(weak.expired());
    uint32_t terminal = 42;
    ASSERT_EQ(write(pipeFds[1], &terminal, sizeof(terminal)), static_cast<ssize_t>(sizeof(terminal)));
    until = std::chrono::steady_clock::now() + 2s;
    while (!weak.expired() && std::chrono::steady_clock::now() < until) {
        std::this_thread::yield();
    }
    EXPECT_TRUE(weak.expired());
    EXPECT_EQ(record->readers.load(), 0u);
}

TEST(SpillIoEngineTest, FailedCancelSubmissionQuarantinesUntilTerminalCqe)
{
    CheckQuarantinedPipe("worker.Spill.CancelSubmitFailure");
}

TEST(SpillIoEngineTest, FailedCancelCqeQuarantinesUntilTerminalCqe)
{
    CheckQuarantinedPipe("worker.Spill.CancelUnknownRequest");
}

TEST(SpillIoEngineTest, EventfdFailurePreservesErrnoAcrossRingCleanup)
{
    ASSERT_EXIT({
        rlimit limit{};
        if (getrlimit(RLIMIT_NOFILE, &limit) < 0) {
            _exit(1);
        }
        limit.rlim_cur = 0;
        if (setrlimit(RLIMIT_NOFILE, &limit) < 0) {
            _exit(2);
        }
        SpillIoEngine engine(0, SpillIoEngineOptions{}, std::make_unique<ControlledSpillBackend>());
        const auto rc = engine.Init();
        const auto expected = "errno=" + std::to_string(EMFILE);
        _exit(rc.IsError() && rc.GetMsg().find(expected) != std::string::npos ? 0 : 3);
    }, ::testing::ExitedWithCode(0), "");
}

}  // namespace
}  // namespace object_cache
}  // namespace datasystem
