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

#ifndef DATASYSTEM_WORKER_OBJECT_CACHE_SPILL_IO_ENGINE_H
#define DATASYSTEM_WORKER_OBJECT_CACHE_SPILL_IO_ENGINE_H

#include <atomic>
#include <chrono>
#include <condition_variable>
#include <cstddef>
#include <cstdint>
#include <deque>
#include <functional>
#include <future>
#include <iterator>
#include <memory>
#include <mutex>
#include <optional>
#include <thread>
#include <vector>

#include <bthread/condition_variable.h>
#include <bthread/mutex.h>

#include "datasystem/utils/status.h"
#include "datasystem/worker/object_cache/spill/spill_io_uring.h"
#include "datasystem/worker/object_cache/spill/spill_read_lease.h"

namespace datasystem {
namespace object_cache {

bool IsValidSpillAlignment(size_t alignment);
Status AllocateAlignedSpillMemory(size_t alignment, size_t size, void *&data);

enum class SpillReadAdmission { WAIT, TRY };

// A single notification can unblock multiple capacity waiters. Waiting must yield the brpc worker.
class SpillReadEvent final {
public:
    void Notify(Status result = Status::OK());
    Status Wait();
    bool WaitUntil(std::chrono::steady_clock::time_point deadline);

private:
    bthread::Mutex mutex_;
    bthread::ConditionVariable changed_;
    std::optional<Status> result_;
};

class SpillReadBufferPool {
public:
    Status Allocate(uint64_t size, size_t alignment, uint64_t limit, std::shared_ptr<uint8_t> &buffer,
                    SpillReadAdmission admission = SpillReadAdmission::WAIT);
    void Stop();
    uint64_t Used() const;

private:
    struct State {
        std::mutex mutex;
        std::shared_ptr<SpillReadEvent> capacityChanged;
        uint64_t bytes = 0;
        bool stopped = false;
    };
    std::shared_ptr<State> state_ = std::make_shared<State>();
};

struct SpillIoEngineOptions {
    bool measureQueueDepth = false;
    uint32_t queueDepth = 48;
    uint32_t queueCapacity = 192;
    uint64_t queueBytes = 24 * 1024 * 1024;
    uint32_t readReservedDepth = 8;
    uint32_t readWeight = 4;
    uint32_t writeWeight = 1;
    uint32_t completionThreadNum = 1;
    uint32_t directAlignment = 4096;
    uint64_t bouncePoolBytes = 64 * 1024 * 1024;
    std::chrono::milliseconds ioTimeout{ std::chrono::seconds(30) };
};

struct SpillIoEngineSnapshot {
    uint64_t readAdmittedBytes = 0;
    uint64_t writeAdmittedBytes = 0;
    uint64_t readOps = 0;
    uint64_t readCqes = 0;
    uint64_t readCqeBytes = 0;
    uint64_t writeOps = 0;
    uint64_t writeCqes = 0;
    uint64_t writeCqeBytes = 0;
    uint64_t readErrors = 0;
    uint64_t writeErrors = 0;
    uint64_t pendingRead = 0;
    uint64_t pendingWrite = 0;
    uint64_t readInflight = 0;
    uint64_t writeInflight = 0;
    uint64_t completionPending = 0;
    uint64_t completionPendingBytes = 0;
    uint64_t outstandingBytes = 0;
    uint64_t bounceBufferBytes = 0;
    uint64_t refillSubmissions = 0;
    uint64_t inflightAreaNs = 0;
    uint64_t inflightObservedNs = 0;
    uint64_t maxInflight = 0;
    uint64_t qdFullNs = 0;
    uint64_t qdZeroNs = 0;
    uint64_t submittedInflight = 0;
    uint64_t submittedAreaNs = 0;
    uint64_t submittedZeroNs = 0;
    uint64_t submittedFullNs = 0;
    uint64_t submittedReadBytes = 0;
    uint64_t submittedWriteBytes = 0;
};

struct SpillIoBuffer {
    std::shared_ptr<uint8_t> data;
    std::shared_ptr<const void> file;
    std::shared_ptr<SpillRecordState> record;
};

class SpillIoEngine {
public:
    // The Status describes terminal IO. Callbacks own publication and must complete their callers exactly once.
    using CompletionCallback = std::function<void(Status)>;

    SpillIoEngine(uint32_t id, SpillIoEngineOptions options,
                  std::unique_ptr<SpillIoBackend> backend = std::make_unique<SpillIoUring>());
    ~SpillIoEngine();
    SpillIoEngine(const SpillIoEngine &) = delete;
    SpillIoEngine &operator=(const SpillIoEngine &) = delete;

    Status Init();
    Status EnqueueWrite(int fd, SpillIoBuffer buffer, uint64_t size, uint64_t offset, CompletionCallback callback);
    Status Read(int fd, void *buffer, uint64_t size, uint64_t offset, std::shared_ptr<uint8_t> owned = nullptr,
                std::shared_ptr<const void> file = nullptr, std::shared_ptr<SpillRecordState> record = nullptr);
    // Accepted requests retain their own kernel-facing memory even after reporting a terminal error to callers.
    Status EnqueueRead(int fd, SpillIoBuffer buffer, uint64_t size, uint64_t offset, CompletionCallback callback,
                       SpillReadAdmission admission = SpillReadAdmission::WAIT);
    Status AllocateBounceBuffer(uint64_t size, std::shared_ptr<uint8_t> &buffer);
    void ShutdownAndDrain();
    SpillIoEngineSnapshot GetSnapshot() const;
    uint32_t Id() const;
    bool IsHealthy() const;
    bool IsQuarantined() const
    {
        return quarantined_->load(std::memory_order_acquire);
    }
    bool IsShutdownRequested() const
    {
        return shutdownRequested_.load(std::memory_order_acquire);
    }
    void ResetStatistics();

private:
    enum class RequestType : uint8_t { READ, WRITE };

    struct Request {
        RequestType type = RequestType::WRITE;
        int fd = -1;
        SpillIoBuffer buffer;
        uint64_t size = 0;
        uint64_t offset = 0;
        uint64_t completedBytes = 0;
        uint32_t expectedCqeBytes = 0;
        CompletionCallback callback;
        Status result;
        std::chrono::steady_clock::time_point chunkDeadline;
    };

    struct InflightSlot {
        std::shared_ptr<Request> request;
        bool awaitingCqe = false;
    };

    struct RetiredRing {
        std::shared_ptr<SpillIoBackend> backend;
        std::vector<SpillIoBackend::CancelTarget> targets;
        std::vector<SpillIoBuffer> pins;
        std::vector<int> descriptors;
        std::vector<InflightSlot> slots;
        std::promise<void> drained;
        ~RetiredRing();
    };
    void RetireFailedRing();

    uint64_t InflightCountLocked() const
    {
        return static_cast<uint64_t>(readInflight_) + writeInflight_;
    }
    Status Enqueue(std::shared_ptr<Request> request, SpillReadAdmission admission);
    void NotifyPendingRequestLocked();
    void InitRequestSlots();
    void EventLoop();
    bool WaitForIoWork();
    void CompletionLoop();
    std::shared_ptr<Request> TakeNextCompletion();
    void ReapCompletions(bool waitForOne);
    void RefillUntilTargetQd();
    InflightSlot *TakeNextRequest();
    Status PrepareRequest(InflightSlot &slot);
    void CompleteSlot(InflightSlot &slot, const Status &rc);
    void RecordReadQdWindow();
    void HandleCompletion(const SpillIoBackend::Completion &completion);
    void RecordCompletedRequestMetrics(const Request &request);
    void CompleteRequest(std::shared_ptr<Request> request, const Status &rc);
    void FailAllRequests(const Status &rc);

    void UpdateInflightMetricsLocked(std::chrono::steady_clock::time_point now);
    void SnapshotQueues(SpillIoEngineSnapshot &snapshot) const;
    Status WaitForAdmission(std::unique_lock<std::mutex> &lock, const Request &request);
    Status CheckAdmission(uint64_t size);
    void ResetQueueStatisticsLocked();

    uint32_t id_;
    SpillIoEngineOptions options_;
    std::shared_ptr<SpillIoBackend> ring_;
    std::unique_ptr<RetiredRing> retirement_;
    std::vector<std::shared_ptr<Request>> failedRequests_;
    std::chrono::steady_clock::time_point nextDeadline_{ std::chrono::steady_clock::time_point::max() };
    std::chrono::steady_clock::time_point shutdownDeadline_{ std::chrono::steady_clock::time_point::max() };
    int pendingWakeFd_ = -1;
    std::mutex shutdownMutex_;
    std::thread eventThread_;
    std::vector<std::thread> completionThreads_;

    mutable std::mutex queueMutex_;
    std::condition_variable queueCv_;
    std::shared_ptr<SpillReadEvent> capacityChanged_;
    std::deque<std::shared_ptr<Request>> readQueue_;
    std::deque<std::shared_ptr<Request>> writeQueue_;
    // Only the event thread owns these slots. Their addresses remain stable through cancellation and all chunks.
    std::vector<InflightSlot> inflightSlots_;
    std::vector<InflightSlot *> freeSlots_;
    std::vector<InflightSlot *> nextChunks_;
    uint64_t outstandingRequests_ = 0;
    uint64_t outstandingBytes_ = 0;
    SpillReadBufferPool readBuffers_;
    uint32_t readInflight_ = 0;
    uint32_t writeInflight_ = 0;
    uint32_t readCredits_ = 0;
    uint32_t writeCredits_ = 0;
    bool accepting_ = false;
    bool stopping_ = false;
    std::chrono::steady_clock::time_point lastInflightChange_;
    std::chrono::steady_clock::time_point nextDepthReport_{};
    uint64_t inflightAreaNs_ = 0;
    uint64_t inflightObservedNs_ = 0;
    uint64_t maxInflight_ = 0;
    uint64_t qdFullNs_ = 0;
    uint64_t qdZeroNs_ = 0;
    uint64_t submittedInflight_ = 0;
    uint64_t submittedAreaNs_ = 0;
    uint64_t submittedZeroNs_ = 0;
    uint64_t submittedFullNs_ = 0;
    uint64_t submittedReadBytes_ = 0;
    uint64_t submittedWriteBytes_ = 0;

    mutable std::mutex completionMutex_;
    std::condition_variable completionCv_;
    std::vector<std::shared_ptr<Request>> completionQueue_;
    size_t completionHead_ = 0;
    size_t completionTail_ = 0;
    size_t completionCount_ = 0;
    uint64_t completionPendingBytes_ = 0;
    uint64_t completionProcessing_ = 0;
    uint64_t completionProcessingBytes_ = 0;
    bool completionStopping_ = false;

    std::atomic<uint64_t> readOps_{ 0 };
    // Protected by queueMutex_; count accepted work, not rejected attempts or CQE completions.
    uint64_t readAdmittedBytes_ = 0;
    uint64_t writeAdmittedBytes_ = 0;
    std::atomic<uint64_t> readCqes_{ 0 };
    std::atomic<uint64_t> readCqeBytes_{ 0 };
    std::atomic<uint64_t> writeOps_{ 0 };
    std::atomic<uint64_t> writeCqes_{ 0 };
    std::atomic<uint64_t> writeCqeBytes_{ 0 };
    std::atomic<uint64_t> readErrors_{ 0 };
    std::atomic<uint64_t> writeErrors_{ 0 };
    std::atomic<uint64_t> refillSubmissions_{ 0 };
    std::atomic<bool> shutdownRequested_{ false };
    const std::shared_ptr<std::atomic<bool>> quarantined_ = std::make_shared<std::atomic<bool>>(false);
    std::atomic<bool> healthy_{ false };
};

}  // namespace object_cache
}  // namespace datasystem

#endif
