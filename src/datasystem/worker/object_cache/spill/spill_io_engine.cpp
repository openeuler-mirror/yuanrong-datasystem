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

#include <algorithm>
#include <cerrno>
#include <chrono>
#include <cstdlib>
#include <cstring>
#include <fcntl.h>
#include <exception>
#include <limits>
#include <sys/eventfd.h>
#include <unistd.h>

#include "datasystem/common/util/request_context.h"
#include "datasystem/common/inject/inject_point.h"
#include "datasystem/common/log/log.h"
#include "datasystem/common/util/format.h"
#include "datasystem/common/util/raii.h"
#include "datasystem/common/util/status_helper.h"
#include "datasystem/common/util/strings_util.h"

namespace datasystem {
namespace object_cache {
namespace {
constexpr int COMPLETION_POLL_TIMEOUT_MS = 10;
constexpr auto SHUTDOWN_DRAIN_GRACE = std::chrono::milliseconds(100);

// Only saturated reads need a bthread wait. Register under the capacity lock so a release
// cannot race past the waiter, then drop the lock before yielding the handler pthread.
template <typename Predicate>
bool WaitForReadCapacity(std::shared_ptr<SpillReadEvent> &changed, std::unique_lock<std::mutex> &lock, Predicate ready)
{
    using Clock = std::chrono::steady_clock;
    const auto budget = GetRequestContext()->reqTimeoutDuration.CalcRealRemainingTimeUs();
    const auto deadline = Clock::now() + std::chrono::microseconds(budget);
    while (!ready()) {
        if (Clock::now() >= deadline) {
            return false;
        }
        if (!changed) {
            changed = std::make_shared<SpillReadEvent>();
        }
        auto event = changed;
        lock.unlock();
        (void)event->WaitUntil(deadline);
        lock.lock();
    }
    return true;
}
}

void SpillReadEvent::Notify(Status result)
{
    std::lock_guard<bthread::Mutex> lock(mutex_);
    if (result_) {
        return;
    }
    result_.emplace(std::move(result));
    changed_.notify_all();
}

Status SpillReadEvent::Wait()
{
    std::unique_lock<bthread::Mutex> lock(mutex_);
    while (!result_) {
        changed_.wait(lock);
    }
    return *result_;
}

bool SpillReadEvent::WaitUntil(std::chrono::steady_clock::time_point deadline)
{
    // brpc converts relative waits to wall time. Recheck the original steady deadline after each slice.
    constexpr std::chrono::microseconds maxSlice = std::chrono::milliseconds(100);
    std::unique_lock<bthread::Mutex> lock(mutex_);
    while (!result_) {
        const auto now = std::chrono::steady_clock::now();
        if (now >= deadline) {
            return false;
        }
        const auto remaining = std::chrono::ceil<std::chrono::microseconds>(deadline - now);
        changed_.wait_for(lock, std::min(remaining, maxSlice).count());
    }
    return true;
}

SpillIoEngine::SpillIoEngine(uint32_t id, SpillIoEngineOptions options, std::unique_ptr<SpillIoBackend> backend)
    : id_(id), options_(std::move(options)), ring_(std::move(backend))
{
}

SpillIoEngine::~SpillIoEngine()
{
    ShutdownAndDrain();
}

Status SpillIoEngine::Init()
{
    CHECK_FAIL_RETURN_STATUS(options_.queueDepth > 0, K_INVALID, "Spill IO queue depth must be greater than zero");
    CHECK_FAIL_RETURN_STATUS(options_.queueCapacity >= options_.queueDepth, K_INVALID,
                             "Spill IO queue capacity must be no smaller than queue depth");
    CHECK_FAIL_RETURN_STATUS(options_.readReservedDepth < options_.queueDepth, K_INVALID,
                             "Spill read reserved depth must be smaller than queue depth");
    CHECK_FAIL_RETURN_STATUS(options_.readWeight > 0 && options_.writeWeight > 0, K_INVALID,
                             "Spill IO read and write weights must be greater than zero");
    CHECK_FAIL_RETURN_STATUS(options_.completionThreadNum > 0, K_INVALID,
                             "Spill completion thread count must be greater than zero");
    CHECK_FAIL_RETURN_STATUS(options_.bouncePoolBytes >= options_.directAlignment, K_INVALID,
                             "Spill bounce buffer pool must hold at least one aligned block");
    CHECK_FAIL_RETURN_STATUS(options_.ioTimeout.count() > 0 && ring_ != nullptr, K_INVALID,
                             "Spill IO engine requires a backend and a positive IO timeout");
    CHECK_FAIL_RETURN_STATUS(IsValidSpillAlignment(options_.directAlignment), K_INVALID, "Invalid direct alignment");
    INJECT_POINT_NO_RETURN("worker.Spill.observeQueueDepth", [this] { options_.measureQueueDepth = true; });
    InitRequestSlots();
    RETURN_IF_NOT_OK(ring_->Init(options_.queueDepth));
    pendingWakeFd_ = eventfd(0, EFD_CLOEXEC | EFD_NONBLOCK);
    if (pendingWakeFd_ < 0) {
        const int error = errno;
        ring_->Shutdown();
        RETURN_STATUS(K_RUNTIME_ERROR, FormatString("Create spill notification eventfd failed, errno=%d: %s",
                                                    error, StrErr(error)));
    }
    healthy_.store(true, std::memory_order_release);
    {
        std::lock_guard<std::mutex> lock(queueMutex_);
        accepting_ = true;
        stopping_ = false;
        readCredits_ = options_.readWeight;
        writeCredits_ = options_.writeWeight;
        lastInflightChange_ = std::chrono::steady_clock::now();
    }
    completionStopping_ = false;
    completionThreads_.reserve(options_.completionThreadNum);
    for (uint32_t i = 0; i < options_.completionThreadNum; ++i) {
        completionThreads_.emplace_back(&SpillIoEngine::CompletionLoop, this);
    }
    eventThread_ = std::thread(&SpillIoEngine::EventLoop, this);
    return Status::OK();
}

void SpillIoEngine::InitRequestSlots()
{
    failedRequests_.reserve(options_.queueDepth);
    retirement_ = std::make_unique<RetiredRing>();
    retirement_->targets.reserve(options_.queueDepth);
    retirement_->pins.reserve(options_.queueDepth);
    retirement_->descriptors.reserve(options_.queueDepth);
    inflightSlots_.resize(options_.queueDepth);
    freeSlots_.clear();
    freeSlots_.reserve(options_.queueDepth);
    nextChunks_.reserve(options_.queueDepth);
    for (auto &slot : inflightSlots_) {
        freeSlots_.push_back(&slot);
    }
    completionQueue_.resize(options_.queueCapacity);
}

Status SpillIoEngine::EnqueueWrite(int fd, SpillIoBuffer buffer, uint64_t size, uint64_t offset,
                                   CompletionCallback callback)
{
    INJECT_POINT("SpillIoEngine.EnqueueWrite.beforeEnqueue");
    auto request = std::make_shared<Request>();
    request->type = RequestType::WRITE;
    request->fd = fd;
    request->buffer = std::move(buffer);
    request->size = size;
    request->offset = offset;
    request->callback = std::move(callback);
    return Enqueue(std::move(request), SpillReadAdmission::TRY);
}

Status SpillIoEngine::Read(int fd, void *buffer, uint64_t size, uint64_t offset, std::shared_ptr<uint8_t> owned,
                           std::shared_ptr<const void> file, std::shared_ptr<SpillRecordState> record)
{
    CHECK_FAIL_RETURN_STATUS(buffer != nullptr && size > 0, K_INVALID, "Invalid spill read destination");
    if (!owned) {
        RETURN_IF_NOT_OK(AllocateBounceBuffer(size, owned));
    }
    if (!file) {
        fd = fcntl(fd, F_DUPFD_CLOEXEC, 0);
        CHECK_FAIL_RETURN_STATUS(fd >= 0, K_IO_ERROR, "Failed to retain spill read descriptor");
        file = std::shared_ptr<void>(nullptr, [fd](void *) { (void)close(fd); });
    }
    auto completion = std::make_shared<SpillReadEvent>();
    RETURN_IF_NOT_OK(EnqueueRead(fd, { owned, std::move(file), std::move(record) }, size, offset,
                                 [completion](Status rc) { completion->Notify(std::move(rc)); }));
    RETURN_IF_NOT_OK(completion->Wait());
    if (buffer != owned.get()) {
        std::memcpy(buffer, owned.get(), size);
    }
    return Status::OK();
}

Status SpillIoEngine::EnqueueRead(int fd, SpillIoBuffer buffer, uint64_t size, uint64_t offset,
                                  CompletionCallback callback, SpillReadAdmission admission)
{
    auto request = std::make_shared<Request>();
    request->type = RequestType::READ;
    request->fd = fd;
    request->buffer = std::move(buffer);
    request->size = size;
    request->offset = offset;
    request->callback = std::move(callback);
    return Enqueue(std::move(request), admission);
}

bool IsValidSpillAlignment(size_t alignment)
{
    return alignment >= 4096 && (alignment & (alignment - 1)) == 0;
}

Status AllocateAlignedSpillMemory(size_t alignment, size_t size, void *&data)
{
    int error = 0;
    INJECT_POINT_NO_RETURN("worker.Spill.AlignedAllocationError", [&error](int value) { error = value; });
    if (error == 0) {
        error = posix_memalign(&data, alignment, size);
    }
    if (error != 0) {
        return Status(error == ENOMEM ? K_OUT_OF_MEMORY : K_INVALID,
                      FormatString("Allocate %zu aligned spill bytes failed: %s", size, StrErr(error)));
    }
    return Status::OK();
}

Status SpillReadBufferPool::Allocate(uint64_t size, size_t alignment, uint64_t limit, std::shared_ptr<uint8_t> &buffer,
                                     SpillReadAdmission admission)
{
    CHECK_FAIL_RETURN_STATUS(size > 0 && size <= limit, K_INVALID, "Invalid spill read buffer size");
    auto state = state_;
    {
        std::unique_lock<std::mutex> lock(state->mutex);
        auto ready = [&] { return state->stopped || size <= limit - state->bytes; };
        if (!ready()) {
            CHECK_FAIL_RETURN_STATUS(admission == SpillReadAdmission::WAIT, K_TRY_AGAIN, "Spill read buffer pool full");
            CHECK_FAIL_RETURN_STATUS(WaitForReadCapacity(state->capacityChanged, lock, ready),
                                     K_RPC_DEADLINE_EXCEEDED, "Timed out waiting for a spill read buffer");
        }
        CHECK_FAIL_RETURN_STATUS(!state->stopped, K_INTERRUPTED, "Spill read buffer pool stopped");
        state->bytes += size;
    }
    auto release = [state, size](uint8_t *data) {
        free(data);
        std::shared_ptr<SpillReadEvent> wake;
        {
            std::lock_guard<std::mutex> lock(state->mutex);
            state->bytes -= size;
            wake = std::move(state->capacityChanged);
        }
        if (wake) {
            wake->Notify();
        }
    };
    void *raw = nullptr;
    Status rc = AllocateAlignedSpillMemory(alignment, size, raw);
    if (rc.IsError()) {
        release(nullptr);
        return rc;
    }
    buffer = std::shared_ptr<uint8_t>(static_cast<uint8_t *>(raw), std::move(release));
    return Status::OK();
}

void SpillReadBufferPool::Stop()
{
    std::shared_ptr<SpillReadEvent> wake;
    {
        std::lock_guard<std::mutex> lock(state_->mutex);
        state_->stopped = true;
        wake = std::move(state_->capacityChanged);
    }
    if (wake) {
        wake->Notify();
    }
}

uint64_t SpillReadBufferPool::Used() const
{
    std::lock_guard<std::mutex> lock(state_->mutex);
    return state_->bytes;
}

Status SpillIoEngine::AllocateBounceBuffer(uint64_t size, std::shared_ptr<uint8_t> &buffer)
{
    CHECK_FAIL_RETURN_STATUS(!IsQuarantined(), K_IO_ERROR, "Spill IO engine quarantined");
    return readBuffers_.Allocate(size, options_.directAlignment, options_.bouncePoolBytes, buffer);
}

Status SpillIoEngine::Enqueue(std::shared_ptr<Request> request, SpillReadAdmission admission)
{
    bool wakeIdle = false;
    CHECK_FAIL_RETURN_STATUS(request->fd >= 0 && request->buffer.data != nullptr && request->size > 0
                                 && request->callback, K_INVALID, "Invalid spill IO request");
    CHECK_FAIL_RETURN_STATUS(reinterpret_cast<uintptr_t>(request->buffer.data.get()) % options_.directAlignment == 0
                                 && request->offset % options_.directAlignment == 0
                                 && request->size % options_.directAlignment == 0,
                             K_INVALID, "Spill direct IO request is not aligned");
    {
        std::unique_lock<std::mutex> lock(queueMutex_);
        if (admission == SpillReadAdmission::WAIT) {
            RETURN_IF_NOT_OK(WaitForAdmission(lock, *request));
        } else if (request->type == RequestType::READ) {
            CHECK_FAIL_RETURN_STATUS(accepting_ && !stopping_, K_INTERRUPTED, "Spill IO engine is stopping");
        }
        RETURN_IF_NOT_OK(CheckAdmission(request->size));
        if (request->type == RequestType::READ) {
            INJECT_POINT_NO_RETURN("SpillIoEngine.EnqueueRead.afterAdmission");
            CHECK_FAIL_RETURN_STATUS(GetRequestContext()->reqTimeoutDuration.CalcRealRemainingTimeUs() > 0,
                                     K_RPC_DEADLINE_EXCEEDED, "Spill read deadline exceeded before enqueue");
        }
        const bool wakePending = readQueue_.empty() && writeQueue_.empty() && InflightCountLocked() != 0
                                 && InflightCountLocked() < options_.queueDepth;
        wakeIdle = readQueue_.empty() && writeQueue_.empty() && InflightCountLocked() == 0;
        auto &queue = request->type == RequestType::READ ? readQueue_ : writeQueue_;
        INJECT_POINT("SpillIoEngine.Enqueue.beforeQueueInsert");
        queue.emplace_back(std::move(request));
        ++outstandingRequests_;
        outstandingBytes_ += queue.back()->size;
        auto &admitted = queue.back()->type == RequestType::READ ? readAdmittedBytes_ : writeAdmittedBytes_;
        admitted += queue.back()->size;
        if (wakePending) {
            NotifyPendingRequestLocked();
        }
    }
    if (wakeIdle) {
        queueCv_.notify_all();
    }
    return Status::OK();
}

Status SpillIoEngine::WaitForAdmission(std::unique_lock<std::mutex> &lock, const Request &request)
{
    auto hasCapacity = [this, &request] {
        return stopping_ || !accepting_
               || (outstandingRequests_ < options_.queueCapacity
                   && (outstandingRequests_ == 0
                       || request.size <= options_.queueBytes - std::min(options_.queueBytes, outstandingBytes_)));
    };
    if (!hasCapacity() && !WaitForReadCapacity(capacityChanged_, lock, hasCapacity)) {
        RETURN_STATUS(K_RPC_DEADLINE_EXCEEDED, "Spill read timed out waiting for engine capacity");
    }
    return Status::OK();
}

Status SpillIoEngine::CheckAdmission(uint64_t size)
{
    const auto availableBytes = options_.queueBytes - std::min(options_.queueBytes, outstandingBytes_);
    CHECK_FAIL_RETURN_STATUS(accepting_ && !stopping_, K_TRY_AGAIN, "Spill IO engine is stopping");
    CHECK_FAIL_RETURN_STATUS(outstandingRequests_ < options_.queueCapacity, K_TRY_AGAIN,
                             "Spill IO request capacity reached");
    CHECK_FAIL_RETURN_STATUS(outstandingRequests_ == 0 || size <= availableBytes, K_TRY_AGAIN,
                             "Spill IO byte capacity reached");
    return Status::OK();
}

void SpillIoEngine::NotifyPendingRequestLocked()
{
    const uint64_t notification = 1;
    ssize_t written;
    do {
        written = write(pendingWakeFd_, &notification, sizeof(notification));
    } while (written < 0 && errno == EINTR);
    if (written < 0 && errno != EAGAIN) {
        LOG(WARNING) << "Notify spill pending request failed: " << StrErr(errno);
    }
}

void SpillIoEngine::EventLoop()
{
    while (WaitForIoWork()) {
        ReapCompletions(false);
        RefillUntilTargetQd();
        ReapCompletions(true);
        RefillUntilTargetQd();
    }
}

bool SpillIoEngine::WaitForIoWork()
{
    std::unique_lock<std::mutex> lock(queueMutex_);
    queueCv_.wait(lock, [this] {
        return stopping_ || !readQueue_.empty() || !writeQueue_.empty() || InflightCountLocked() != 0;
    });
    if (stopping_ && readQueue_.empty() && writeQueue_.empty() && InflightCountLocked() == 0) {
        return false;
    }
    const auto now = std::chrono::steady_clock::now();
    if (now >= nextDeadline_) {
        nextDeadline_ = std::chrono::steady_clock::time_point::max();
        for (const auto &slot : inflightSlots_) {
            if (slot.awaitingCqe) {
                nextDeadline_ = std::min(nextDeadline_, slot.request->chunkDeadline);
            }
        }
    }
    if (now < nextDeadline_ && (!stopping_ || now < shutdownDeadline_)) {
        return true;
    }
    const bool shuttingDown = stopping_;
    lock.unlock();
    FailAllRequests(shuttingDown ? Status(K_INTERRUPTED, "Spill IO cancelled during shutdown")
                                 : Status(K_IO_ERROR, "Spill IO completion deadline expired"));
    return false;
}

void SpillIoEngine::ReapCompletions(bool waitForOne)
{
    if (waitForOne) {
        std::lock_guard<std::mutex> lock(queueMutex_);
        if (InflightCountLocked() == 0) {
            return;
        }
    }
    SpillIoBackend::Completion completion;
    bool available = true;
    Status rc = waitForOne ? ring_->WaitCompletion(completion, COMPLETION_POLL_TIMEOUT_MS, pendingWakeFd_)
                          : ring_->TryCompletion(completion, available);
    if (rc.GetCode() == StatusCode::K_TRY_AGAIN || (rc.IsOk() && !available)) {
        return;
    }
    if (rc.IsError()) {
        FailAllRequests(rc);
        return;
    }
    HandleCompletion(completion);
    for (uint32_t reaped = 1; reaped < options_.queueDepth; ++reaped) {
        rc = ring_->TryCompletion(completion, available);
        if (rc.IsOk() && !available) {
            break;
        }
        if (rc.IsError()) {
            FailAllRequests(rc);
            break;
        }
        HandleCompletion(completion);
    }
}

void SpillIoEngine::RefillUntilTargetQd()
{
    uint32_t prepared = 0;
    uint64_t readBytes = 0;
    uint64_t writeBytes = 0;
    for (auto *slot = TakeNextRequest(); slot != nullptr; slot = TakeNextRequest()) {
        Status rc = PrepareRequest(*slot);
        if (rc.IsError()) {
            CompleteSlot(*slot, rc);
            continue;
        }
        ++prepared;
        const auto &request = *slot->request;
        (request.type == RequestType::READ ? readBytes : writeBytes) += request.expectedCqeBytes;
    }
    if (prepared > 0) {
        Status rc = ring_->Submit();
        if (rc.IsError()) {
            FailAllRequests(rc);
        } else {
            refillSubmissions_.fetch_add(1, std::memory_order_relaxed);
            std::lock_guard<std::mutex> lock(queueMutex_);
            if (options_.measureQueueDepth) {
                UpdateInflightMetricsLocked(std::chrono::steady_clock::now());
            }
            submittedInflight_ += prepared;
            submittedReadBytes_ += readBytes;
            submittedWriteBytes_ += writeBytes;
        }
    }

}

SpillIoEngine::InflightSlot *SpillIoEngine::TakeNextRequest()
{
    if (!nextChunks_.empty()) {
        auto *slot = nextChunks_.back();
        nextChunks_.pop_back();
        return slot;
    }
    std::lock_guard<std::mutex> lock(queueMutex_);
    if (freeSlots_.empty() || (readQueue_.empty() && writeQueue_.empty())) {
        return nullptr;
    }
    bool takeRead = !readQueue_.empty() && readInflight_ < options_.readReservedDepth;
    if (!takeRead && !readQueue_.empty() && !writeQueue_.empty()) {
        if (readCredits_ == 0 && writeCredits_ == 0) {
            readCredits_ = options_.readWeight;
            writeCredits_ = options_.writeWeight;
        }
        takeRead = readCredits_ > 0;
    } else if (writeQueue_.empty()) {
        takeRead = true;
    }
    auto &queue = takeRead ? readQueue_ : writeQueue_;
    auto *slot = freeSlots_.back();
    freeSlots_.pop_back();
    slot->request = std::move(queue.front());
    queue.pop_front();
    if (takeRead) {
        if (readCredits_ > 0) {
            --readCredits_;
        }
    } else if (writeCredits_ > 0) {
        --writeCredits_;
    }
    return slot;
}

Status SpillIoEngine::PrepareRequest(InflightSlot &slot)
{
    const auto &request = slot.request;
    const uint64_t remaining = request->size - request->completedBytes;
    request->expectedCqeBytes = SpillIoUring::WriteChunkSize(remaining, options_.directAlignment);
    CHECK_FAIL_RETURN_STATUS(request->expectedCqeBytes > 0, K_INVALID, "Invalid spill IO request size");
    uint8_t *buffer = request->buffer.data.get() + request->completedBytes;
    const uint64_t offset = request->offset + request->completedBytes;
    auto operation = request->type == RequestType::READ ? SpillIoBackend::Operation::READ
                                                        : SpillIoBackend::Operation::WRITE;
    RETURN_IF_NOT_OK(ring_->Prepare(operation, request->fd, buffer, request->expectedCqeBytes, offset, &slot));
    std::lock_guard<std::mutex> lock(queueMutex_);
    const auto now = std::chrono::steady_clock::now();
    if (options_.measureQueueDepth) {
        UpdateInflightMetricsLocked(now);
    }
    request->chunkDeadline = now + options_.ioTimeout;
    nextDeadline_ = std::min(nextDeadline_, request->chunkDeadline);
    slot.awaitingCqe = true;
    if (request->type == RequestType::READ) {
        ++readInflight_;
    } else {
        ++writeInflight_;
    }
    return Status::OK();
}

void SpillIoEngine::RecordReadQdWindow()
{
    INJECT_POINT_NO_RETURN("worker.Spill.readQdWindow", [this](uint64_t first, uint64_t last) {
        static thread_local uint64_t readIndex = 0;
        ++readIndex;
        if (readIndex == first || readIndex == last) {
            const auto s = GetSnapshot();
            LOG(INFO) << "SpillReadQdWindow index=" << readIndex << " area_ns=" << s.inflightAreaNs
                      << " observed_ns=" << s.inflightObservedNs << " full_ns=" << s.qdFullNs
                      << " inflight=" << s.readInflight << " pending=" << s.pendingRead
                      << " completion_pending=" << s.completionPending << " read_cqe_bytes=" << s.readCqeBytes
                      << " engine_id=" << id_ << " submitted_area_ns=" << s.submittedAreaNs
                      << " submitted_full_ns=" << s.submittedFullNs << " submitted_inflight=" << s.submittedInflight;
        }
    });
}

void SpillIoEngine::HandleCompletion(const SpillIoBackend::Completion &completion)
{
    if (completion.operation == SpillIoBackend::Operation::READ) {
        RecordReadQdWindow();
    }
    auto *slot = static_cast<InflightSlot *>(completion.context);
    if (slot == nullptr || !slot->awaitingCqe) {
        return;
    }
    const auto &request = slot->request;
    {
        std::lock_guard<std::mutex> lock(queueMutex_);
        if (options_.measureQueueDepth) {
            UpdateInflightMetricsLocked(std::chrono::steady_clock::now());
        }
        slot->awaitingCqe = false;
        --submittedInflight_;
        if (request->type == RequestType::READ) {
            --readInflight_;
        } else {
            --writeInflight_;
        }
    }
    auto &cqes = request->type == RequestType::READ ? readCqes_ : writeCqes_;
    auto &bytes = request->type == RequestType::READ ? readCqeBytes_ : writeCqeBytes_;
    cqes.fetch_add(1, std::memory_order_relaxed);
    if (completion.result > 0) {
        bytes.fetch_add(static_cast<uint32_t>(completion.result), std::memory_order_relaxed);
    }
    if (completion.result != static_cast<int32_t>(request->expectedCqeBytes)) {
        auto code = completion.result < 0 ? StrErr(-completion.result) : "short IO";
        Status rc(K_IO_ERROR,
                  FormatString("Spill %s CQE expected %u bytes but returned %d: %s",
                               request->type == RequestType::READ ? "read" : "write", request->expectedCqeBytes,
                               completion.result, code));
        request->type == RequestType::READ ? readErrors_.fetch_add(1, std::memory_order_relaxed)
                                           : writeErrors_.fetch_add(1, std::memory_order_relaxed);
        CompleteSlot(*slot, rc);
        return;
    }
    request->completedBytes += request->expectedCqeBytes;
    if (request->completedBytes == request->size) {
        RecordCompletedRequestMetrics(*request);
        CompleteSlot(*slot, Status::OK());
        return;
    }
    nextChunks_.push_back(slot);
}

void SpillIoEngine::CompleteSlot(InflightSlot &slot, const Status &rc)
{
    CompleteRequest(std::move(slot.request), rc);
    freeSlots_.push_back(&slot);
}

void SpillIoEngine::RecordCompletedRequestMetrics(const Request &request)
{
    request.type == RequestType::READ ? readOps_.fetch_add(1, std::memory_order_relaxed)
                                      : writeOps_.fetch_add(1, std::memory_order_relaxed);
}

void SpillIoEngine::CompleteRequest(std::shared_ptr<Request> request, const Status &rc)
{
    request->result = rc;
    {
        std::lock_guard<std::mutex> lock(completionMutex_);
        completionPendingBytes_ += request->size;
        completionQueue_[completionTail_] = std::move(request);
        completionTail_ = (completionTail_ + 1) % completionQueue_.size();
        ++completionCount_;
    }
    completionCv_.notify_one();
}

void SpillIoEngine::CompletionLoop()
{
    while (auto request = TakeNextCompletion()) {
        Raii release([this, size = request->size] {
            {
                std::lock_guard<std::mutex> lock(completionMutex_);
                --completionProcessing_;
                completionProcessingBytes_ -= size;
            }
            std::shared_ptr<SpillReadEvent> wake;
            {
                std::lock_guard<std::mutex> lock(queueMutex_);
                --outstandingRequests_;
                outstandingBytes_ -= size;
                wake = std::move(capacityChanged_);
            }
            queueCv_.notify_all();
            if (wake) {
                wake->Notify();
            }
        });
        try {
            request->callback(std::move(request->result));
        } catch (const std::exception &error) {
            LOG(ERROR) << "Spill IO engine " << id_ << " completion callback threw: " << error.what();
        } catch (...) {
            LOG(ERROR) << "Spill IO engine " << id_ << " completion callback threw an unknown exception";
        }
        request->callback = nullptr;
    }
}

std::shared_ptr<SpillIoEngine::Request> SpillIoEngine::TakeNextCompletion()
{
    std::unique_lock<std::mutex> lock(completionMutex_);
    completionCv_.wait(lock, [this] { return completionStopping_ || completionCount_ > 0; });
    if (completionCount_ == 0) {
        return nullptr;
    }
    auto request = std::move(completionQueue_[completionHead_]);
    completionHead_ = (completionHead_ + 1) % completionQueue_.size();
    --completionCount_;
    completionPendingBytes_ -= request->size;
    ++completionProcessing_;
    completionProcessingBytes_ += request->size;
    return request;
}

SpillIoEngine::RetiredRing::~RetiredRing()
{
    for (int fd : descriptors) {
        (void)close(fd);
    }
    for (const auto &pin : pins) {
        if (pin.record != nullptr) {
            pin.record->readers.fetch_sub(1, std::memory_order_release);
        }
    }
}

void SpillIoEngine::RetireFailedRing()
{
    auto &retired = *retirement_;
    for (auto &slot : inflightSlots_) {
        if (!slot.awaitingCqe) {
            continue;
        }
        const auto &request = *slot.request;
        auto operation = request.type == RequestType::READ ? SpillIoBackend::Operation::READ
                                                            : SpillIoBackend::Operation::WRITE;
        retired.targets.push_back({ &slot, operation });
        retired.pins.push_back(request.buffer);
        int duplicate = fcntl(request.fd, F_DUPFD_CLOEXEC, 0);
        if (duplicate >= 0) {
            retired.descriptors.emplace_back(duplicate);
        } else {
            LOG(ERROR) << "Cannot duplicate quarantined spill descriptor: " << StrErr(errno);
        }
        if (request.buffer.record != nullptr) {
            request.buffer.record->readers.fetch_add(1, std::memory_order_acq_rel);
        }
    }
    if (retired.targets.empty()) {
        quarantined_->store(false, std::memory_order_release);
        return;
    }
    retired.backend = ring_;
    // CQE user_data is an opaque slot address. Preserve slot addresses as well as the buffers and file extents.
    for (auto &slot : inflightSlots_) {
        slot.request.reset();
    }
    retired.slots = std::move(inflightSlots_);
    auto drained = retired.drained.get_future();
    auto *state = retirement_.release();
    try {
        std::thread([state, quarantine = quarantined_] {
            try {
                state->backend->CancelAndDrain(state->targets);
                state->backend->Shutdown();
            } catch (...) {
                LOG(ERROR) << "Spill ring drain threw; retaining kernel resources";
                return;
            }
            // The engine may already be gone. Release all pins before publishing synchronous fallback.
            auto completion = std::move(state->drained);
            delete state;
            quarantine->store(false, std::memory_order_release);
            completion.set_value();
        }).detach();
    } catch (const std::system_error &e) {
        LOG(ERROR) << "Cannot start spill ring reaper; retaining quarantined ring resources: " << e.what();
        return;
    }
    if (drained.wait_for(SHUTDOWN_DRAIN_GRACE) == std::future_status::timeout) {
        LOG(ERROR) << "Spill engine " << id_ << " quarantined while awaiting terminal CQEs";
    }
}

void SpillIoEngine::FailAllRequests(const Status &rc)
{
    quarantined_->store(true, std::memory_order_release);
    healthy_.store(false, std::memory_order_release);
    std::shared_ptr<SpillReadEvent> wake;
    {
        std::lock_guard<std::mutex> lock(queueMutex_);
        accepting_ = false;
        stopping_ = true;
        wake = std::move(capacityChanged_);
    }
    queueCv_.notify_all();
    if (wake) {
        wake->Notify();
    }
    auto fail = [this, &rc](std::shared_ptr<Request> request) {
        (request->type == RequestType::READ ? readErrors_ : writeErrors_).fetch_add(1, std::memory_order_relaxed);
        CompleteRequest(std::move(request), rc);
    };
    for (auto *queue : { &readQueue_, &writeQueue_ }) {
        std::unique_lock<std::mutex> lock(queueMutex_);
        while (!queue->empty()) {
            auto request = std::move(queue->front());
            queue->pop_front();
            lock.unlock();
            fail(std::move(request));
            lock.lock();
        }
    }
    for (auto &slot : inflightSlots_) {
        if (slot.request != nullptr) {
            failedRequests_.push_back(slot.request);
        }
    }
    RetireFailedRing();
    {
        std::lock_guard<std::mutex> lock(queueMutex_);
        if (options_.measureQueueDepth) {
            UpdateInflightMetricsLocked(std::chrono::steady_clock::now());
        }
        submittedInflight_ = 0;
        readInflight_ = 0;
        writeInflight_ = 0;
    }
    nextChunks_.clear();
    for (auto &request : failedRequests_) {
        fail(std::move(request));
    }
    failedRequests_.clear();
    for (auto &slot : inflightSlots_) {
        slot.request.reset();
        slot.awaitingCqe = false;
    }
}

void SpillIoEngine::ShutdownAndDrain()
{
    std::lock_guard<std::mutex> shutdownLock(shutdownMutex_);
    shutdownRequested_.store(true, std::memory_order_release);
    readBuffers_.Stop();
    healthy_.store(false, std::memory_order_release);
    std::shared_ptr<SpillReadEvent> wake;
    {
        std::lock_guard<std::mutex> lock(queueMutex_);
        if (!accepting_ && !eventThread_.joinable()) {
            return;
        }
        accepting_ = false;
        stopping_ = true;
        wake = std::move(capacityChanged_);
        shutdownDeadline_ = std::chrono::steady_clock::now() + SHUTDOWN_DRAIN_GRACE;
        if (pendingWakeFd_ >= 0) {
            NotifyPendingRequestLocked();
        }
    }
    queueCv_.notify_all();
    if (wake) {
        wake->Notify();
    }
    if (eventThread_.joinable()) {
        eventThread_.join();
    }
    {
        std::lock_guard<std::mutex> lock(completionMutex_);
        completionStopping_ = true;
    }
    completionCv_.notify_all();
    for (auto &thread : completionThreads_) {
        if (thread.joinable()) {
            thread.join();
        }
    }
    completionThreads_.clear();
    if (retirement_ != nullptr) {
        ring_->Shutdown();
    }
    std::lock_guard<std::mutex> lock(queueMutex_);
    if (pendingWakeFd_ >= 0) {
        if (close(pendingWakeFd_) < 0) {
            const int error = errno;
            LOG(WARNING) << "Close spill notification eventfd failed: " << StrErr(error);
        }
        pendingWakeFd_ = -1;
    }
}

SpillIoEngineSnapshot SpillIoEngine::GetSnapshot() const
{
    SpillIoEngineSnapshot snapshot;
    snapshot.readOps = readOps_.load(std::memory_order_relaxed);
    snapshot.readCqes = readCqes_.load(std::memory_order_relaxed);
    snapshot.writeCqes = writeCqes_.load(std::memory_order_relaxed);
    snapshot.readCqeBytes = readCqeBytes_.load(std::memory_order_relaxed);
    snapshot.writeOps = writeOps_.load(std::memory_order_relaxed);
    snapshot.writeCqeBytes = writeCqeBytes_.load(std::memory_order_relaxed);
    snapshot.readErrors = readErrors_.load(std::memory_order_relaxed);
    snapshot.writeErrors = writeErrors_.load(std::memory_order_relaxed);
    snapshot.refillSubmissions = refillSubmissions_.load(std::memory_order_relaxed);
    SnapshotQueues(snapshot);
    {
        std::lock_guard<std::mutex> lock(completionMutex_);
        snapshot.completionPending = completionCount_ + completionProcessing_;
        snapshot.completionPendingBytes = completionPendingBytes_ + completionProcessingBytes_;
    }
    return snapshot;
}

void SpillIoEngine::SnapshotQueues(SpillIoEngineSnapshot &snapshot) const
{
    std::lock_guard<std::mutex> lock(queueMutex_);
    snapshot.pendingRead = readQueue_.size();
    snapshot.readAdmittedBytes = readAdmittedBytes_;
    snapshot.writeAdmittedBytes = writeAdmittedBytes_;
    snapshot.pendingWrite = writeQueue_.size();
    snapshot.readInflight = readInflight_;
    snapshot.writeInflight = writeInflight_;
    snapshot.outstandingBytes = outstandingBytes_;
    snapshot.bounceBufferBytes = readBuffers_.Used();
    const auto now = options_.measureQueueDepth ? std::chrono::steady_clock::now() : lastInflightChange_;
    const uint64_t elapsedNs = static_cast<uint64_t>(
        std::chrono::duration_cast<std::chrono::nanoseconds>(now - lastInflightChange_).count());
    snapshot.inflightAreaNs = inflightAreaNs_ + InflightCountLocked() * elapsedNs;
    snapshot.inflightObservedNs = inflightObservedNs_ + elapsedNs;
    snapshot.maxInflight = std::max<uint64_t>(maxInflight_, InflightCountLocked());
    snapshot.qdFullNs = qdFullNs_ + (InflightCountLocked() >= options_.queueDepth ? elapsedNs : 0);
    snapshot.qdZeroNs = qdZeroNs_ + (InflightCountLocked() == 0 ? elapsedNs : 0);
    snapshot.submittedInflight = submittedInflight_;
    snapshot.submittedAreaNs = submittedAreaNs_ + submittedInflight_ * elapsedNs;
    snapshot.submittedZeroNs = submittedZeroNs_ + (submittedInflight_ == 0 ? elapsedNs : 0);
    snapshot.submittedFullNs = submittedFullNs_ + (submittedInflight_ >= options_.queueDepth ? elapsedNs : 0);
    snapshot.submittedReadBytes = submittedReadBytes_;
    snapshot.submittedWriteBytes = submittedWriteBytes_;
}

uint32_t SpillIoEngine::Id() const
{
    return id_;
}

bool SpillIoEngine::IsHealthy() const
{
    return healthy_.load(std::memory_order_acquire);
}

void SpillIoEngine::ResetStatistics()
{
    {
        std::unique_lock<std::mutex> lock(queueMutex_);
        queueCv_.wait(lock, [this] { return outstandingRequests_ == 0; });
        ResetQueueStatisticsLocked();
    }
    readOps_.store(0, std::memory_order_relaxed);
    readCqes_.store(0, std::memory_order_relaxed);
    writeCqes_.store(0, std::memory_order_relaxed);
    readCqeBytes_.store(0, std::memory_order_relaxed);
    writeOps_.store(0, std::memory_order_relaxed);
    writeCqeBytes_.store(0, std::memory_order_relaxed);
    readErrors_.store(0, std::memory_order_relaxed);
    writeErrors_.store(0, std::memory_order_relaxed);
    refillSubmissions_.store(0, std::memory_order_relaxed);
}

void SpillIoEngine::ResetQueueStatisticsLocked()
{
    readAdmittedBytes_ = 0;
    writeAdmittedBytes_ = 0;
    inflightAreaNs_ = 0;
    inflightObservedNs_ = 0;
    qdZeroNs_ = 0;
    maxInflight_ = 0;
    qdFullNs_ = 0;
    submittedAreaNs_ = 0;
    submittedZeroNs_ = 0;
    submittedFullNs_ = 0;
    submittedReadBytes_ = 0;
    submittedWriteBytes_ = 0;
    lastInflightChange_ = std::chrono::steady_clock::now();
}

void SpillIoEngine::UpdateInflightMetricsLocked(std::chrono::steady_clock::time_point now)
{
    const uint64_t elapsedNs = static_cast<uint64_t>(
        std::chrono::duration_cast<std::chrono::nanoseconds>(now - lastInflightChange_).count());
    inflightAreaNs_ += InflightCountLocked() * elapsedNs;
    inflightObservedNs_ += elapsedNs;
    submittedAreaNs_ += submittedInflight_ * elapsedNs;
    submittedZeroNs_ += submittedInflight_ == 0 ? elapsedNs : 0;
    submittedFullNs_ += submittedInflight_ >= options_.queueDepth ? elapsedNs : 0;
    if (InflightCountLocked() == 0) {
        qdZeroNs_ += elapsedNs;
    }
    if (InflightCountLocked() >= options_.queueDepth) {
        qdFullNs_ += elapsedNs;
    }
    maxInflight_ = std::max<uint64_t>(maxInflight_, InflightCountLocked());
    lastInflightChange_ = now;
    if (now >= nextDepthReport_) {
        nextDepthReport_ = now + std::chrono::seconds(1);
        LOG(INFO) << "SpillDepthSample engine=" << id_ << " submitted=" << submittedInflight_
                  << " area_ns=" << submittedAreaNs_ << " read_cqes=" << readCqes_.load(std::memory_order_relaxed)
                  << " write_cqes=" << writeCqes_.load(std::memory_order_relaxed);
    }
}

}  // namespace object_cache
}  // namespace datasystem
