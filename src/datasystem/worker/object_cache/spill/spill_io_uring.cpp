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

#include "datasystem/worker/object_cache/spill/spill_io_uring.h"

#include <algorithm>
#include <cerrno>
#include <chrono>
#include <cstring>
#include <limits>
#include <poll.h>
#include <sys/mman.h>
#include <sys/syscall.h>
#include <thread>
#include <unistd.h>

#include <linux/io_uring.h>

#include "datasystem/common/inject/inject_point.h"
#include "datasystem/common/log/log.h"
#include "datasystem/common/util/format.h"
#include "datasystem/common/util/status_helper.h"
#include "datasystem/common/util/strings_util.h"

namespace datasystem {
namespace object_cache {
namespace {
constexpr uint64_t READ_CONTEXT_TAG = 1;
constexpr int DRAIN_LOG_INTERVAL = 100;
constexpr auto DRAIN_RETRY_DELAY = std::chrono::milliseconds(10);

template <typename T>
T *RingOffset(uint8_t *base, uint32_t offset)
{
    void *field = base + offset;
    return static_cast<T *>(field);
}
}  // namespace

SpillIoUring::~SpillIoUring()
{
    Shutdown();
}

Status SpillIoUring::Init(uint32_t depth)
{
    INJECT_POINT("worker.Spill.IoUringInitError");
    CHECK_FAIL_RETURN_STATUS(ringFd_ < 0, K_RUNTIME_ERROR, "spill io_uring is already initialized");
    io_uring_params params{};
    ringFd_ = static_cast<int>(syscall(__NR_io_uring_setup, depth, &params));
    if (ringFd_ < 0) {
        return Status(K_RUNTIME_ERROR, FormatString("io_uring_setup(depth=%u) failed: %s", depth, StrErr(errno)));
    }

    Status rc = MapRings(params);
    if (rc.IsError()) {
        Shutdown();
        return rc;
    }
    BindRingOffsets(params);
    preparedHead_ = 0;
    preparedTail_ = 0;
    depth_ = params.sq_entries;
    return Status::OK();
}

Status SpillIoUring::MapRings(const io_uring_params &params)
{
    sqRingSize_ = params.sq_off.array + params.sq_entries * sizeof(uint32_t);
    cqRingSize_ = params.cq_off.cqes + params.cq_entries * sizeof(io_uring_cqe);
    if ((params.features & IORING_FEAT_SINGLE_MMAP) != 0) {
        sqRingSize_ = std::max(sqRingSize_, cqRingSize_);
        cqRingSize_ = sqRingSize_;
    }
    sqRing_ =
        mmap(nullptr, sqRingSize_, PROT_READ | PROT_WRITE, MAP_SHARED | MAP_POPULATE, ringFd_, IORING_OFF_SQ_RING);
    if (sqRing_ == MAP_FAILED) {
        sqRing_ = nullptr;
        return Status(K_RUNTIME_ERROR, FormatString("mmap io_uring SQ failed: %s", StrErr(errno)));
    }
    if ((params.features & IORING_FEAT_SINGLE_MMAP) != 0) {
        cqRing_ = sqRing_;
    } else {
        cqRing_ =
            mmap(nullptr, cqRingSize_, PROT_READ | PROT_WRITE, MAP_SHARED | MAP_POPULATE, ringFd_, IORING_OFF_CQ_RING);
        if (cqRing_ == MAP_FAILED) {
            cqRing_ = nullptr;
            return Status(K_RUNTIME_ERROR, FormatString("mmap io_uring CQ failed: %s", StrErr(errno)));
        }
    }
    sqesSize_ = params.sq_entries * sizeof(io_uring_sqe);
    sqes_ = static_cast<io_uring_sqe *>(
        mmap(nullptr, sqesSize_, PROT_READ | PROT_WRITE, MAP_SHARED | MAP_POPULATE, ringFd_, IORING_OFF_SQES));
    if (sqes_ == MAP_FAILED) {
        sqes_ = nullptr;
        return Status(K_RUNTIME_ERROR, FormatString("mmap io_uring SQEs failed: %s", StrErr(errno)));
    }
    return Status::OK();
}

void SpillIoUring::BindRingOffsets(const io_uring_params &params)
{
    auto *sqRing = static_cast<uint8_t *>(sqRing_);
    auto *cqRing = static_cast<uint8_t *>(cqRing_);
    sqHead_ = RingOffset<uint32_t>(sqRing, params.sq_off.head);
    sqTail_ = RingOffset<uint32_t>(sqRing, params.sq_off.tail);
    sqMask_ = RingOffset<uint32_t>(sqRing, params.sq_off.ring_mask);
    sqEntries_ = RingOffset<uint32_t>(sqRing, params.sq_off.ring_entries);
    sqArray_ = RingOffset<uint32_t>(sqRing, params.sq_off.array);
    cqHead_ = RingOffset<uint32_t>(cqRing, params.cq_off.head);
    cqTail_ = RingOffset<uint32_t>(cqRing, params.cq_off.tail);
    cqMask_ = RingOffset<uint32_t>(cqRing, params.cq_off.ring_mask);
    cqes_ = RingOffset<io_uring_cqe>(cqRing, params.cq_off.cqes);
}

void SpillIoUring::Shutdown()
{
    if (sqes_ != nullptr && munmap(sqes_, sqesSize_) < 0) {
        const int error = errno;
        LOG(WARNING) << "Spill io_uring unmap SQEs failed: " << StrErr(error);
    }
    if (cqRing_ != nullptr && cqRing_ != sqRing_ && munmap(cqRing_, cqRingSize_) < 0) {
        const int error = errno;
        LOG(WARNING) << "Spill io_uring unmap CQ failed: " << StrErr(error);
    }
    if (sqRing_ != nullptr && munmap(sqRing_, sqRingSize_) < 0) {
        const int error = errno;
        LOG(WARNING) << "Spill io_uring unmap SQ failed: " << StrErr(error);
    }
    // Linux may reuse the descriptor even if close reports an error, including EINTR.
    if (ringFd_ >= 0 && close(ringFd_) < 0) {
        const int error = errno;
        LOG(WARNING) << "Spill io_uring close ring failed: " << StrErr(error);
    }
    ringFd_ = -1;
    depth_ = 0;
    sqRing_ = nullptr;
    cqRing_ = nullptr;
    sqes_ = nullptr;
    sqHead_ = nullptr;
    sqTail_ = nullptr;
    sqMask_ = nullptr;
    sqEntries_ = nullptr;
    sqArray_ = nullptr;
    cqHead_ = nullptr;
    cqTail_ = nullptr;
    cqMask_ = nullptr;
    cqes_ = nullptr;
    preparedHead_ = 0;
    preparedTail_ = 0;
}

bool SpillIoUring::IsInitialized() const
{
    return ringFd_ >= 0;
}

uint32_t SpillIoUring::Depth() const
{
    return depth_;
}

uint32_t SpillIoUring::PendingSubmissions() const
{
    return preparedTail_ - preparedHead_;
}

Status SpillIoUring::PrepareSqe(io_uring_sqe *&sqe)
{
    CHECK_FAIL_RETURN_STATUS(IsInitialized(), K_RUNTIME_ERROR, "spill io_uring is not initialized");
    const uint32_t kernelHead = __atomic_load_n(sqHead_, __ATOMIC_ACQUIRE);
    CHECK_FAIL_RETURN_STATUS(preparedTail_ - kernelHead < *sqEntries_, K_TRY_AGAIN, "spill io_uring SQ is full");
    sqe = &sqes_[preparedTail_ & *sqMask_];
    std::memset(sqe, 0, sizeof(*sqe));
    ++preparedTail_;
    return Status::OK();
}

Status SpillIoUring::Prepare(Operation operation, int fd, void *buffer, uint32_t size, uint64_t offset, void *context)
{
    if (operation == Operation::READ) {
        INJECT_POINT("worker.Spill.IoUringReadError");
    } else {
        INJECT_POINT("worker.Spill.IoUringWriteError");
    }
    CHECK_FAIL_RETURN_STATUS(context != nullptr && (reinterpret_cast<uintptr_t>(context) & READ_CONTEXT_TAG) == 0,
                             K_INVALID, "Invalid spill io_uring request context");
    io_uring_sqe *sqe = nullptr;
    RETURN_IF_NOT_OK(PrepareSqe(sqe));
    sqe->opcode = operation == Operation::READ ? IORING_OP_READ : IORING_OP_WRITE;
    sqe->fd = fd;
    sqe->off = offset;
    sqe->addr = reinterpret_cast<uint64_t>(buffer);
    sqe->len = size;
    sqe->user_data = reinterpret_cast<uint64_t>(context) | (operation == Operation::READ ? READ_CONTEXT_TAG : 0);
    return Status::OK();
}

Status SpillIoUring::Submit()
{
    INJECT_POINT("worker.Spill.IoUringSubmitError");
    return SubmitPrepared();
}

Status SpillIoUring::SubmitPrepared()
{
    uint32_t remaining = preparedTail_ - preparedHead_;
    if (remaining == 0) {
        return Status::OK();
    }
    uint32_t kernelTail = __atomic_load_n(sqTail_, __ATOMIC_RELAXED);
    for (uint32_t index = preparedHead_; index != preparedTail_; ++index) {
        sqArray_[kernelTail++ & *sqMask_] = index & *sqMask_;
    }
    __atomic_store_n(sqTail_, kernelTail, __ATOMIC_RELEASE);
    preparedHead_ = preparedTail_;
    while (remaining > 0) {
        int submitted = static_cast<int>(syscall(__NR_io_uring_enter, ringFd_, remaining, 0, 0, nullptr, 0));
        if (submitted < 0 && errno == EINTR) {
            continue;
        }
        if (submitted < 0) {
            return Status(K_RUNTIME_ERROR, FormatString("io_uring_enter submit failed: %s", StrErr(errno)));
        }
        CHECK_FAIL_RETURN_STATUS(submitted > 0, K_RUNTIME_ERROR, "io_uring_enter submitted zero SQEs");
        remaining -= static_cast<uint32_t>(submitted);
    }
    return Status::OK();
}

void SpillIoUring::CancelAndDrain(const std::vector<CancelTarget> &targets)
{
    // This single-issuer ring has no SQPOLL. After enter returns, SQ head identifies exactly the consumed prefix.
    const uint32_t consumed = __atomic_load_n(sqHead_, __ATOMIC_ACQUIRE);
    const uint32_t remaining = consumed - __atomic_load_n(cqHead_, __ATOMIC_RELAXED);
    __atomic_store_n(sqTail_, consumed, __ATOMIC_RELEASE);
    preparedHead_ = preparedTail_ = consumed;
    if (remaining == 0) {
        return;
    }
    for (const auto &target : targets) {
        io_uring_sqe *sqe = nullptr;
        Status rc = PrepareSqe(sqe);
        if (rc.IsError()) {
            LOG(ERROR) << "Prepare spill io_uring cancellation failed: " << rc.ToString();
            break;
        }
        sqe->opcode = IORING_OP_ASYNC_CANCEL;
        sqe->fd = -1;
        sqe->addr = reinterpret_cast<uint64_t>(target.context)
                    | (target.operation == Operation::READ ? READ_CONTEXT_TAG : 0);
        INJECT_POINT_NO_RETURN("worker.Spill.CancelUnknownRequest", [&] { sqe->addr ^= 2; });
        // Zero is reserved for cancellation CQEs and never names an original request.
        sqe->user_data = 0;
    }
    auto submitCancellation = [this] {
        INJECT_POINT("worker.Spill.CancelSubmitFailure");
        return SubmitPrepared();
    };
    Status rc = submitCancellation();
    if (rc.IsError()) {
        LOG(ERROR) << "Submit spill io_uring cancellation failed: " << rc.ToString();
    }
    DrainOriginalCompletions(remaining);
}

void SpillIoUring::DrainOriginalCompletions(uint32_t remaining)
{
    while (remaining > 0) {
        const uint32_t head = __atomic_load_n(cqHead_, __ATOMIC_RELAXED);
        if (head != __atomic_load_n(cqTail_, __ATOMIC_ACQUIRE)) {
            const auto &completion = cqes_[head & *cqMask_];
            if (completion.user_data != 0) {
                --remaining;
            } else if (completion.res < 0) {
                LOG_EVERY_N(ERROR, DRAIN_LOG_INTERVAL) << "Spill cancellation CQE failed: " << StrErr(-completion.res);
            }
            __atomic_store_n(cqHead_, head + 1, __ATOMIC_RELEASE);
            continue;
        }
        if (syscall(__NR_io_uring_enter, ringFd_, 0, 1, IORING_ENTER_GETEVENTS, nullptr, 0) < 0 && errno != EINTR) {
            const int error = errno;
            LOG_EVERY_N(ERROR, DRAIN_LOG_INTERVAL) << "Await terminal spill CQE failed: " << StrErr(error);
            std::this_thread::sleep_for(DRAIN_RETRY_DELAY);
        }
    }
}

uint32_t SpillIoUring::WriteChunkSize(uint64_t remaining, uint32_t alignment)
{
    if (remaining == 0 || alignment == 0) {
        return 0;
    }
    const auto maxResult = static_cast<uint64_t>(std::numeric_limits<int32_t>::max());
    const uint64_t maxAlignedResult = maxResult - maxResult % alignment;
    return static_cast<uint32_t>(std::min(remaining, maxAlignedResult));
}

Status SpillIoUring::WaitCompletion(Completion &completion, int timeoutMs, int pendingWakeFd)
{
    INJECT_POINT("worker.Spill.IoUringWaitCompletionError");
    INJECT_POINT("worker.Spill.IoUringWaitCompletionTimeout");
    CHECK_FAIL_RETURN_STATUS(IsInitialized(), K_RUNTIME_ERROR, "spill io_uring is not initialized");
    if (__atomic_load_n(cqHead_, __ATOMIC_RELAXED) == __atomic_load_n(cqTail_, __ATOMIC_ACQUIRE)) {
        pollfd events[2]{};
        events[0].fd = ringFd_;
        events[0].events = POLLIN;
        events[1].fd = pendingWakeFd;
        events[1].events = POLLIN;
        int rc = poll(events, pendingWakeFd >= 0 ? 2 : 1, timeoutMs);
        if (rc < 0 && errno == EINTR) {
            RETURN_STATUS(K_TRY_AGAIN, "Spill completion poll interrupted");
        }
        if (rc < 0) {
            return Status(K_RUNTIME_ERROR, FormatString("poll spill io_uring failed: %s", StrErr(errno)));
        }
        CHECK_FAIL_RETURN_STATUS(rc > 0, K_TRY_AGAIN, "Timed out waiting for spill io_uring completion");
        CHECK_FAIL_RETURN_STATUS(((events[0].revents | events[1].revents) & (POLLERR | POLLHUP | POLLNVAL)) == 0,
                                 K_RUNTIME_ERROR, "Spill io_uring event poll failed");
        if ((events[1].revents & POLLIN) != 0) {
            uint64_t notification;
            ssize_t consumed;
            do {
                consumed = read(pendingWakeFd, &notification, sizeof(notification));
            } while (consumed < 0 && errno == EINTR);
            CHECK_FAIL_RETURN_STATUS(consumed >= 0 || errno == EAGAIN, K_RUNTIME_ERROR,
                                     "Read spill pending notification failed");
            RETURN_STATUS(K_TRY_AGAIN, "New spill requests are available");
        }
        bool available = false;
        RETURN_IF_NOT_OK(TryCompletion(completion, available));
        return available ? Status::OK() : Status(K_TRY_AGAIN, "Spill ring wake without CQE");
    }
    return ConsumeCompletion(completion);
}

Status SpillIoUring::TryCompletion(Completion &completion, bool &available)
{
    CHECK_FAIL_RETURN_STATUS(IsInitialized(), K_RUNTIME_ERROR, "spill io_uring is not initialized");
    available = __atomic_load_n(cqHead_, __ATOMIC_RELAXED) != __atomic_load_n(cqTail_, __ATOMIC_ACQUIRE);
    return available ? ConsumeCompletion(completion) : Status::OK();
}

Status SpillIoUring::ConsumeCompletion(Completion &completion)
{
    uint32_t head = __atomic_load_n(cqHead_, __ATOMIC_RELAXED);
    const io_uring_cqe &cqe = cqes_[head & *cqMask_];
    completion.operation = (cqe.user_data & READ_CONTEXT_TAG) == 0 ? Operation::WRITE : Operation::READ;
    completion.context = reinterpret_cast<void *>(cqe.user_data & ~READ_CONTEXT_TAG);
    completion.result = cqe.res;
    if (completion.operation == Operation::WRITE) {
        INJECT_POINT_NO_RETURN("worker.Spill.IoUringCompletionResult",
                               [&completion](int64_t result) { completion.result = static_cast<int32_t>(result); });
    } else {
        INJECT_POINT_NO_RETURN("worker.Spill.IoUringReadCompletionResult",
                               [&completion](int64_t result) { completion.result = static_cast<int32_t>(result); });
    }
    __atomic_store_n(cqHead_, head + 1, __ATOMIC_RELEASE);
    return Status::OK();
}

}  // namespace object_cache
}  // namespace datasystem
