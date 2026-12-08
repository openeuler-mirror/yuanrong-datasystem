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

#ifndef DATASYSTEM_WORKER_OBJECT_CACHE_SPILL_IO_URING_H
#define DATASYSTEM_WORKER_OBJECT_CACHE_SPILL_IO_URING_H

#include <cstddef>
#include <cstdint>
#include <vector>

#include <linux/io_uring.h>

#include "datasystem/utils/status.h"

namespace datasystem {
namespace object_cache {

class SpillIoBackend {
public:
    enum class Operation : uint8_t { WRITE = 0, READ = 1 };

    struct Completion {
        void *context = nullptr;
        int32_t result = 0;
        Operation operation = Operation::WRITE;
    };

    struct CancelTarget {
        void *context;
        Operation operation;
    };

    virtual ~SpillIoBackend() = default;
    virtual Status Init(uint32_t depth) = 0;
    virtual void Shutdown() = 0;
    virtual Status Prepare(Operation operation, int fd, void *buffer, uint32_t size, uint64_t offset,
                           void *context) = 0;
    virtual Status Submit() = 0;
    virtual Status WaitCompletion(Completion &completion, int timeoutMs, int pendingWakeFd) = 0;
    virtual Status TryCompletion(Completion &completion, bool &available) = 0;
    // Returns only after the backend can no longer access any submitted buffer or file range.
    virtual void CancelAndDrain(const std::vector<CancelTarget> &targets) = 0;
};

class SpillIoUring final : public SpillIoBackend {
public:
    SpillIoUring() = default;
    ~SpillIoUring() override;
    SpillIoUring(const SpillIoUring &) = delete;
    SpillIoUring &operator=(const SpillIoUring &) = delete;

    Status Init(uint32_t depth) override;
    void Shutdown() override;
    bool IsInitialized() const;
    uint32_t Depth() const;
    uint32_t PendingSubmissions() const;

    Status Prepare(Operation operation, int fd, void *buffer, uint32_t size, uint64_t offset, void *context) override;
    Status Submit() override;
    Status WaitCompletion(Completion &completion, int timeoutMs, int pendingWakeFd = -1) override;
    Status TryCompletion(Completion &completion, bool &available) override;
    void CancelAndDrain(const std::vector<CancelTarget> &targets) override;

    static uint32_t WriteChunkSize(uint64_t remaining, uint32_t alignment);

private:
    Status MapRings(const io_uring_params &params);
    void BindRingOffsets(const io_uring_params &params);
    Status SubmitPrepared();
    void DrainOriginalCompletions(uint32_t remaining);
    Status PrepareSqe(io_uring_sqe *&sqe);
    Status ConsumeCompletion(Completion &completion);

    int ringFd_ = -1;
    uint32_t depth_ = 0;
    void *sqRing_ = nullptr;
    void *cqRing_ = nullptr;
    io_uring_sqe *sqes_ = nullptr;
    size_t sqRingSize_ = 0;
    size_t cqRingSize_ = 0;
    size_t sqesSize_ = 0;

    uint32_t *sqHead_ = nullptr;
    uint32_t *sqTail_ = nullptr;
    uint32_t *sqMask_ = nullptr;
    uint32_t *sqEntries_ = nullptr;
    uint32_t *sqArray_ = nullptr;
    uint32_t *cqHead_ = nullptr;
    uint32_t *cqTail_ = nullptr;
    uint32_t *cqMask_ = nullptr;
    io_uring_cqe *cqes_ = nullptr;

    uint32_t preparedHead_ = 0;
    uint32_t preparedTail_ = 0;
};

}  // namespace object_cache
}  // namespace datasystem
#endif
