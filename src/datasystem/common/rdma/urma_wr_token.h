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

#ifndef DATASYSTEM_COMMON_RDMA_URMA_WR_TOKEN_H
#define DATASYSTEM_COMMON_RDMA_URMA_WR_TOKEN_H

#include <chrono>
#include <memory>

#include "datasystem/utils/status.h"

namespace datasystem {
class WrToken {
public:
    WrToken() = default;
    ~WrToken();
    WrToken(const WrToken &) = delete;
    WrToken &operator=(const WrToken &) = delete;
    WrToken(WrToken &&other) noexcept;
    WrToken &operator=(WrToken &&other) noexcept;
    void Reset();
    WrToken TakeOne();
    explicit operator bool() const
    {
        return count_ != 0;
    }

private:
    friend class WrTokenBucket;
    struct State;
    std::shared_ptr<State> state_;
    uint32_t count_ = 0;
};

class WrTokenBucket {
public:
    struct Snapshot {
        uint32_t capacity;
        uint32_t outstanding;
        uint32_t peak;
        size_t waiting;
    };
    Snapshot GetSnapshot() const;
    bool Owns(const WrToken &token, uint32_t count) const;
    explicit WrTokenBucket(uint32_t capacity);
    ~WrTokenBucket();
    WrTokenBucket(const WrTokenBucket &) = delete;
    WrTokenBucket &operator=(const WrTokenBucket &) = delete;

    Status Acquire(uint32_t count, uint64_t waitUs, std::chrono::steady_clock::time_point deadline, WrToken &token,
                   uint64_t &waitedUs);
    uint32_t Outstanding() const;
    uint32_t Capacity() const;
    size_t WaitingCount() const;
    void Close();

private:
    std::shared_ptr<WrToken::State> state_;
};

class WrTokenLedger {
public:
    WrTokenLedger();
    ~WrTokenLedger();
    WrTokenLedger(const WrTokenLedger &) = delete;
    WrTokenLedger &operator=(const WrTokenLedger &) = delete;
    Status Track(uint64_t requestId, WrToken token, std::chrono::steady_clock::time_point now,
                 std::shared_ptr<void> localBufferOwner = {});
    bool Complete(uint64_t requestId);
    bool HasExpired(std::chrono::steady_clock::time_point now, std::chrono::milliseconds timeout) const;
    // Atomic expiry decision: observedEpoch reports the ledger removal epoch at decision time. A
    // caller acting on the decision later must re-check RemovalEpoch; a different epoch means some
    // completion already removed the evidence the decision was based on.
    bool HasExpiredSnapshot(std::chrono::steady_clock::time_point now, std::chrono::milliseconds timeout,
                            uint64_t &observedEpoch) const;
    uint64_t RemovalEpoch() const;
    void ReleaseAfterQuiescence();

private:
    struct State;
    std::unique_ptr<State> state_;
};
}  // namespace datasystem
#endif
