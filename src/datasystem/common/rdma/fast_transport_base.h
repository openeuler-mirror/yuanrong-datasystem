/**
 * Copyright (c) Huawei Technologies Co., Ltd. 2025. All rights reserved.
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
 * Description: Base for Fast Transport.
 */

#ifndef DATASYSTEM_COMMON_FAST_TRANSPORT_BASE_H
#define DATASYSTEM_COMMON_FAST_TRANSPORT_BASE_H

#include <atomic>
#include <cstdint>
#include <functional>
#include <memory>
#include <optional>
#include <string>
#include <utility>
#include <vector>

#include "datasystem/common/rdma/urma_late_completion_observer.h"
#include "datasystem/utils/status.h"

namespace datasystem {
enum class ClientTransportProtocol : uint8_t;

struct UrmaWriteFailure {
    std::optional<int> providerStatus{};
    std::optional<int> cqeStatus{};
};

static constexpr int URMA_PORT_UNAVAILABLE_STATUS = 4;
static constexpr int URMA_REMOTE_ACK_TIMEOUT_STATUS = 9;
/** @brief Fixed number of arenas in the UB transport memory pool. */
static constexpr uint32_t UB_TRANSPORT_ARENA_NUM = 4;
/** @brief Fixed source-chip inflight-WR difference threshold published by new Workers. */
static constexpr uint32_t UB_NUMA_INFLIGHT_WR_DIFF_THRESHOLD = 15;
/** @brief Fixed number of URMA completion records polled per call. */
static constexpr uint32_t URMA_COMPLETION_POLL_BATCH_SIZE = 16;
/** @brief Fixed retiring-or-pending send-lane headroom above the active pool. */
static constexpr uint32_t URMA_SEND_LANE_REFILL_HEADROOM = 200;
/** @brief Largest URMA write kept in one target chunk when the device allows it. */
static constexpr uint64_t URMA_WRITE_BALANCE_THRESHOLD_BYTES = 4ULL * 1024ULL * 1024ULL;

/**
 * @brief Register fast transport memory (as segment).
 * @param[in] segAddress Starting address of the segment.
 * @param[in] segSize Size of the segment.
 * @return Status of the call.
 */
Status RegisterFastTransportMemory(void *segAddress, const uint64_t &segSize);

/**
 * @brief Register host side memory (shared memory) to NPU device as segment.
 * @param[in] data The memory address.
 * @param[in] dataSize The size of the memory segment.
 * @return Status of the call.
 */
Status RegisterHostMemory(void *segAddress, const uint64_t &segSize);

/**
 * @brief Check if fast transport is enabled.
 * @return True if fast transport logic is compiled and the flag is set, else false.
 */
bool IsFastTransportEnabled();

/**
 * @brief Whether the process uses the RoCE RemoteH2D backend.
 * @return true if remote H2D is enabled.
 */
bool IsRemoteH2DEnabled();

/**
 * @brief Check if URMA is enabled.
 * @return True if URMA logic is compiled and the flag is set, else false.
 */
bool IsUrmaEnabled();

/** @brief Mark that a client handshake requested process-local URMA initialization. */
void RequestClientUrmaRuntime();

Status ConfigureClientTransportProtocols(const std::vector<ClientTransportProtocol> &protocols);
bool HasClientTransportPolicy();
void SetWorkerTransportRole();
bool ClientPrefersUrma();
// Routing may skip URMA after explicit local initialization failure only if TCP is listed.
bool ShouldTryClientUrma(bool includeLegacyUrma = true);
void PublishClientUrmaInitResult(bool ready = true);
bool ClientAllowsTcp();
enum class TransportMode : uint8_t { UNKNOWN, TCP, UB };

class EndpointTransportState {
public:
    explicit EndpointTransportState(std::string incarnation = {}) : incarnation(std::move(incarnation))
    {
    }

    TransportMode Mode() const
    {
        return static_cast<TransportMode>(result_.load(std::memory_order_acquire) & MODE_MASK);
    }

    uint64_t BeginExchange()
    {
        return nextExchange_.fetch_add(1, std::memory_order_relaxed) + 1;
    }

    void Publish(uint64_t exchange, TransportMode mode)
    {
        auto previous = result_.load(std::memory_order_relaxed);
        const auto result = (exchange << MODE_BITS) | static_cast<uint8_t>(mode);
        while ((previous >> MODE_BITS) < exchange
               && !result_.compare_exchange_weak(previous, result, std::memory_order_release,
                                                 std::memory_order_relaxed)) {
        }
    }

    const std::string incarnation;

private:
    static constexpr uint8_t MODE_BITS = 2;
    static constexpr uint64_t MODE_MASK = (1ULL << MODE_BITS) - 1;

    std::atomic<uint64_t> nextExchange_{ 0 };
    std::atomic<uint64_t> result_{ 0 };
};

// Registration replaces the state even when the Worker address stays the same.
class EndpointTransportStateSource {
public:
    std::shared_ptr<EndpointTransportState> GetEndpointTransportState() const
    {
        return std::atomic_load(&endpointTransportState_);
    }

protected:
    TransportMode NetworkTransportMode() const
    {
        auto state = GetEndpointTransportState();
        return state == nullptr ? TransportMode::UNKNOWN : state->Mode();
    }

    std::shared_ptr<EndpointTransportState> endpointTransportState_;
};

/**
 * @brief Decide whether a worker registration requires process-local URMA initialization.
 * @param[in] workerUbEnabled Whether the worker advertises process-wide UB capability.
 * @param[in] clientMayAccessNonBoundWorker Whether the client may access a worker beyond the bound endpoint.
 * @param[in] endpointUsesUb Whether the registered endpoint itself uses UB.
 * @return True only when UB is both available and needed by this client process.
 */
bool ShouldRequestClientUrmaRuntime(bool workerUbEnabled, bool clientMayAccessNonBoundWorker,
                                    bool endpointUsesUb);

/** @brief Return whether URMA is configured at startup or requested by a client handshake. */
bool IsUrmaRuntimeConfigured();

/**
 * @brief Check if Ucp is enabled.
 * @return True if Ucp logic is compiled and the flag is set, else false.
 */
bool IsUcpEnabled();

/**
 * @brief Check we should register whole arena upfront
 * @return True if flag is set, else false
 */
bool IsRegisterWholeArenaEnabled();

/**
 * @brief Check whether UB numa affinity optimization is enabled.
 * @return True if the fixed or negotiated policy, URMA, and whole-arena registration are all enabled.
 */
bool IsUbNumaAffinityEnabled();

/**
 * @brief Check whether an arena should build its UB NUMA range table during transport initialization.
 * @return True if URMA is configured, UB NUMA affinity is enabled, and whole-arena registration is enabled.
 */
bool ShouldBuildUbNumaRangeTable();

/**
 * @brief Check if the whole arena needs to be registered.
 * @return True if the whole arena needs to be registered, else false.
 */
bool NeedRegisterWholeArena();

/**
 * @brief Wait for the event of urma_write/ucp_put_nbx finish.
 * @param[in] keys The request ids to wait for events.
 * @param[in] remainingTime The callback to calculate remaining time.
 * @param[in] errorHandler The error handling callback.
 * @return Status of the call.
 */
Status WaitFastTransportEvent(std::vector<uint64_t> &keys, std::function<int64_t(void)> remainingTime,
                              std::function<Status(Status &)> errorHandler);
Status WaitFastTransportEventWithFailure(std::vector<uint64_t> &keys, std::function<int64_t(void)> remainingTime,
                                         std::function<Status(Status &)> errorHandler, UrmaWriteFailure *failure);
}  // namespace datasystem
#endif  // DATASYSTEM_COMMON_FAST_TRANSPORT_BASE_H
