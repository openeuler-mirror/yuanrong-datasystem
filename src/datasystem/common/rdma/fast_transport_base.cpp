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

#include "datasystem/utils/status.h"

#include <atomic>
#include <utility>

#include "datasystem/common/flags/common_flags.h"
#include "datasystem/common/rdma/fast_transport_base.h"
#include "datasystem/common/util/status_helper.h"
#include "datasystem/utils/connection.h"

#ifdef USE_URMA
#include "datasystem/common/rdma/urma_manager.h"
#endif
#ifdef USE_RDMA
#include "datasystem/common/rdma/ucp_manager.h"
#endif

namespace datasystem {
// Retain the preprocessor result in stripped client and worker ELFs for package verification.
[[gnu::used]] static const char BUILD_FEATURES[] =
    "DS_BUILD_V1=cpu"
#ifdef USE_URMA_MOCK
    ",mock"
#elif defined(USE_URMA)
    ",cpu:ub"
#endif
#ifdef USE_RDMA
    ",cpu:rdma"
#endif
#ifdef USE_NPU
    ",npu"
#endif
#ifdef USE_GPU
    ",gpu"
#endif
#ifdef __clang__
    ";compiler=Clang " __clang_version__ ";";
#else
    ";compiler=GCC " __VERSION__ ";";
#endif

constexpr int FAILURE_LOG_RATE = 100;
Status RegisterFastTransportMemory(void *segAddress, const uint64_t &segSize)
{
    (void)segAddress;
    (void)segSize;
#ifdef USE_URMA
    if (IsUrmaEnabled() && IsRegisterWholeArenaEnabled() && segAddress != nullptr) {
        LOG(INFO) << "Doing URMA memory registration of size " << segSize;
        RETURN_IF_NOT_OK(UrmaManager::Instance().RegisterSegment(reinterpret_cast<uint64_t>(segAddress), segSize));
    }
#endif

#ifdef USE_RDMA
    if (IsUcpEnabled() && IsRegisterWholeArenaEnabled() && segAddress != nullptr) {
        LOG(INFO) << "Doing UCP memory registration of size " << segSize;
        RETURN_IF_NOT_OK(UcpManager::Instance().RegisterSegment(reinterpret_cast<uint64_t>(segAddress), segSize));
    }
#endif
    return Status::OK();
}

bool IsFastTransportEnabled()
{
    if (IsUrmaEnabled()) {
        return true;
    }

    if (IsUcpEnabled()) {
        return true;
    }

    return false;
}

namespace {
enum class ClientPolicy : uint8_t {
    UNSET,
    WORKER,
    TCP,
    URMA,
    TCP_URMA,
    URMA_TCP,
#ifdef USE_URMA
    AUTO = URMA_TCP,
#else
    AUTO = TCP,
#endif
};
std::atomic<ClientPolicy> clientPolicy{ ClientPolicy::UNSET };
enum class LocalUrmaState : uint8_t { NOT_REQUESTED, PENDING, FAILED, READY };
std::atomic<LocalUrmaState> localUrmaState{ LocalUrmaState::NOT_REQUESTED };

bool PrefersUrma(ClientPolicy policy)
{
    return policy == ClientPolicy::URMA || policy == ClientPolicy::URMA_TCP;
}

}  // namespace

Status ConfigureClientTransportProtocols(const std::vector<ClientTransportProtocol> &protocols)
{
    using Protocol = ClientTransportProtocol;
    CHECK_FAIL_RETURN_STATUS(protocols.size() <= 2, K_INVALID, "Invalid transportProtocols size");
    auto policy = ClientPolicy::AUTO;
    if (!protocols.empty()) {
        const auto first = protocols.front();
        CHECK_FAIL_RETURN_STATUS(first == Protocol::TCP || first == Protocol::URMA, K_INVALID,
                                 "Unknown client transport protocol");
        const bool tcp = first == Protocol::TCP;
        policy = tcp ? ClientPolicy::TCP : ClientPolicy::URMA;
        if (protocols.size() == 2) {
            CHECK_FAIL_RETURN_STATUS(protocols.back() == (tcp ? Protocol::URMA : Protocol::TCP), K_INVALID,
                                     "Unknown or duplicate client transport protocol");
            policy = tcp ? ClientPolicy::TCP_URMA : ClientPolicy::URMA_TCP;
        }
    }
    auto previous = ClientPolicy::UNSET;
    const bool installed = clientPolicy.compare_exchange_strong(previous, policy);
    CHECK_FAIL_RETURN_STATUS(installed || previous == policy || previous == ClientPolicy::WORKER,
                             K_INVALID, "Client transport protocol policy is already configured");
    return Status::OK();
}

void SetWorkerTransportRole()
{
    clientPolicy.store(ClientPolicy::WORKER, std::memory_order_relaxed);
}

bool HasClientTransportPolicy()
{
    const auto policy = clientPolicy.load(std::memory_order_relaxed);
    return policy != ClientPolicy::UNSET && policy != ClientPolicy::WORKER;
}

bool ClientPrefersUrma()
{
    return PrefersUrma(clientPolicy.load(std::memory_order_relaxed));
}

bool ClientAllowsTcp()
{
    return clientPolicy.load(std::memory_order_relaxed) != ClientPolicy::URMA;
}

bool IsUrmaEnabled()
{
#ifdef USE_URMA
    const auto policy = clientPolicy.load(std::memory_order_relaxed);
    if (policy == ClientPolicy::WORKER) {
        return FLAGS_enable_urma;
    }
    return (policy == ClientPolicy::UNSET && FLAGS_enable_urma)
           || localUrmaState.load(std::memory_order_acquire) == LocalUrmaState::READY;
#else
    return false;
#endif
}

void RequestClientUrmaRuntime()
{
    auto notRequested = LocalUrmaState::NOT_REQUESTED;
    localUrmaState.compare_exchange_strong(notRequested, LocalUrmaState::PENDING, std::memory_order_release);
}

bool ShouldRequestClientUrmaRuntime(bool workerUbEnabled, bool clientMayAccessNonBoundWorker, bool endpointUsesUb)
{
    // Endpoint transport and process capability are deliberately separate: SHM can serve the bound worker while
    // UB is still required for another node. Conversely, client routing options must not activate UB when the
    // worker does not advertise it, because activation performs device discovery and memory registration.
    return workerUbEnabled && (clientMayAccessNonBoundWorker || endpointUsesUb);
}

bool IsUrmaRuntimeConfigured()
{
#ifdef USE_URMA
    const auto policy = clientPolicy.load(std::memory_order_relaxed);
    const auto state = localUrmaState.load(std::memory_order_acquire);
    if (policy == ClientPolicy::WORKER) {
        return FLAGS_enable_urma;
    }
    if (policy == ClientPolicy::UNSET) {
        return FLAGS_enable_urma || state != LocalUrmaState::NOT_REQUESTED;
    }
    return PrefersUrma(policy) && state != LocalUrmaState::NOT_REQUESTED && state != LocalUrmaState::FAILED;
#else
    return false;
#endif
}

void PublishClientUrmaInitResult(bool ready)
{
    auto pending = LocalUrmaState::PENDING;
    const auto result = ready ? LocalUrmaState::READY : LocalUrmaState::FAILED;
    localUrmaState.compare_exchange_strong(pending, result, std::memory_order_release);
}

bool ShouldTryClientUrma(bool includeLegacyUrma)
{
    const auto policy = clientPolicy.load(std::memory_order_relaxed);
    if (policy == ClientPolicy::UNSET || policy == ClientPolicy::WORKER) {
        return includeLegacyUrma && IsUrmaEnabled();
    }
    return policy == ClientPolicy::URMA
           || (policy == ClientPolicy::URMA_TCP
               && localUrmaState.load(std::memory_order_acquire) != LocalUrmaState::FAILED);
}

bool IsUcpEnabled()
{
#ifdef USE_RDMA
    return FLAGS_enable_rdma;
#else
    return false;
#endif
}

bool IsRegisterWholeArenaEnabled()
{
#ifdef USE_RDMA
    if (IsUcpEnabled() && !IsUrmaEnabled()) {
        return UcpManager::IsRegisterWholeArenaEnabled();
    }
#endif
    return FLAGS_urma_register_whole_arena;
}

bool IsUbNumaAffinityEnabled()
{
#ifdef USE_URMA
    return IsUrmaEnabled() && UrmaManager::Instance().IsUbNumaAffinityConfigured() && IsRegisterWholeArenaEnabled();
#else
    return false;
#endif
}

bool ShouldBuildUbNumaRangeTable()
{
#ifdef USE_URMA
    // Initialization must use "configured/requested", not "ready": the range table is built from inside
    // UrmaManager::Init, before PublishClientUrmaInitResult can run.
    return IsUrmaRuntimeConfigured() && IsRegisterWholeArenaEnabled();
#else
    return false;
#endif
}

bool NeedRegisterWholeArena()
{
#ifdef USE_URMA
    if (IsUrmaEnabled() && IsRegisterWholeArenaEnabled()) {
        return true;
    }
#endif

#ifdef USE_RDMA
    if (IsUcpEnabled() && IsRegisterWholeArenaEnabled()) {
        return true;
    }
#endif
    return false;
}

Status WaitFastTransportEvent(std::vector<uint64_t> &keys, std::function<int64_t(void)> remainingTime,
                              std::function<Status(Status &)> errorHandler)
{
    return WaitFastTransportEventWithFailure(keys, std::move(remainingTime), std::move(errorHandler), nullptr);
}

Status WaitFastTransportEventWithFailure(std::vector<uint64_t> &keys, std::function<int64_t(void)> remainingTime,
                                         std::function<Status(Status &)> errorHandler, UrmaWriteFailure *failure)
{
    (void)keys;
    (void)remainingTime;
    (void)errorHandler;
    (void)failure;
#ifdef USE_URMA
    if (IsUrmaEnabled()) {
        Status firstError = Status::OK();
        UrmaSequentialWaitContext waitContext;
        for (auto key : keys) {
            // Wait for the event until timeout
            Status rc = UrmaManager::Instance().WaitToFinish(key, remainingTime(), failure, &waitContext);
            if (rc.IsError() && firstError.IsOk()) {
                firstError = errorHandler(rc);
            }
        }
        if (firstError.IsError()) {
            LOG_EVERY_N(ERROR, FAILURE_LOG_RATE) << "Failed to wait for URMA event. Detail: " << firstError;
            return firstError;
        }
    }
#endif

#ifdef USE_RDMA
    if (IsUcpEnabled()) {
        Status firstError = Status::OK();
        for (auto key : keys) {
            // Wait for the event until timeout
            Status rc = UcpManager::Instance().WaitToFinish(key, remainingTime());
            if (rc.IsError() && firstError.IsOk()) {
                firstError = errorHandler(rc);
            }
        }
        RETURN_IF_NOT_OK_PRINT_ERROR_MSG(firstError, "Failed to wait for RDMA event.");
    }
#endif
    return Status::OK();
}
}  // namespace datasystem
