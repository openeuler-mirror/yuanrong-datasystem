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

#include "datasystem/client/worker_api/client_worker_common_api.h"

#include <gtest/gtest.h>
#include <atomic>
#include <chrono>
#include <cstdlib>
#include <string>
#include <thread>
#include <utility>
#include <vector>

#include "datasystem/client/worker_api/listen_worker.h"
#include "datasystem/common/inject/inject_point.h"
#include "datasystem/common/rdma/fast_transport_manager_wrapper.h"
#include "datasystem/common/util/request_context.h"
#include "datasystem/common/util/thread_pool.h"
#include "datasystem/common/util/raii.h"
#include "ut/common.h"

namespace datasystem {
namespace ut {
namespace {

class TestClientWorkerRemoteCommonApi : public client::ClientWorkerRemoteCommonApi {
public:
    explicit TestClientWorkerRemoteCommonApi(HostPort hostPort, std::string tenantId = "")
        : client::IClientWorkerCommonApi(HostPort(hostPort), HeartbeatType::RPC_HEARTBEAT, false, nullptr),
          client::ClientWorkerRemoteCommonApi(std::move(hostPort), HeartbeatType::RPC_HEARTBEAT, {}, nullptr,
                                              std::move(tenantId))
    {
    }

    std::string ResolveTenantId()
    {
        std::string tenantId;
        SetTenantId(tenantId);
        return tenantId;
    }

    void ApplyMemoryAlignment(const RegisterClientRspPb &rsp)
    {
        UpdateMemoryAlignment(rsp);
    }

    void RunPostRegisterClient(const RegisterClientRspPb &rsp)
    {
        PostRegisterClient(1'000, rsp);
    }

    bool UbConfigWasApplied() const
    {
        return ubConfigWasApplied_;
    }

protected:
    void ApplyClientUbRegistrationConfig(const RegisterClientRspPb &rsp) override
    {
        ubConfigWasApplied_ = rsp.ub_runtime_enabled();
    }

private:
    bool ubConfigWasApplied_{ false };
};

class TransientHeartbeatFailureApi : public TestClientWorkerRemoteCommonApi {
public:
    explicit TransientHeartbeatFailureApi(HostPort hostPort)
        : client::IClientWorkerCommonApi(HostPort(hostPort), HeartbeatType::RPC_HEARTBEAT, false, nullptr),
          TestClientWorkerRemoteCommonApi(std::move(hostPort))
    {
    }

    Status SendHeartbeat(bool &, bool &, int64_t remainTime, bool &, const std::vector<int64_t> &,
                         std::vector<int64_t> &) override
    {
        attemptTimeouts_.emplace_back(remainTime);
        removableValues_.emplace_back(removable_.load(std::memory_order_relaxed));
        if (attemptTimeouts_.size() == 1) {
            return Status(K_RPC_UNAVAILABLE, "transient heartbeat failure");
        }
        return Status::OK();
    }

    std::vector<int64_t> attemptTimeouts_;
    std::vector<bool> removableValues_;
};

class ScaleDownThenUnavailableApi : public TestClientWorkerRemoteCommonApi {
public:
    ScaleDownThenUnavailableApi(HostPort hostPort, bool voluntaryScaleDown)
        : client::IClientWorkerCommonApi(HostPort(hostPort), HeartbeatType::RPC_HEARTBEAT, false, nullptr),
          TestClientWorkerRemoteCommonApi(std::move(hostPort)), voluntaryScaleDown_(voluntaryScaleDown)
    {
        connectTimeoutMs_ = 1000;
        clientDeadTimeoutMs_ = 12;
        heartBeatTimeoutMs_ = 5;
        heartBeatIntervalMs_ = 1;
    }

    Status SendHeartbeat(bool &workerReboot, bool &clientRemoved, int64_t, bool &isWorkerVoluntaryScaleDown,
                         const std::vector<int64_t> &, std::vector<int64_t> &) override
    {
        workerReboot = false;
        clientRemoved = false;
        if (heartbeatCount_++ == 0) {
            isWorkerVoluntaryScaleDown = voluntaryScaleDown_;
            return Status::OK();
        }
        failures.fetch_add(1, std::memory_order_relaxed);
        return Status(K_RPC_UNAVAILABLE, "injected worker loss");
    }

    std::atomic<size_t> failures{ 0 };

private:
    bool voluntaryScaleDown_;
    size_t heartbeatCount_{ 0 };
};

testing::AssertionResult ExpectWorkerTimeoutCleanup(bool voluntaryScaleDown)
{
    auto injectStatus = inject::Set("ListenWorker.CheckHeartbeat.interval", "call(1)");
    if (injectStatus.IsError()) {
        return testing::AssertionFailure() << injectStatus.ToString();
    }
    Raii clearInjection([] { (void)inject::Clear("ListenWorker.CheckHeartbeat.interval"); });
    auto api = std::make_shared<ScaleDownThenUnavailableApi>(HostPort("127.0.0.1", 1), voluntaryScaleDown);
    std::atomic<size_t> timeoutCount{ 0 };
    client::ListenWorker listenWorker(api, HeartbeatType::RPC_HEARTBEAT, true);
    listenWorker.SetWorkerTimeoutHandle([&timeoutCount] { timeoutCount.fetch_add(1, std::memory_order_relaxed); });

    auto startStatus = listenWorker.StartListenWorker();
    if (startStatus.IsError()) {
        return testing::AssertionFailure() << startStatus.ToString();
    }
    const auto deadline = std::chrono::steady_clock::now() + std::chrono::seconds(1);
    while ((timeoutCount.load(std::memory_order_relaxed) == 0 || api->failures.load(std::memory_order_relaxed) < 30)
           && std::chrono::steady_clock::now() < deadline) {
        std::this_thread::sleep_for(std::chrono::milliseconds(2));
    }
    listenWorker.StopListenWorker(true);
    const auto failureCount = api->failures.load(std::memory_order_relaxed);
    const auto cleanupCount = timeoutCount.load(std::memory_order_relaxed);
    if (failureCount < 30) {
        return testing::AssertionFailure() << "Expected repeated heartbeat failures, got " << failureCount;
    }
    if (cleanupCount != 1) {
        return testing::AssertionFailure() << "Expected one timeout cleanup callback, got " << cleanupCount;
    }
    return testing::AssertionSuccess();
}

TEST(ClientWorkerCommonApiTest, WorkerTimeoutCleanupRunsOnceAfterScaleDownAdmissionCloses)
{
    ASSERT_TRUE(ExpectWorkerTimeoutCleanup(true));
}

TEST(ClientWorkerCommonApiTest, WorkerTimeoutCleanupStillRunsForPassiveWorkerLoss)
{
    ASSERT_TRUE(ExpectWorkerTimeoutCleanup(false));
}

TEST(ClientWorkerCommonApiTest, NotifyClientRemovableRetriesTransientHeartbeatFailure)
{
    constexpr int64_t expectedMaxAttemptTimeoutMs = 200;
    auto api = std::make_shared<TransientHeartbeatFailureApi>(HostPort("127.0.0.1", 1));
    api->clientDeadTimeoutMs_ = MIN_HEARTBEAT_TIMEOUT_MS;
    client::ListenWorker listenWorker(api, HeartbeatType::RPC_HEARTBEAT);
    int releaseFdCallbackCount = 0;
    listenWorker.SetReleaseFdCallBack(
        [&releaseFdCallbackCount](const std::vector<int64_t> &) { ++releaseFdCallbackCount; });

    ASSERT_TRUE(listenWorker.NotifyClientRemovable().IsOk());
    ASSERT_EQ(api->attemptTimeouts_.size(), 2u);
    EXPECT_LE(api->attemptTimeouts_[0], expectedMaxAttemptTimeoutMs);
    EXPECT_LE(api->attemptTimeouts_[1], expectedMaxAttemptTimeoutMs);
    EXPECT_EQ(api->removableValues_, (std::vector<bool>{ true, true }));
    EXPECT_EQ(releaseFdCallbackCount, 1);
}

TEST(ClientWorkerCommonApiTest, UsesWorkerMemoryAlignmentAndFallsBackForOldWorker)
{
    TestClientWorkerRemoteCommonApi api(HostPort("127.0.0.1", 1));
    RegisterClientRspPb rsp;

    api.ApplyMemoryAlignment(rsp);
    EXPECT_EQ(api.GetMemoryAlignment(), 64u);

    rsp.set_memory_alignment(4096);
    api.ApplyMemoryAlignment(rsp);
    EXPECT_EQ(api.GetMemoryAlignment(), 4096u);
}

TEST(ClientWorkerCommonApiTest, ReconnectMustMatchOriginalAscendModeAndPool)
{
    using Type = transfer::AscendTransferType;
    TestClientWorkerRemoteCommonApi api(HostPort("127.0.0.1", 1));
    RegisterClientRspPb rsp;
    rsp.set_ascend_transfer_type("HccsBufferPool");
    rsp.set_ascend_hccs_buffer_pool("4:8");
    rsp.set_hixl_cs_enable(true);
    api.RunPostRegisterClient(rsp);
    ASSERT_TRUE(api.InitialAscendConfig());
    EXPECT_EQ(api.InitialAscendConfig()->bufferPool, "4:8");
    EXPECT_EQ(api.InitialAscendConfig()->csEnable, true);
    EXPECT_EQ(api.ascendTransferType_.load(), Type::HCCS_BUFFER_POOL);
    rsp.set_ascend_hccs_buffer_pool("8:16");
    api.RunPostRegisterClient(rsp);
    EXPECT_EQ(api.ascendTransferType_.load(), Type::INVALID);
    EXPECT_EQ(api.InitialAscendConfig()->bufferPool, "4:8");
    rsp.set_ascend_hccs_buffer_pool("4:8");
    api.RunPostRegisterClient(rsp);
    EXPECT_EQ(api.ascendTransferType_.load(), Type::HCCS_BUFFER_POOL);
    rsp.set_hixl_cs_enable(false);
    api.RunPostRegisterClient(rsp);
    EXPECT_EQ(api.ascendTransferType_.load(), Type::INVALID);
    rsp.set_hixl_cs_enable(true);
    rsp.set_ascend_transfer_type("ROCE");
    api.RunPostRegisterClient(rsp);
    EXPECT_EQ(api.ascendTransferType_.load(), Type::INVALID);
}

TEST(ClientWorkerCommonApiTest, FabricMemPreservesExplicitFalseAcrossRegistration)
{
    using Type = transfer::AscendTransferType;
    TestClientWorkerRemoteCommonApi api(HostPort("127.0.0.1", 1));
    RegisterClientRspPb rsp;
    rsp.set_ascend_transfer_type("HccsFabricMem");
    rsp.set_hixl_fabric_mem_enable_aicpu_unfold(false);
    rsp.set_hixl_cs_enable(false);
    RegisterClientRspPb decoded;
    ASSERT_TRUE(decoded.ParseFromString(rsp.SerializeAsString()));
    api.RunPostRegisterClient(decoded);
    ASSERT_TRUE(api.InitialAscendConfig());
    EXPECT_EQ(api.InitialAscendConfig()->aicpuUnfold, false);
    EXPECT_EQ(api.InitialAscendConfig()->csEnable, false);
    EXPECT_EQ(api.ascendTransferType_.load(), Type::HCCS_FABRIC_MEM);
    rsp.clear_hixl_cs_enable();
    api.RunPostRegisterClient(rsp);
    EXPECT_EQ(api.ascendTransferType_.load(), Type::INVALID);
    rsp.set_hixl_cs_enable(false);
    rsp.clear_hixl_config();
    api.RunPostRegisterClient(rsp);
    EXPECT_EQ(api.ascendTransferType_.load(), Type::INVALID);
    rsp.set_hixl_fabric_mem_enable_aicpu_unfold(true);
    api.RunPostRegisterClient(rsp);
    EXPECT_EQ(api.ascendTransferType_.load(), Type::INVALID);
}

TEST(ClientWorkerCommonApiTest, RequestTenantOverridesConnectionTenant)
{
    TestClientWorkerRemoteCommonApi api(HostPort("127.0.0.1", 1), "connection-tenant");
    ScopedRequestContext context;

    EXPECT_EQ(api.ResolveTenantId(), "connection-tenant");
    GetRequestContext()->tenantId = "request-tenant";
    EXPECT_EQ(api.ResolveTenantId(), "request-tenant");
}

TEST(ClientWorkerCommonApiTest, UsesFalseAsTheDefaultWorkerUrmaAffinityConfig)
{
    RegisterClientRspPb rsp;

    EXPECT_FALSE(rsp.ub_numa_affinity_enabled());

    rsp.set_ub_numa_affinity_enabled(true);
    EXPECT_TRUE(rsp.ub_numa_affinity_enabled());

    rsp.set_ub_numa_affinity_enabled(false);
    EXPECT_FALSE(rsp.ub_numa_affinity_enabled());
}

TEST(ClientWorkerCommonApiTest, CarriesWorkerUrmaRoundRobinType)
{
    RegisterClientRspPb rsp;

    rsp.set_ub_numa_rr_type(1);
    EXPECT_EQ(rsp.ub_numa_rr_type(), 1u);

    rsp.set_ub_numa_rr_type(2);
    EXPECT_EQ(rsp.ub_numa_rr_type(), 2u);

    rsp.set_ub_numa_rr_type(0);
    EXPECT_EQ(rsp.ub_numa_rr_type(), 0u);
}

TEST(ClientWorkerCommonApiTest, CarriesWorkerUrmaInflightDifferenceThreshold)
{
    RegisterClientRspPb rsp;

    EXPECT_EQ(rsp.ub_numa_inflight_wr_diff_threshold(), 0u);
    rsp.set_ub_numa_inflight_wr_diff_threshold(15);
    EXPECT_EQ(rsp.ub_numa_inflight_wr_diff_threshold(), 15u);
    rsp.set_ub_numa_inflight_wr_diff_threshold(0);
    EXPECT_EQ(rsp.ub_numa_inflight_wr_diff_threshold(), 0u);
}

TEST(ClientWorkerCommonApiTest, CarriesWorkerUrmaSourceChipPolicyAndDefaultsOldWorkerToRoundRobin)
{
    RegisterClientRspPb rsp;

    EXPECT_EQ(rsp.ub_numa_src_chip_policy(), 0u);
    rsp.set_ub_numa_src_chip_policy(1);
    EXPECT_EQ(rsp.ub_numa_src_chip_policy(), 1u);
    rsp.set_ub_numa_src_chip_policy(0);
    EXPECT_EQ(rsp.ub_numa_src_chip_policy(), 0u);
}

TEST(ClientWorkerCommonApiTest, SeparatesWorkerUbCapabilityFromEndpointTransportMode)
{
    RegisterClientRspPb rsp;
    EXPECT_FALSE(rsp.ub_runtime_enabled());

    rsp.set_ub_runtime_enabled(true);
    rsp.set_ub_numa_affinity_enabled(true);
    rsp.set_ub_numa_rr_type(2);
    rsp.set_ub_numa_inflight_wr_diff_threshold(15);
    rsp.set_ub_numa_src_chip_policy(1);

    // A same-host endpoint remains SHM/default while advertising the UB policy needed by cross-node connections.
    EXPECT_TRUE(rsp.ub_runtime_enabled());
    EXPECT_EQ(rsp.fast_transport_mode(), FastTransportMode::TCPIP);
    EXPECT_TRUE(rsp.ub_numa_affinity_enabled());
    EXPECT_EQ(rsp.ub_numa_rr_type(), 2u);
    EXPECT_EQ(rsp.ub_numa_inflight_wr_diff_threshold(), 15u);
    EXPECT_EQ(rsp.ub_numa_src_chip_policy(), 1u);
}

TEST(ClientWorkerCommonApiTest, ReconnectClearsPreviousTokenTenantForPlacement)
{
    TestClientWorkerRemoteCommonApi api(HostPort("127.0.0.1", 1));
    RegisterClientRspPb rsp;
    rsp.set_token_tenant_id("token-tenant");
    api.RunPostRegisterClient(rsp);
    const auto tenant = std::atomic_load(&api.tokenTenantId_);
    ASSERT_NE(tenant, nullptr);
    EXPECT_EQ(*tenant, "token-tenant");

    rsp.clear_token_tenant_id();
    api.RunPostRegisterClient(rsp);
    EXPECT_EQ(std::atomic_load(&api.tokenTenantId_), nullptr);
}

TEST(ClientWorkerCommonApiTest, AppliesUbConfigDuringPostRegisterBeforeDeferredHandshake)
{
    TestClientWorkerRemoteCommonApi api(HostPort("127.0.0.1", 1));
    RegisterClientRspPb rsp;
    rsp.set_ub_runtime_enabled(true);

    api.RunPostRegisterClient(rsp);

    EXPECT_TRUE(api.UbConfigWasApplied());
}

class InvalidWorkerMemoryAlignmentTest : public ::testing::TestWithParam<uint32_t> {
};

TEST_P(InvalidWorkerMemoryAlignmentTest, FallsBackToDefaultAlignment)
{
    TestClientWorkerRemoteCommonApi api(HostPort("127.0.0.1", 1));
    RegisterClientRspPb rsp;
    rsp.set_memory_alignment(GetParam());

    api.ApplyMemoryAlignment(rsp);

    EXPECT_EQ(api.GetMemoryAlignment(), 64u);
}

INSTANTIATE_TEST_SUITE_P(InvalidWorkerAlignments, InvalidWorkerMemoryAlignmentTest,
                         ::testing::Values(3u, 6u, 513u, 8192u));

class ClientFastTransportLocalAddrTest : public ::testing::Test {
protected:
    void TearDown() override
    {
        ASSERT_EQ(unsetenv("POD_IP"), 0);
    }
};

TEST_F(ClientFastTransportLocalAddrTest, ResolvesPodIpWhenPresent)
{
    ASSERT_EQ(setenv("POD_IP", "10.0.0.42", 1), 0);
    auto addr = GetClientFastTransportLocalAddr();
    EXPECT_EQ(addr.Host(), "10.0.0.42");
    EXPECT_EQ(addr.Port(), 0);
}

TEST_F(ClientFastTransportLocalAddrTest, EmptyWhenPodIpMissing)
{
    ASSERT_EQ(unsetenv("POD_IP"), 0);
    auto addr = GetClientFastTransportLocalAddr();
    EXPECT_TRUE(addr.Empty());
    EXPECT_EQ(addr.Port(), -1);
}

TEST_F(ClientFastTransportLocalAddrTest, EmptyWhenPodIpBlank)
{
    ASSERT_EQ(setenv("POD_IP", "", 1), 0);
    EXPECT_TRUE(GetClientFastTransportLocalAddr().Empty());
}

}  // namespace
}  // namespace ut
}  // namespace datasystem
