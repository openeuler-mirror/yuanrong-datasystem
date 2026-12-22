/*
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

/**
 * Description: ST for SDK coordinator-backed service discovery.
 */
#include <atomic>
#include <chrono>
#include <cstdlib>
#include <memory>
#include <string>
#include <thread>
#include <vector>

#include "common.h"
#include "cluster/external_cluster.h"
#include "oc_client_common.h"
#include "datasystem/utils/service_discovery.h"

namespace datasystem {
namespace st {
namespace {
constexpr char COORDINATOR_SD_HOST_ID_ENV0[] = "coordinator_sd_host_id_env0";
constexpr char COORDINATOR_SD_HOST_ID_ENV1[] = "coordinator_sd_host_id_env1";
constexpr char COORDINATOR_SD_HOST_ID_ENV_MISSING[] = "coordinator_sd_host_id_env_missing";
constexpr char COORDINATOR_SD_HOST_ID_VALUE0[] = "coordinator_sd_host_id0";
constexpr char COORDINATOR_SD_HOST_ID_VALUE1[] = "coordinator_sd_host_id1";
constexpr char COORDINATOR_SD_HOST_ID_VALUE_MISSING[] = "coordinator_sd_host_id_missing";
constexpr char COORDINATOR_SD_MISSING_CLUSTER[] = "coordinator_sd_missing_cluster";
constexpr int COORDINATOR_SD_SELECT_LOOP_COUNT = 5;
constexpr int COORDINATOR_SD_LAST_INIT_ATTEMPT = 6;
constexpr int COORDINATOR_SD_EMPTY_CLUSTER_CONNECT_TIMEOUT_MS = 4000;
constexpr int COORDINATOR_SD_EMPTY_CLUSTER_RECOVERY_WAIT_S = 10;
constexpr int COORDINATOR_SD_CONNECT_TIMEOUT_MS = 60000;
constexpr auto COORDINATOR_RESTART_WAIT = std::chrono::seconds(10);
constexpr auto COORDINATOR_RETRY_INTERVAL = std::chrono::milliseconds(100);
}  // namespace

class CoordinatorServiceDiscoveryTest : public OCClientCommon {
public:
    void SetClusterSetupOptions(ExternalClusterOptions &opts) override
    {
        opts.numCoordinators = 1;
        opts.numWorkers = 2;
        opts.isObjectCache = true;
        opts.waitWorkerReady = true;
        opts.waitAfterStart = false;
        opts.disableRocksDB = true;
        opts.workerGflagParams =
            " -shared_memory_size_mb=64 -node_timeout_s=3 -node_dead_timeout_s=6"
            " -enable_reconciliation=false";
        opts.coordinatorGflagParams = " -v=1 -node_timeout_s=3 -node_dead_timeout_s=6";

        ASSERT_EQ(setenv(COORDINATOR_SD_HOST_ID_ENV0, COORDINATOR_SD_HOST_ID_VALUE0, 1), 0);
        ASSERT_EQ(setenv(COORDINATOR_SD_HOST_ID_ENV1, COORDINATOR_SD_HOST_ID_VALUE1, 1), 0);
        ASSERT_EQ(setenv(COORDINATOR_SD_HOST_ID_ENV_MISSING, COORDINATOR_SD_HOST_ID_VALUE_MISSING, 1), 0);
        opts.workerSpecifyGflagParams[0] = FormatString("-host_id_env_name=%s", COORDINATOR_SD_HOST_ID_ENV0);
        opts.workerSpecifyGflagParams[1] = FormatString("-host_id_env_name=%s", COORDINATOR_SD_HOST_ID_ENV1);
    }

protected:
    void GetCoordinatorServiceDiscovery(const std::string &hostIdEnvName, ServiceAffinityPolicy policy,
                                        std::shared_ptr<CoordinatorServiceDiscovery> &serviceDiscovery,
                                        const std::string &clusterNameOverride = "")
    {
        auto *externalCluster = dynamic_cast<ExternalCluster *>(cluster_.get());
        ASSERT_NE(externalCluster, nullptr);
        HostPort coordinatorAddr;
        DS_ASSERT_OK(externalCluster->GetCoordinatorAddr(0, coordinatorAddr));
        CoordinatorServiceDiscoveryOptions opts;
        opts.serviceAddress = coordinatorAddr.ToString();
        opts.clusterName = clusterNameOverride.empty() ? GetTestClusterName() : clusterNameOverride;
        opts.hostIdEnvName = hostIdEnvName;
        opts.affinityPolicy = policy;
        serviceDiscovery = std::make_shared<CoordinatorServiceDiscovery>(opts);
        DS_ASSERT_OK(serviceDiscovery->Init());
        const char *expectedHostId = hostIdEnvName.empty() ? nullptr : std::getenv(hostIdEnvName.c_str());
        ASSERT_EQ(serviceDiscovery->GetHostId(), expectedHostId == nullptr ? "" : expectedHostId);
    }

    void InitKVClientWithCoordinatorServiceDiscovery(std::shared_ptr<KVClient> &client, ServiceAffinityPolicy policy,
                                                     const std::string &hostIdEnvName = "")
    {
        std::shared_ptr<CoordinatorServiceDiscovery> serviceDiscovery;
        GetCoordinatorServiceDiscovery(hostIdEnvName, policy, serviceDiscovery);

        ConnectOptions connectOptions;
        connectOptions.connectTimeoutMs = COORDINATOR_SD_CONNECT_TIMEOUT_MS;
        connectOptions.requestTimeoutMs = 0;
        connectOptions.accessKey = "QTWAOYTTINDUT2QVKYUC";
        connectOptions.secretKey = "MFyfvK41ba2giqM7**********KGpownRZlmVmHc";
        connectOptions.serviceDiscovery = serviceDiscovery;
        client = std::make_shared<KVClient>(connectOptions);
        DS_ASSERT_OK(client->Init());
    }

    void AssertInitWithSingleMatch(int matchingAttempt, StatusCode expected)
    {
        class SingleMatchDiscovery : public CoordinatorServiceDiscovery {
        public:
            using CoordinatorServiceDiscovery::CoordinatorServiceDiscovery;

            Status SelectWorker(std::string &ip, int &port, bool *sameNode, bool *noWorker) override
            {
                if (++attempts == matchOn) {
                    return CoordinatorServiceDiscovery::SelectWorker(ip, port, sameNode, noWorker);
                }
                return unmatched->SelectWorker(ip, port, sameNode, noWorker);
            }

            std::shared_ptr<CoordinatorServiceDiscovery> unmatched;
            int matchOn = 0;
            int attempts = 0;
        };

        CoordinatorServiceDiscoveryOptions opts;
        opts.serviceAddress = cluster_->GetCoordinatorAddrs();
        opts.clusterName = GetTestClusterName();
        opts.affinityPolicy = ServiceAffinityPolicy::REQUIRED_SAME_NODE;
        opts.hostIdEnvName = COORDINATOR_SD_HOST_ID_ENV0;
        auto discovery = std::make_shared<SingleMatchDiscovery>(opts);
        DS_ASSERT_OK(discovery->Init());
        discovery->matchOn = matchingAttempt;
        GetCoordinatorServiceDiscovery(COORDINATOR_SD_HOST_ID_ENV_MISSING, opts.affinityPolicy, discovery->unmatched);
        ASSERT_NE(discovery->unmatched, nullptr);

        ConnectOptions options;
        InitConnectOpt(0, options);
        options.serviceDiscovery = discovery;
        KVClient client(options);
        auto rc = client.Init();
        EXPECT_EQ(rc.GetCode(), expected) << rc.ToString();
        EXPECT_EQ(discovery->attempts, COORDINATOR_SD_LAST_INIT_ATTEMPT);
    }

    void AssertSelectedWorker(const std::string &hostIdEnvName, ServiceAffinityPolicy policy, int expectedWorkerIndex)
    {
        std::shared_ptr<CoordinatorServiceDiscovery> serviceDiscovery;
        GetCoordinatorServiceDiscovery(hostIdEnvName, policy, serviceDiscovery);
        ASSERT_NE(serviceDiscovery, nullptr);
        std::string workerIp;
        int workerPort = 0;
        auto rc = serviceDiscovery->SelectWorker(workerIp, workerPort);
        if (expectedWorkerIndex < 0) {
            ASSERT_TRUE(rc.IsError()) << rc.ToString();
            return;
        }

        DS_ASSERT_OK(rc);
        HostPort expectedWorker;
        DS_ASSERT_OK(cluster_->GetWorkerAddr(expectedWorkerIndex, expectedWorker));
        ASSERT_EQ(workerIp, expectedWorker.Host()) << ", env:" << hostIdEnvName;
        ASSERT_EQ(workerPort, expectedWorker.Port());
    }

    void AssertSelectedWorkerInCluster(const std::string &hostIdEnvName, ServiceAffinityPolicy policy)
    {
        std::shared_ptr<CoordinatorServiceDiscovery> serviceDiscovery;
        GetCoordinatorServiceDiscovery(hostIdEnvName, policy, serviceDiscovery);
        ASSERT_NE(serviceDiscovery, nullptr);
        std::string workerIp;
        int workerPort = 0;
        DS_ASSERT_OK(serviceDiscovery->SelectWorker(workerIp, workerPort));

        AssertAddressBelongsToWorker(HostPort(workerIp, workerPort));
    }

    void AssertAddressBelongsToWorker(const HostPort &selectedWorker)
    {
        bool found = false;
        for (size_t i = 0; i < cluster_->GetWorkerNum(); ++i) {
            HostPort workerAddr;
            DS_ASSERT_OK(cluster_->GetWorkerAddr(i, workerAddr));
            if (workerAddr == selectedWorker) {
                found = true;
                break;
            }
        }
        ASSERT_TRUE(found) << selectedWorker.ToString();
    }

    void AssertWorkerAddr(const std::string &addr, int expectedWorkerIndex)
    {
        HostPort actual;
        DS_ASSERT_OK(actual.ParseString(addr));
        HostPort expected;
        DS_ASSERT_OK(cluster_->GetWorkerAddr(expectedWorkerIndex, expected));
        ASSERT_EQ(actual, expected);
    }
};

TEST_F(CoordinatorServiceDiscoveryTest, RandomClientCanSetGet)
{
    std::shared_ptr<KVClient> client;
    InitKVClientWithCoordinatorServiceDiscovery(client, ServiceAffinityPolicy::RANDOM);
    const std::string key = "coordinator_sd_random_key";
    const std::string value = "coordinator_sd_random_value";
    DS_ASSERT_OK(client->Set(key, value));
    std::string valueGet;
    DS_ASSERT_OK(client->Get(key, valueGet));
    ASSERT_EQ(value, valueGet);
}

TEST_F(CoordinatorServiceDiscoveryTest, RestartedCoordinatorRecoversMembershipAndRouting)
{
    std::shared_ptr<KVClient> originalClient;
    InitKVClientWithCoordinatorServiceDiscovery(originalClient, ServiceAffinityPolicy::RANDOM);
    const std::string key = "coordinator_restart_route_key";
    DS_ASSERT_OK(originalClient->Set(key, "warmup"));

    std::shared_ptr<CoordinatorServiceDiscovery> serviceDiscovery;
    GetCoordinatorServiceDiscovery("", ServiceAffinityPolicy::RANDOM, serviceDiscovery);
    std::atomic<bool> stopTraffic{ false };
    std::atomic<size_t> trafficIterations{ 0 };
    size_t trafficFailures = 0;
    std::string firstTrafficFailure;
    std::thread traffic([&] {
        while (!stopTraffic.load(std::memory_order_acquire)) {
            const auto iteration = trafficIterations.load(std::memory_order_relaxed);
            const auto expected = "value-" + std::to_string(iteration);
            auto rc = originalClient->Set(key, expected);
            if (rc.IsError()) {
                if (trafficFailures++ == 0) {
                    firstTrafficFailure = rc.ToString();
                }
            } else {
                std::string actual;
                rc = originalClient->Get(key, actual);
                if (rc.IsError() || actual != expected) {
                    if (trafficFailures++ == 0) {
                        firstTrafficFailure = rc.IsError() ? rc.ToString() : "read-after-write value mismatch";
                    }
                }
            }
            trafficIterations.fetch_add(1, std::memory_order_release);
            std::this_thread::sleep_for(std::chrono::milliseconds(10));
        }
    });

    const auto trafficStartDeadline = std::chrono::steady_clock::now() + COORDINATOR_RESTART_WAIT;
    while (trafficIterations.load(std::memory_order_acquire) < 10
           && std::chrono::steady_clock::now() < trafficStartDeadline) {
        std::this_thread::sleep_for(COORDINATOR_RETRY_INTERVAL);
    }
    const auto beforeRestart = trafficIterations.load(std::memory_order_acquire);
    const auto restartRc = cluster_->StartNode(COORDINATOR, 0, "");

    const auto deadline = std::chrono::steady_clock::now() + COORDINATOR_RESTART_WAIT;
    bool membershipRecovered = false;
    while (std::chrono::steady_clock::now() < deadline) {
        std::vector<std::string> sameHost;
        std::vector<std::string> other;
        auto rc = serviceDiscovery->GetAllWorkers(sameHost, other);
        membershipRecovered = rc.IsOk() && sameHost.size() + other.size() == cluster_->GetWorkerNum();
        if (membershipRecovered) {
            break;
        }
        std::this_thread::sleep_for(COORDINATOR_RETRY_INTERVAL);
    }
    while (trafficIterations.load(std::memory_order_acquire) < beforeRestart + 20
           && std::chrono::steady_clock::now() < deadline) {
        std::this_thread::sleep_for(COORDINATOR_RETRY_INTERVAL);
    }
    stopTraffic.store(true, std::memory_order_release);
    traffic.join();

    EXPECT_GE(beforeRestart, 10U);
    DS_ASSERT_OK(restartRc);
    ASSERT_TRUE(membershipRecovered);
    EXPECT_GE(trafficIterations.load(std::memory_order_acquire), beforeRestart + 20);
    EXPECT_EQ(trafficFailures, 0U) << firstTrafficFailure;

    std::shared_ptr<KVClient> recoveredClient;
    InitKVClientWithCoordinatorServiceDiscovery(recoveredClient, ServiceAffinityPolicy::RANDOM);
    std::string actual;
    DS_ASSERT_OK(recoveredClient->Get(key, actual));
    EXPECT_FALSE(actual.empty());
}

TEST_F(CoordinatorServiceDiscoveryTest, RandomSelectsReadyWorker)
{
    AssertSelectedWorkerInCluster(COORDINATOR_SD_HOST_ID_ENV0, ServiceAffinityPolicy::RANDOM);
    AssertSelectedWorkerInCluster(COORDINATOR_SD_HOST_ID_ENV1, ServiceAffinityPolicy::RANDOM);
    AssertSelectedWorkerInCluster(COORDINATOR_SD_HOST_ID_ENV_MISSING, ServiceAffinityPolicy::RANDOM);
}

TEST_F(CoordinatorServiceDiscoveryTest, EmptyClusterMembershipReturnsNotReadyOnClientInit)
{
    std::shared_ptr<CoordinatorServiceDiscovery> serviceDiscovery;
    GetCoordinatorServiceDiscovery(COORDINATOR_SD_HOST_ID_ENV0, ServiceAffinityPolicy::RANDOM, serviceDiscovery,
                                   COORDINATOR_SD_MISSING_CLUSTER);

    std::vector<std::string> sameHost;
    std::vector<std::string> other;
    const auto deadline = std::chrono::steady_clock::now()
                          + std::chrono::seconds(COORDINATOR_SD_EMPTY_CLUSTER_RECOVERY_WAIT_S);
    Status discoveryStatus(K_NOT_READY, "Standalone Coordinator recovery has not completed");
    while (std::chrono::steady_clock::now() < deadline) {
        discoveryStatus = serviceDiscovery->GetAllWorkers(sameHost, other);
        if (discoveryStatus.IsOk()) {
            break;
        }
        ASSERT_EQ(discoveryStatus.GetCode(), K_NOT_READY) << discoveryStatus.ToString();
        std::this_thread::sleep_for(COORDINATOR_RETRY_INTERVAL);
    }
    DS_ASSERT_OK(discoveryStatus);
    EXPECT_TRUE(sameHost.empty());
    EXPECT_TRUE(other.empty());

    ConnectOptions connectOptions;
    connectOptions.connectTimeoutMs = COORDINATOR_SD_EMPTY_CLUSTER_CONNECT_TIMEOUT_MS;
    connectOptions.requestTimeoutMs = 0;
    connectOptions.serviceDiscovery = serviceDiscovery;
    KVClient client(connectOptions);

    auto rc = client.Init();
    EXPECT_EQ(rc.GetCode(), K_NOT_READY) << rc.ToString();
    EXPECT_EQ(rc.GetMsg().find("No available worker is detected"), 0UL);

    GetCoordinatorServiceDiscovery(COORDINATOR_SD_HOST_ID_ENV0, ServiceAffinityPolicy::REQUIRED_SAME_NODE,
                                   serviceDiscovery, COORDINATOR_SD_MISSING_CLUSTER);

    std::string workerIp;
    int workerPort = 0;
    bool isNoAvailableWorker = false;
    auto selectRc = serviceDiscovery->SelectWorker(workerIp, workerPort, nullptr, &isNoAvailableWorker);
    EXPECT_EQ(selectRc.GetCode(), K_TRY_AGAIN) << selectRc.ToString();
    EXPECT_TRUE(isNoAvailableWorker);
}

TEST_F(CoordinatorServiceDiscoveryTest, RequiredSameNodeMissingHostReportsInitDiagnostic)
{
    std::shared_ptr<CoordinatorServiceDiscovery> discovery;
    GetCoordinatorServiceDiscovery(COORDINATOR_SD_HOST_ID_ENV_MISSING, ServiceAffinityPolicy::REQUIRED_SAME_NODE,
                                   discovery);
    ASSERT_NE(discovery, nullptr);
    std::string workerIp;
    int workerPort = 0;
    bool noAvailableWorker = true;
    auto selectRc = discovery->SelectWorker(workerIp, workerPort, nullptr, &noAvailableWorker);
    ASSERT_EQ(selectRc.GetCode(), K_TRY_AGAIN) << selectRc.ToString();
    EXPECT_FALSE(noAvailableWorker);

    constexpr int minimumConnectTimeoutMs = 500;
    for (int timeoutMs : { minimumConnectTimeoutMs, COORDINATOR_SD_CONNECT_TIMEOUT_MS }) {
        ConnectOptions options;
        options.serviceDiscovery = discovery;
        options.connectTimeoutMs = timeoutMs;
        KVClient client(options);
        auto rc = client.Init();
        ASSERT_EQ(rc.GetCode(), K_NOT_READY) << rc.ToString();
        EXPECT_NE(rc.GetMsg().find("REQUIRED_SAME_NODE"), std::string::npos) << rc.ToString();
        EXPECT_NE(rc.GetMsg().find("host_id"), std::string::npos) << rc.ToString();
    }
}

TEST_F(CoordinatorServiceDiscoveryTest, RequiredSameNodeTransientMismatchRetriesAndConnects)
{
    AssertInitWithSingleMatch(COORDINATOR_SD_LAST_INIT_ATTEMPT, K_OK);
}

TEST_F(CoordinatorServiceDiscoveryTest, RequiredSameNodeMismatchAfterConnectionFailurePreservesTimeout)
{
    const std::string injectPoint = "WorkerServiceImpl.RegisterClient.AboveAddClient";
    DS_ASSERT_OK(cluster_->SetInjectAction(WORKER, 0, injectPoint, "1*return(K_CLIENT_WORKER_DISCONNECT)"));
    AssertInitWithSingleMatch(1, K_RPC_DEADLINE_EXCEEDED);
    uint64_t count = 0;
    DS_ASSERT_OK(cluster_->GetInjectActionExecuteCount(WORKER, 0, injectPoint, count));
    EXPECT_EQ(count, 1U);
}

TEST_F(CoordinatorServiceDiscoveryTest, RequiredSameNodeSelectsMatchingHost)
{
    for (int i = 0; i < COORDINATOR_SD_SELECT_LOOP_COUNT; ++i) {
        AssertSelectedWorker(COORDINATOR_SD_HOST_ID_ENV0, ServiceAffinityPolicy::REQUIRED_SAME_NODE, 0);
        AssertSelectedWorker(COORDINATOR_SD_HOST_ID_ENV1, ServiceAffinityPolicy::REQUIRED_SAME_NODE, 1);
        AssertSelectedWorker(COORDINATOR_SD_HOST_ID_ENV_MISSING, ServiceAffinityPolicy::REQUIRED_SAME_NODE, -1);
    }
}

TEST_F(CoordinatorServiceDiscoveryTest, PreferredSameNodeSelectsMatchingHost)
{
    for (int i = 0; i < COORDINATOR_SD_SELECT_LOOP_COUNT; ++i) {
        AssertSelectedWorker(COORDINATOR_SD_HOST_ID_ENV0, ServiceAffinityPolicy::PREFERRED_SAME_NODE, 0);
        AssertSelectedWorker(COORDINATOR_SD_HOST_ID_ENV1, ServiceAffinityPolicy::PREFERRED_SAME_NODE, 1);
        AssertSelectedWorkerInCluster(COORDINATOR_SD_HOST_ID_ENV_MISSING, ServiceAffinityPolicy::PREFERRED_SAME_NODE);
    }
}

TEST_F(CoordinatorServiceDiscoveryTest, GetAllWorkersAppliesAffinityPolicy)
{
    std::shared_ptr<CoordinatorServiceDiscovery> serviceDiscovery;
    GetCoordinatorServiceDiscovery(COORDINATOR_SD_HOST_ID_ENV0, ServiceAffinityPolicy::PREFERRED_SAME_NODE,
                                   serviceDiscovery);
    std::vector<std::string> sameHost;
    std::vector<std::string> other;
    DS_ASSERT_OK(serviceDiscovery->GetAllWorkers(sameHost, other));
    ASSERT_EQ(sameHost.size(), 1UL);
    ASSERT_EQ(other.size(), 1UL);
    AssertWorkerAddr(sameHost.front(), 0);
    AssertWorkerAddr(other.front(), 1);

    GetCoordinatorServiceDiscovery(COORDINATOR_SD_HOST_ID_ENV0, ServiceAffinityPolicy::RANDOM, serviceDiscovery);
    DS_ASSERT_OK(serviceDiscovery->GetAllWorkers(sameHost, other));
    ASSERT_TRUE(sameHost.empty());
    ASSERT_EQ(other.size(), cluster_->GetWorkerNum());
    for (const auto &addr : other) {
        HostPort workerAddr;
        DS_ASSERT_OK(workerAddr.ParseString(addr));
        AssertAddressBelongsToWorker(workerAddr);
    }

    GetCoordinatorServiceDiscovery(COORDINATOR_SD_HOST_ID_ENV0, ServiceAffinityPolicy::REQUIRED_SAME_NODE,
                                   serviceDiscovery);
    DS_ASSERT_OK(serviceDiscovery->GetAllWorkers(sameHost, other));
    ASSERT_EQ(sameHost.size(), 1UL);
    ASSERT_TRUE(other.empty());
    AssertWorkerAddr(sameHost.front(), 0);
}

TEST_F(CoordinatorServiceDiscoveryTest, SelectSameNodeWorkerRequiresMatchingHost)
{
    std::shared_ptr<CoordinatorServiceDiscovery> serviceDiscovery;
    GetCoordinatorServiceDiscovery(COORDINATOR_SD_HOST_ID_ENV0, ServiceAffinityPolicy::PREFERRED_SAME_NODE,
                                   serviceDiscovery);
    std::string workerIp;
    int workerPort = 0;
    DS_ASSERT_OK(serviceDiscovery->SelectSameNodeWorker(workerIp, workerPort));
    HostPort expectedWorker;
    DS_ASSERT_OK(cluster_->GetWorkerAddr(0, expectedWorker));
    ASSERT_EQ(HostPort(workerIp, workerPort), expectedWorker);

    GetCoordinatorServiceDiscovery(COORDINATOR_SD_HOST_ID_ENV_MISSING, ServiceAffinityPolicy::PREFERRED_SAME_NODE,
                                   serviceDiscovery);
    ASSERT_TRUE(serviceDiscovery->SelectSameNodeWorker(workerIp, workerPort).IsError());
}

}  // namespace st
}  // namespace datasystem
