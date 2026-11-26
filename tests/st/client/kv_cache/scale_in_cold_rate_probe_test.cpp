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

/**
 * Description: Scale-in with a cold migration rate table must not deadlock issue #1372.
 */

#include <chrono>
#include <csignal>
#include <memory>
#include <string>
#include <thread>

#include <gtest/gtest.h>

#include "client/kv_cache/kv_client_scale_common.h"
#include "common.h"
#include "datasystem/common/inject/inject_point.h"
#include "datasystem/common/util/raii.h"
#include "datasystem/kv_client.h"
#include "datasystem/utils/status.h"

namespace datasystem {
namespace st {
namespace {
constexpr uint32_t WORKER_COUNT = 3;
constexpr uint32_t STOPPED_WORKER_INDEX = 0;
constexpr uint32_t READBACK_WORKER_INDEX = 1;
constexpr int SCALE_IN_DEADLINE_SEC = 30;
constexpr int PROCESS_EXIT_DEADLINE_SEC = 15;
constexpr int WORKER_READY_TIMEOUT_SEC = 60;
// Must stay above 4 * data_migrate_rate_limit_mb (160MB at 40MB/s) so the pre-fix cold-probe
// admission still rejects the first batch; keep it near the boundary to leave the 10s test-only
// exit grace enough drain budget.
constexpr size_t BIG_OBJECT_SIZE = 180ul * 1024 * 1024;
constexpr int BIG_OBJECT_COUNT = 1;
constexpr char WARMUP_SKIP_INJECT[] = "ObjectClientImpl.ClientWorkerWarmup.skip";
}  // namespace

class ScaleInColdRateProbeTest : public KVClientScaleCommon {
public:
    void SetClusterSetupOptions(ExternalClusterOptions &opts) override
    {
        opts.waitWorkerReady = false;
        opts.numEtcd = 0;
        opts.numCoordinators = 1;
        opts.numWorkers = WORKER_COUNT;
        opts.workerGflagParams =
            " -shared_memory_size_mb=1024 -ipc_through_shared_memory=true -arena_per_tenant=1"
            " -enable_urma=false -data_migrate_rate_limit_mb=40";
    }

    void SetUp() override
    {
        CommonTest::SetUp();
        DS_ASSERT_OK(Init());
        ASSERT_TRUE(cluster_ != nullptr);
        DS_ASSERT_OK(cluster_->StartCoordinatorCluster());
        externalCluster_ = dynamic_cast<ExternalCluster *>(cluster_.get());
        ASSERT_NE(externalCluster_, nullptr);
    }

    void TearDown() override
    {
        ExternalClusterTest::TearDown();
    }

    int GetTestCaseTimeoutSecs() const override
    {
        return 180;
    }

    void WaitWorkerProcessExit(uint32_t idx, int deadlineSec)
    {
        const auto deadline = std::chrono::steady_clock::now() + std::chrono::seconds(deadlineSec);
        while (std::chrono::steady_clock::now() < deadline) {
            if (!cluster_->CheckWorkerProcess(idx)) {
                return;
            }
            std::this_thread::sleep_for(std::chrono::milliseconds(100));
        }
        FAIL() << "worker " << idx << " process did not exit within " << deadlineSec << "s";
    }

protected:
    ExternalCluster *externalCluster_{ nullptr };
};

TEST_F(ScaleInColdRateProbeTest, LEVEL1_ColdRateTableScaleInMigratesAndRemovesMember)
{
    DS_ASSERT_OK(cluster_->StartWorkers());
    for (uint32_t i = 0; i < WORKER_COUNT; ++i) {
        DS_ASSERT_OK(cluster_->WaitNodeReady(WORKER, i, WORKER_READY_TIMEOUT_SEC));
    }
    WaitAllMembersJoinClusterTopology(WORKER_COUNT);

    DS_ASSERT_OK(inject::Set(WARMUP_SKIP_INJECT, "call()"));
    Raii clearWarmupSkip([] { (void)inject::Clear(WARMUP_SKIP_INJECT); });

    std::shared_ptr<KVClient> client0;
    std::shared_ptr<KVClient> client1;
    InitTestKVClient(STOPPED_WORKER_INDEX, client0);
    InitTestKVClient(READBACK_WORKER_INDEX, client1);
    ASSERT_NE(client0, nullptr);
    ASSERT_NE(client1, nullptr);

    const std::string payload(BIG_OBJECT_SIZE, 'a');
    for (int i = 0; i < BIG_OBJECT_COUNT; ++i) {
        DS_ASSERT_OK(client0->Set("scale_in_cold_rate_probe_big_key_" + std::to_string(i), payload));
    }
    std::string readBack;
    for (int i = 0; i < BIG_OBJECT_COUNT; ++i) {
        DS_ASSERT_OK(client0->Get("scale_in_cold_rate_probe_big_key_" + std::to_string(i), readBack));
        ASSERT_EQ(readBack.size(), payload.size());
    }

    HostPort stoppedAddr;
    DS_ASSERT_OK(cluster_->GetWorkerAddr(STOPPED_WORKER_INDEX, stoppedAddr));
    ASSERT_EQ(::kill(externalCluster_->GetWorkerPid(STOPPED_WORKER_INDEX), SIGTERM), 0);

    WaitNodeVoluntaryScaleDownDone(stoppedAddr.ToString(), SCALE_IN_DEADLINE_SEC);
    WaitWorkerProcessExit(STOPPED_WORKER_INDEX, PROCESS_EXIT_DEADLINE_SEC);

    std::string migrated;
    for (int i = 0; i < BIG_OBJECT_COUNT; ++i) {
        DS_ASSERT_OK(client1->Get("scale_in_cold_rate_probe_big_key_" + std::to_string(i), migrated));
        ASSERT_EQ(migrated, payload);
    }

    DS_ASSERT_OK(cluster_->StartNode(WORKER, STOPPED_WORKER_INDEX, ""));
    DS_ASSERT_OK(cluster_->WaitNodeReady(WORKER, STOPPED_WORKER_INDEX, WORKER_READY_TIMEOUT_SEC));
    WaitAllMembersJoinClusterTopology(WORKER_COUNT);
    std::this_thread::sleep_for(std::chrono::seconds(3));
    EXPECT_TRUE(cluster_->CheckWorkerProcess(STOPPED_WORKER_INDEX));

    std::shared_ptr<KVClient> restartedClient;
    InitTestKVClient(STOPPED_WORKER_INDEX, restartedClient);
    ASSERT_NE(restartedClient, nullptr);
    Status health = restartedClient->HealthCheck();
    EXPECT_TRUE(health.IsOk()) << health.ToString();
}
}  // namespace st
}  // namespace datasystem
