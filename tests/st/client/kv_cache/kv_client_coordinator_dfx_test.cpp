/**
 * Copyright (c) Huawei Technologies Co., Ltd. 2024. All rights reserved.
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

/**
 * Description: KV client Coordinator outage tests.
 */

#include <gtest/gtest.h>
#include <memory>
#include <string>
#include <vector>
#include "client/kv_cache/kv_client_scale_common.h"
#include "cluster/base_cluster.h"
#include "common.h"
#include "datasystem/common/util/format.h"
#include "datasystem/common/util/net_util.h"
#include "datasystem/common/util/timer.h"
#include "datasystem/kv_client.h"
#include "datasystem/utils/status.h"

namespace datasystem {
namespace st {
class KVClientCoordinatorDfxTest : public KVClientScaleCommon {
public:
    void SetUp() override
    {
        CommonTest::SetUp();
        DS_ASSERT_OK(Init());
        ASSERT_TRUE(cluster_ != nullptr);
        DS_ASSERT_OK(cluster_->StartCoordinatorCluster());
        externalCluster_ = dynamic_cast<ExternalCluster *>(cluster_.get());
    }

    void SetClusterSetupOptions(ExternalClusterOptions &opts) override
    {
        opts.numCoordinators = 1;
        opts.numOBS = 1;
        opts.numWorkers = workerNum_;
        opts.workerGflagParams =
            FormatString(" -v=1 -node_timeout_s=%d -node_dead_timeout_s=%d", timeoutS_, deadTimeoutS_);
        opts.injectActions = "worker.PreShutDown.skip:return(K_OK)";
        opts.waitWorkerReady = false;
    }

protected:
    void BasicPutGetDel(const std::shared_ptr<KVClient> &client)
    {
        SetParam param{ .writeMode = WriteMode::NONE_L2_CACHE };
        std::string keyPrefix = "Level0", value = "test", modifyValue = "test2";
        std::vector<std::string> keys;
        size_t keyNum = 100;
        for (size_t i = 0; i < keyNum; i++) {
            std::string key = keyPrefix + std::to_string(i);
            keys.emplace_back(key);
            DS_ASSERT_OK(client->Set(key, value, param));
        }

        std::vector<std::string> valsToGet;
        DS_ASSERT_OK(client->Get(keys, valsToGet));
        ASSERT_EQ(valsToGet.size(), keyNum);
        for (auto valToGet : valsToGet) {
            ASSERT_EQ(valToGet, value);
        }

        for (auto &key : keys) {
            DS_ASSERT_OK(client->Set(key, modifyValue));
            std::string valToGet;
            DS_ASSERT_OK(client->Get(key, valToGet));
            ASSERT_EQ(valToGet, modifyValue);
        }

        std::vector<std::string> failedKeys;
        DS_ASSERT_OK(client->Del(keys, failedKeys));
        ASSERT_EQ(failedKeys.size(), 0);
    }

    int timeoutS_ = 3;
    int deadTimeoutS_ = 6;
    ExternalCluster *externalCluster_ = nullptr;
    const int maxWaitTimeSec_ = 20;
    const size_t workerNum_ = 5;
};

TEST_F(KVClientCoordinatorDfxTest, LEVEL1_TestCoordinatorRestart)
{
    DS_ASSERT_OK(externalCluster_->StartWorkerAndWaitReady({ 0, 1 }));
    DS_ASSERT_OK(externalCluster_->ShutdownCoordinators());
    sleep(deadTimeoutS_ + 1);

    std::shared_ptr<KVClient> client;
    InitTestKVClient(0, client);
    SetParam param{ .writeMode = WriteMode::NONE_L2_CACHE };
    std::string key_name = "Level0", value = "test", modifyValue = "test2";
    std::vector<std::string> keys;
    size_t keyNum = 100;
    for (size_t i = 0; i < keyNum; i++) {
        std::string key = key_name + std::to_string(i);
        keys.emplace_back(key);
        DS_ASSERT_OK(client->Set(key, value, param));
    }

    std::vector<std::string> valsToGet;
    DS_ASSERT_OK(client->Get(keys, valsToGet));
    ASSERT_EQ(valsToGet.size(), keyNum);
    for (auto valToGet : valsToGet) {
        ASSERT_EQ(valToGet, value);
    }

    for (auto key : keys) {
        DS_ASSERT_OK(client->Set(key, modifyValue));
        std::string valToGet;
        DS_ASSERT_OK(client->Get(key, valToGet));
        ASSERT_EQ(valToGet, modifyValue);
    }

    DS_ASSERT_OK(externalCluster_->StartCoordinatorCluster());

    DS_ASSERT_OK(client->Get(keys, valsToGet));
    ASSERT_EQ(valsToGet.size(), keyNum);
    for (auto valToGet : valsToGet) {
        ASSERT_EQ(valToGet, modifyValue);
    }
    client.reset();

    DS_ASSERT_OK(externalCluster_->StartWorkerAndWaitReady({ 2 }));
    WaitTopologyTasksDrained({ 0, 1, 2 });

    int workerIndex2 = 2;
    InitTestKVClient(workerIndex2, client);
    DS_ASSERT_OK(client->Get(keys, valsToGet));
    ASSERT_EQ(valsToGet.size(), keyNum);
    for (auto valToGet : valsToGet) {
        ASSERT_EQ(valToGet, modifyValue);
    }
    client.reset();
}

TEST_F(KVClientCoordinatorDfxTest, DISABLED_TestWatchEventLost)
{
    DS_ASSERT_OK(externalCluster_->StartWorkerAndWaitReady({ 0, 1 }));
    constexpr char delivery[] = "CoordinatorWatchServiceImpl.HandleEvent.beforeDelivery";
    for (auto index : { 0, 1 }) {
        DS_ASSERT_OK(cluster_->SetInjectAction(WORKER, index, delivery, "return(K_RPC_UNAVAILABLE)"));
    }
    DS_ASSERT_OK(externalCluster_->StartWorker(2));
    for (auto index : { 0, 1 }) {
        DS_ASSERT_OK(cluster_->WaitForExpectedResult([&, index]() {
            uint64_t count = 0;
            RETURN_IF_NOT_OK(cluster_->GetInjectActionExecuteCount(WORKER, index, delivery, count));
            CHECK_FAIL_RETURN_STATUS(count > 0, K_TRY_AGAIN, "Waiting for interrupted watch delivery");
            return Status::OK();
        }, maxWaitTimeSec_, K_OK));
        DS_ASSERT_OK(cluster_->ClearInjectAction(WORKER, index, delivery));
    }
    DS_ASSERT_OK(cluster_->WaitNodeReady(WORKER, 2, maxWaitTimeSec_));

    int waitTime = SCALE_UP_ADD_TIME + 2;
    int workerNum = 3;
    WaitAllMembersJoinClusterTopology(workerNum, waitTime);
    CheckMaster({ 0, 1, 2 });
}

TEST_F(KVClientCoordinatorDfxTest, TestMembershipPublicationRetry)
{
    DS_ASSERT_OK(externalCluster_->StartWorkerAndWaitReady({ 1 }));
    DS_ASSERT_OK(
        externalCluster_->StartWorkerAndWaitReady({ 0 }, " -inject_actions=TopologyEngine.MarkReady.beforeUpdateNodeState:1*return(K_DATA_INCONSISTENCY)"));
    uint64_t conflicts = 0;
    DS_ASSERT_OK(cluster_->GetInjectActionExecuteCount(WORKER, 0, "TopologyEngine.MarkReady.beforeUpdateNodeState",
                                                     conflicts));
    ASSERT_GE(conflicts, 1u);
    DS_ASSERT_OK(externalCluster_->StartWorkerAndWaitReady({ 2 }));
    WaitAllMembersJoinClusterTopology(3);
}

TEST_F(KVClientCoordinatorDfxTest, DISABLED_LEVEL1_TestRestartWorkerDuringCoordinatorOutage)
{
    DS_ASSERT_OK(externalCluster_->StartWorkerAndWaitReady({ 0, 1, 2 }));
    DS_ASSERT_OK(externalCluster_->ShutdownCoordinators());
    DS_ASSERT_OK(externalCluster_->RestartWorkerAndWaitReadyOneByOne({ 0 }));

    std::shared_ptr<KVClient> client;
    InitTestKVClient(0, client);
    BasicPutGetDel(client);
    DS_ASSERT_OK(externalCluster_->StartCoordinatorCluster());
}

// Test the scenario where reconciliation cannot be completed during the restart process
TEST_F(KVClientCoordinatorDfxTest, LEVEL1_TestRestartWorkerDuringCoordinatorOutage2)
{
    DS_ASSERT_OK(externalCluster_->StartWorkerAndWaitReady({ 0 }));
    DS_ASSERT_OK(externalCluster_->ShutdownCoordinators());
    DS_ASSERT_NOT_OK(externalCluster_->RestartWorkerAndWaitReadyOneByOne({ 0 }));
}

TEST_F(KVClientCoordinatorDfxTest, LEVEL1_TestScaleUpWorkerDuringCoordinatorOutage)
{
    DS_ASSERT_OK(externalCluster_->StartWorkerAndWaitReady({ 0, 1, 2 }));
    DS_ASSERT_OK(externalCluster_->ShutdownCoordinators());
    int maxWaitTimeSec = 10;
    DS_ASSERT_NOT_OK(externalCluster_->StartWorkerAndWaitReady({ 3 }, maxWaitTimeSec));
    DS_ASSERT_OK(externalCluster_->StartCoordinatorCluster());
}

class KVClientCoordinatorDfxTestAdjustNodeTimeout : public KVClientCoordinatorDfxTest {
public:
    void SetClusterSetupOptions(ExternalClusterOptions &opts) override
    {
        timeoutS_ = 60;       // 60s
        deadTimeoutS_ = 300;  // 300s
        KVClientCoordinatorDfxTest::SetClusterSetupOptions(opts);
        opts.disableRocksDB = false;
        opts.workerGflagParams += " -enable_reconciliation=true";
        opts.injectActions = "CoordinationBackend.KeepAlive.intervalMs:call(1000)";
    }
};

TEST_F(KVClientCoordinatorDfxTestAdjustNodeTimeout, TestSetHealthProbe)
{
    DS_ASSERT_OK(externalCluster_->StartWorkerAndWaitReady({ 0, 1, 2 }));
    DS_ASSERT_OK(externalCluster_->ShutdownNode(WORKER, 1));
    DS_ASSERT_OK(externalCluster_->StartWorker(
        1, " -inject_actions=CoordinationBackend.KeepAlive.returnError:3*return(K_RPC_UNAVAILABLE)"));
    constexpr int recoveryWindowSec = 15;
    DS_ASSERT_OK(externalCluster_->WaitNodeReady(WORKER, 1, recoveryWindowSec));
    DS_ASSERT_OK(cluster_->WaitForExpectedResult([this]() {
        uint64_t count = 0;
        RETURN_IF_NOT_OK(cluster_->GetInjectActionExecuteCount(WORKER, 1, "CoordinationBackend.KeepAlive.returnError",
                                                               count));
        CHECK_FAIL_RETURN_STATUS(count >= 3, K_TRY_AGAIN, "Waiting for three renewal failures");
        return Status::OK();
    }, recoveryWindowSec, K_OK));
}

TEST_F(KVClientCoordinatorDfxTestAdjustNodeTimeout, TestRestartDuringCoordinatorOutage)
{
    DS_ASSERT_OK(externalCluster_->StartWorkerAndWaitReady({ 0, 1, 2 }));
    WaitTopologyTasksDrained({ 0, 1, 2 });
    DS_ASSERT_OK(externalCluster_->ShutdownCoordinators());

    auto val = "val";

    std::vector<std::string> keysPerRestart;
    std::shared_ptr<KVClient> client0;
    InitTestKVClient(0, client0);
    keysPerRestart.emplace_back(client0->GenerateKey());
    ASSERT_NE(keysPerRestart.back(), "");
    keysPerRestart.emplace_back("per_restart");
    std::shared_ptr<KVClient> client1;
    InitTestKVClient(1, client1);
    for (const auto &key : keysPerRestart) {
        DS_ASSERT_OK(client1->Set(key, val));
    }
    client1.reset();

    constexpr int restartFailureWindowSec = 10;
    DS_ASSERT_OK(externalCluster_->ShutdownNode(WORKER, 1));
    DS_ASSERT_OK(externalCluster_->StartWorker(1, " -client_reconnect_wait_s=1"));
    DS_ASSERT_NOT_OK(externalCluster_->WaitNodeReady(WORKER, 1, restartFailureWindowSec));
    const auto stopRc = externalCluster_->KillWorker(1);
    ASSERT_TRUE(stopRc.IsOk() || stopRc.GetCode() == K_NOT_FOUND) << stopRc.ToString();
    DS_ASSERT_OK(externalCluster_->StartCoordinatorCluster());
    DS_ASSERT_OK(externalCluster_->StartWorkerAndWaitReady({ 1 }));
    InitTestKVClient(1, client1);

    std::vector<std::string> keysPostRestart;
    keysPostRestart.emplace_back(client0->GenerateKey());
    ASSERT_NE(keysPostRestart.back(), "");
    keysPostRestart.emplace_back("post_restart");
    for (const auto &key : keysPostRestart) {
        DS_ASSERT_OK(client1->Set(key, val));
    }

    constexpr int waitReconciliationSec = 5;
    sleep(waitReconciliationSec);

    for (const auto &key : keysPerRestart) {
        std::string valToGet;
        DS_ASSERT_NOT_OK(client0->Get(key, valToGet));
    }

    for (const auto &key : keysPostRestart) {
        std::string valToGet;
        DS_ASSERT_OK(client0->Get(key, valToGet));
        EXPECT_EQ(valToGet, val);
    }
}

}  // namespace st
}  // namespace datasystem
